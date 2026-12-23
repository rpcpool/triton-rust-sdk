//! getProgramAccounts cache keys, filter rules shared with the account-sync server, and answers.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use solana_account::Account;
use solana_account_decoder::{
    encode_ui_account,
    parse_account_data::{AccountAdditionalDataV3, SplTokenAdditionalDataV2},
    parse_sysvar::{SysvarAccountType, parse_sysvar},
    parse_token::get_token_account_mint,
};
use solana_account_decoder_client_types::{
    UiAccount, UiAccountData, UiAccountEncoding, UiDataSliceConfig,
};
use solana_pubkey::Pubkey;
use solana_rpc_client_api::filter::{Memcmp, RpcFilterType};
use spl_token_2022_interface::{
    extension::{
        BaseStateWithExtensions, StateWithExtensions, interest_bearing_mint::InterestBearingConfig,
        scaled_ui_amount::ScaledUiAmountConfig,
    },
    state::Mint,
};
use tokio::time::Instant;

use super::{cache::Cache, gpa_lane::ProgramAccounts};

const MAX_FILTERS: usize = 4;
const MAX_MEMCMP_BYTES: usize = 128;
const TOKEN_PROGRAM_IDS: [Pubkey; 2] = [
    Pubkey::from_str_const("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"),
    Pubkey::from_str_const("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"),
];
const TOKEN_KEY_OFFSETS: [usize; 3] = [0, 32, 76];
const TOKEN_KEY_LEN: usize = 32;
const TOKEN_ACCOUNT_LEN: usize = 165;
const MULTISIG_LEN: usize = 355;
const TOKEN_STATE_OFFSET: usize = 108;
const TOKEN_ACCOUNT_TYPE: u8 = 2;
const MAX_BASE58_BYTES: usize = 128;
pub(crate) const CLOCK: Pubkey =
    Pubkey::from_str_const("SysvarC1ock11111111111111111111111111111111");
// RPC gives the SPL Token native mint 9 decimals and never reads its account.
const NATIVE_MINT: Pubkey = Pubkey::from_str_const("So11111111111111111111111111111111111111112");
const NATIVE_MINT_DECIMALS: u8 = 9;

/// One filter with memcmp bytes decoded, so equal queries give equal keys.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum GpaFilter {
    DataSize(u64),
    Memcmp { offset: usize, bytes: Vec<u8> },
    TokenAccountState,
}

/// A cached program query: the program and its sorted, decoded filters.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct GpaKey {
    pub program: Pubkey,
    pub filters: Vec<GpaFilter>,
}

impl GpaKey {
    /// Builds a key and checks it against the server's owner filter rules.
    ///
    /// # Arguments
    /// * `program` - the program that owns the accounts.
    /// * `filters` - the query filters as sent to RPC.
    ///
    /// # Errors
    /// The reason the server would refuse the filters.
    pub fn new(program: Pubkey, filters: &[RpcFilterType]) -> Result<Self, &'static str> {
        let mut filters = filters
            .iter()
            .map(normalize)
            .collect::<Result<Vec<_>, _>>()?;
        check_rules(&program, &filters)?;
        filters.sort();
        Ok(Self { program, filters })
    }

    /// Returns true when RPC would return `account` for this query.
    pub fn matches(&self, account: &Account) -> bool {
        account.owner == self.program
            && account.lamports > 0
            && self
                .filters
                .iter()
                .all(|filter| filter_matches(filter, &account.data))
    }
}

/// Where a cached query is on its way to the re-load that proves its owner filter was live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum GpaState {
    /// Waits for the first stream update that came through the query's own owner filter.
    Waiting,
    /// Re-loads from RPC at `min_slot` or later, the slot of that update.
    Seeding { min_slot: u64 },
    /// RPC had not reached `min_slot`. The next stream update that completes it starts the load again.
    Retry { min_slot: u64 },
    /// The re-load is merged. No more re-loads while the entry stays cached.
    Verified,
}

/// The accounts of one cached query. Tombstones mark accounts that stopped matching.
pub(super) struct GpaEntry {
    pub accounts: Cache<Arc<Account>>,
    /// When the query was last read. The entry expires once this is older than the TTL.
    pub last_read: Instant,
    /// True once a load is merged, so the entry serves hits.
    pub loaded: bool,
    pub state: GpaState,
}

impl GpaEntry {
    pub fn new() -> Self {
        Self {
            accounts: Cache::default(),
            last_read: Instant::now(),
            loaded: false,
            state: GpaState::Waiting,
        }
    }

    pub fn snapshot(&self) -> ProgramAccounts {
        self.accounts
            .iter()
            .filter_map(|(key, entry)| Some((*key, entry.account.clone()?)))
            .collect()
    }

    /// Keys of the accounts in the answer, without tombstones.
    pub fn live_keys(&self) -> impl Iterator<Item = &Pubkey> {
        self.accounts
            .iter()
            .filter(|(_, entry)| entry.account.is_some())
            .map(|(key, _)| key)
    }

    /// Mints of the token accounts in the answer that jsonParsed reads.
    pub fn mints(&self) -> impl Iterator<Item = Pubkey> {
        self.accounts
            .iter()
            .filter_map(|(_, entry)| mint_to_read(&entry.account.as_ref()?.data))
    }
}

// Rules match the account-sync server's owner filter limits.
/// Checks a program query against the server's owner filter rules.
///
/// # Arguments
/// * `program` - the program that owns the accounts.
/// * `filters` - the query filters as sent to RPC.
///
/// # Errors
/// The reason the server would refuse the filters.
#[allow(dead_code)]
pub(crate) fn validate(program: &Pubkey, filters: &[RpcFilterType]) -> Result<(), &'static str> {
    GpaKey::new(*program, filters).map(|_| ())
}

fn normalize(filter: &RpcFilterType) -> Result<GpaFilter, &'static str> {
    match filter {
        RpcFilterType::DataSize(size) => Ok(GpaFilter::DataSize(*size)),
        RpcFilterType::TokenAccountState => Ok(GpaFilter::TokenAccountState),
        RpcFilterType::Memcmp(memcmp) => {
            let bytes = memcmp.bytes().ok_or("memcmp has invalid bytes")?;
            Ok(GpaFilter::Memcmp {
                offset: memcmp.offset(),
                bytes: bytes.into_owned(),
            })
        }
    }
}

/// Turns a decoded filter back into the filter RPC takes.
pub(crate) fn rpc_filter(filter: &GpaFilter) -> RpcFilterType {
    match filter {
        GpaFilter::DataSize(size) => RpcFilterType::DataSize(*size),
        GpaFilter::TokenAccountState => RpcFilterType::TokenAccountState,
        GpaFilter::Memcmp { offset, bytes } => {
            RpcFilterType::Memcmp(Memcmp::new_raw_bytes(*offset, bytes.clone()))
        }
    }
}

fn check_rules(program: &Pubkey, filters: &[GpaFilter]) -> Result<(), &'static str> {
    if filters.len() > MAX_FILTERS {
        return Err("more than 4 filters");
    }
    let sizes = filters
        .iter()
        .filter(|filter| matches!(filter, GpaFilter::DataSize(_)))
        .count();
    if sizes > 1 {
        return Err("dataSize used more than once");
    }
    filters.iter().try_for_each(check_memcmp)?;
    check_token_rule(program, filters)
}

fn check_memcmp(filter: &GpaFilter) -> Result<(), &'static str> {
    let GpaFilter::Memcmp { offset, bytes } = filter else {
        return Ok(());
    };
    if bytes.len() > MAX_MEMCMP_BYTES {
        return Err("memcmp data too large");
    }
    offset
        .checked_add(bytes.len())
        .map(|_| ())
        .ok_or("memcmp offset plus data length overflows")
}

fn check_token_rule(program: &Pubkey, filters: &[GpaFilter]) -> Result<(), &'static str> {
    let has_key = filters.iter().any(|filter| {
        matches!(filter, GpaFilter::Memcmp { offset, bytes }
            if bytes.len() == TOKEN_KEY_LEN && TOKEN_KEY_OFFSETS.contains(offset))
    });
    if is_token_program(program) && !has_key {
        return Err("a token program query needs a 32-byte memcmp at offset 0, 32 or 76");
    }
    Ok(())
}

pub(crate) fn is_token_program(program: &Pubkey) -> bool {
    TOKEN_PROGRAM_IDS.contains(program)
}

fn filter_matches(filter: &GpaFilter, data: &[u8]) -> bool {
    match filter {
        GpaFilter::DataSize(size) => data.len() as u64 == *size,
        GpaFilter::Memcmp { offset, bytes } => data
            .get(*offset..offset.saturating_add(bytes.len()))
            .is_some_and(|window| window == bytes.as_slice()),
        GpaFilter::TokenAccountState => is_initialized_token_account(data),
    }
}

// An initialized base-size account, or an extended one typed as Account. 355 bytes is a multisig.
fn is_initialized_token_account(data: &[u8]) -> bool {
    let len = data.len();
    let typed = len == TOKEN_ACCOUNT_LEN
        || (len > TOKEN_ACCOUNT_LEN
            && len != MULTISIG_LEN
            && data[TOKEN_ACCOUNT_LEN] == TOKEN_ACCOUNT_TYPE);
    typed
        && data
            .get(TOKEN_STATE_OFFSET)
            .is_some_and(|state| *state != 0)
}

/// Returns the mint of an SPL Token or Token-2022 account, or `None` for other data.
pub(crate) fn token_mint(data: &[u8]) -> Option<Pubkey> {
    get_token_account_mint(data)
}

fn mint_to_read(data: &[u8]) -> Option<Pubkey> {
    token_mint(data).filter(|mint| *mint != NATIVE_MINT)
}

/// Builds the token data RPC passes to the parser for one mint, as Agave's
/// `get_additional_mint_data` does.
///
/// # Arguments
/// * `data` - the mint account data, with or without Token-2022 extensions.
/// * `unix_timestamp` - the Clock time, used by interest-bearing and scaled-amount mints.
///
/// # Returns
/// The decimals and UI amount configs, or `None` when the data is not a mint.
pub(crate) fn additional_mint_data(
    data: &[u8],
    unix_timestamp: i64,
) -> Option<SplTokenAdditionalDataV2> {
    let mint = StateWithExtensions::<Mint>::unpack(data).ok()?;
    let interest_bearing_config = mint.get_extension::<InterestBearingConfig>().ok();
    let scaled_ui_amount_config = mint.get_extension::<ScaledUiAmountConfig>().ok();
    Some(SplTokenAdditionalDataV2 {
        decimals: mint.base.decimals,
        interest_bearing_config: interest_bearing_config.map(|config| (*config, unix_timestamp)),
        scaled_ui_amount_config: scaled_ui_amount_config.map(|config| (*config, unix_timestamp)),
    })
}

/// Builds the token data of every mint that unpacks, plus the native mint; RPC leaves the others out too.
pub(crate) fn mint_data(
    mints: &HashMap<Pubkey, Account>,
    unix_timestamp: i64,
) -> HashMap<Pubkey, SplTokenAdditionalDataV2> {
    let native = SplTokenAdditionalDataV2::with_decimals(NATIVE_MINT_DECIMALS);
    mints
        .iter()
        .filter_map(|(key, mint)| Some((*key, additional_mint_data(&mint.data, unix_timestamp)?)))
        .chain([(NATIVE_MINT, native)])
        .collect()
}

/// Builds the token data of a jsonParsed answer from its mint and Clock accounts.
///
/// # Arguments
/// * `found` - the mints and the Clock by key. `None` marks an account that does not exist.
///
/// # Returns
/// The token data by mint, or `None` when a mint needs the time and the Clock is missing.
pub(crate) fn token_data(
    mut found: HashMap<Pubkey, Option<Account>>,
) -> Option<HashMap<Pubkey, SplTokenAdditionalDataV2>> {
    let clock = found.remove(&CLOCK).flatten();
    let mints: HashMap<Pubkey, Account> = found
        .into_iter()
        .filter_map(|(key, mint)| Some((key, mint?)))
        .collect();
    // Only interest-bearing and scaled-amount mints use the time, so 0 is never read.
    let unix_timestamp = if needs_clock(&mints) {
        clock_timestamp(&clock?.data)?
    } else {
        0
    };
    Some(mint_data(&mints, unix_timestamp))
}

/// Returns true when a mint's UI amount depends on the Clock time.
fn needs_clock(mints: &HashMap<Pubkey, Account>) -> bool {
    mints
        .values()
        .any(|mint| has_ui_amount_extension(&mint.data))
}

/// Returns the `unix_timestamp` of Clock sysvar data.
fn clock_timestamp(data: &[u8]) -> Option<i64> {
    match parse_sysvar(data, &CLOCK).ok()? {
        SysvarAccountType::Clock(clock) => Some(clock.unix_timestamp),
        _ => None,
    }
}

/// Returns the distinct mints of the token accounts in `accounts`, without the native mint.
pub(crate) fn unique_mints(accounts: &[(Pubkey, Arc<Account>)]) -> Vec<Pubkey> {
    let mints: HashSet<Pubkey> = accounts
        .iter()
        .filter_map(|(_, account)| mint_to_read(&account.data))
        .collect();
    mints.into_iter().collect()
}

/// Returns true when the cache cannot give RPC's answer, so the call goes to RPC.
///
/// # Arguments
/// * `accounts` - the cached answer.
/// * `encoding` - the requested encoding.
/// * `data_slice` - the requested data slice, if any.
///
/// # Returns
/// True for base58 data over 128 bytes, where RPC returns an error.
pub(crate) fn needs_rpc(
    accounts: &[(Pubkey, Arc<Account>)],
    encoding: UiAccountEncoding,
    data_slice: Option<UiDataSliceConfig>,
) -> bool {
    match encoding {
        UiAccountEncoding::Binary | UiAccountEncoding::Base58 => accounts
            .iter()
            .any(|(_, account)| sliced_len(account.data.len(), data_slice) > MAX_BASE58_BYTES),
        _ => false,
    }
}

fn sliced_len(len: usize, data_slice: Option<UiDataSliceConfig>) -> usize {
    data_slice.map_or(len, |slice| {
        len.saturating_sub(slice.offset).min(slice.length)
    })
}

fn has_ui_amount_extension(data: &[u8]) -> bool {
    let Ok(mint) = StateWithExtensions::<Mint>::unpack(data) else {
        return false;
    };
    mint.get_extension::<InterestBearingConfig>().is_ok()
        || mint.get_extension::<ScaledUiAmountConfig>().is_ok()
}

/// Encodes cached accounts the way RPC would, slicing data locally.
///
/// # Arguments
/// * `accounts` - the full accounts of the query.
/// * `encoding` - the requested encoding.
/// * `data_slice` - the requested data slice, if any.
///
/// # Returns
/// The accounts as RPC returns them for every query but jsonParsed on a token program.
pub(crate) fn encode_answer(
    accounts: &[(Pubkey, Arc<Account>)],
    encoding: UiAccountEncoding,
    data_slice: Option<UiDataSliceConfig>,
) -> Vec<(Pubkey, UiAccount)> {
    accounts
        .iter()
        .map(|(key, account)| {
            let ui = encode_ui_account(key, account.as_ref(), encoding, None, data_slice);
            (*key, ui)
        })
        .collect()
}

/// Encodes token program accounts as jsonParsed, as Agave's `get_parsed_token_accounts` does.
///
/// # Arguments
/// * `accounts` - the full accounts of the query.
/// * `mints` - token data by mint, from [`mint_data`].
///
/// # Returns
/// The parsed accounts. Accounts that do not parse, such as those with no mint data, are left out.
pub(crate) fn encode_parsed_token_answer(
    accounts: &[(Pubkey, Arc<Account>)],
    mints: &HashMap<Pubkey, SplTokenAdditionalDataV2>,
) -> Vec<(Pubkey, UiAccount)> {
    accounts
        .iter()
        .filter_map(|(key, account)| {
            let extra = token_mint(&account.data)
                .and_then(|mint| mints.get(&mint).copied())
                .map(|data| AccountAdditionalDataV3 {
                    spl_token_additional_data: Some(data),
                });
            let ui = encode_ui_account(
                key,
                account.as_ref(),
                UiAccountEncoding::JsonParsed,
                extra,
                None,
            );
            matches!(ui.data, UiAccountData::Json(_)).then_some((*key, ui))
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use solana_account_decoder::parse_token::token_amount_to_ui_amount_v3;
    use solana_rpc_client_api::{
        config::RpcProgramAccountsConfig,
        filter::{Memcmp, MemcmpEncodedBytes},
    };
    use spl_token_2022_interface::{
        extension::{
            BaseStateWithExtensionsMut, ExtensionType, StateWithExtensionsMut,
            immutable_owner::ImmutableOwner, mint_close_authority::MintCloseAuthority,
        },
        state::{Account as TokenAccount, AccountState},
    };

    const TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

    fn memcmp(offset: usize, len: usize) -> RpcFilterType {
        RpcFilterType::Memcmp(Memcmp::new_raw_bytes(offset, vec![1; len]))
    }

    #[test]
    fn baseline_shapes_pass_server_rules() {
        let shapes: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../tests/fixtures/gpa_baseline.json")).unwrap();
        assert_eq!(shapes.len(), 20);
        for shape in shapes {
            let program: Pubkey = shape["program"].as_str().unwrap().parse().unwrap();
            let config: RpcProgramAccountsConfig =
                serde_json::from_value(shape["config"].clone()).unwrap();
            let filters = config.filters.unwrap_or_default();
            assert_eq!(validate(&program, &filters), Ok(()), "{}", shape["name"]);
        }
    }

    #[test]
    fn server_rule_failures_are_refused() {
        let token: Pubkey = TOKEN.parse().unwrap();
        let other = Pubkey::new_unique();
        let cases = [
            (
                "token without key memcmp",
                token,
                vec![RpcFilterType::DataSize(165)],
            ),
            ("token memcmp at offset 64", token, vec![memcmp(64, 32)]),
            ("token short memcmp at offset 0", token, vec![memcmp(0, 8)]),
            ("five filters", other, vec![memcmp(0, 8); 5]),
            ("memcmp over 128 bytes", other, vec![memcmp(0, 129)]),
            (
                "datasize twice",
                other,
                vec![RpcFilterType::DataSize(1), RpcFilterType::DataSize(2)],
            ),
        ];
        for (name, program, filters) in cases {
            assert!(validate(&program, &filters).is_err(), "{name}");
        }
    }

    #[test]
    fn key_ignores_memcmp_encoding_and_filter_order() {
        let program = Pubkey::new_unique();
        let bytes = vec![3, 4, 5];
        let base58 = RpcFilterType::Memcmp(Memcmp::new_base58_encoded(8, &bytes));
        let raw = RpcFilterType::Memcmp(Memcmp::new_raw_bytes(8, bytes));
        let size = RpcFilterType::DataSize(10);
        let first = GpaKey::new(program, &[base58, size.clone()]).unwrap();
        let second = GpaKey::new(program, &[size, raw]).unwrap();
        assert_eq!(first, second);
        let bad = RpcFilterType::Memcmp(Memcmp::new(0, MemcmpEncodedBytes::Base58("0OIl".into())));
        assert!(GpaKey::new(program, &[bad]).is_err());
    }

    #[test]
    fn matches_checks_owner_lamports_and_every_filter() {
        let program = Pubkey::new_unique();
        let key = GpaKey::new(
            program,
            &[
                RpcFilterType::DataSize(4),
                RpcFilterType::Memcmp(Memcmp::new_raw_bytes(1, vec![7, 8])),
            ],
        )
        .unwrap();
        let account = Account {
            lamports: 1,
            data: vec![0, 7, 8, 0],
            owner: program,
            ..Default::default()
        };
        assert!(key.matches(&account));
        let wrong_data = Account {
            data: vec![0, 7, 9, 0],
            ..account.clone()
        };
        let wrong_owner = Account {
            owner: Pubkey::new_unique(),
            ..account.clone()
        };
        let empty = Account {
            lamports: 0,
            ..account.clone()
        };
        let short = Account {
            data: vec![0, 7],
            ..account
        };
        for account in [wrong_data, wrong_owner, empty] {
            assert!(!key.matches(&account));
        }
        // No dataSize here, so only the memcmp bounds check rejects the short data.
        let memcmp_only = GpaKey::new(
            program,
            &[RpcFilterType::Memcmp(Memcmp::new_raw_bytes(1, vec![7, 8]))],
        )
        .unwrap();
        assert!(!memcmp_only.matches(&short));
    }

    #[test]
    fn token_account_state_needs_initialized_account() {
        let mut data = vec![0; TOKEN_ACCOUNT_LEN];
        assert!(!is_initialized_token_account(&data));
        data[TOKEN_STATE_OFFSET] = 1;
        assert!(is_initialized_token_account(&data));
        data.push(0);
        assert!(!is_initialized_token_account(&data));
        data[TOKEN_ACCOUNT_LEN] = TOKEN_ACCOUNT_TYPE;
        assert!(is_initialized_token_account(&data));
        data.resize(MULTISIG_LEN, 0);
        assert!(!is_initialized_token_account(&data));
        data.push(0);
        assert!(is_initialized_token_account(&data));
    }

    #[test]
    fn answer_applies_encoding_and_data_slice() {
        let key = Pubkey::new_unique();
        let account = Account {
            lamports: 5,
            data: vec![1, 2, 3, 4],
            owner: Pubkey::new_unique(),
            ..Default::default()
        };
        let slice = UiDataSliceConfig {
            offset: 1,
            length: 2,
        };
        let accounts = [(key, Arc::new(account))];
        let answer = encode_answer(&accounts, UiAccountEncoding::Base64, Some(slice));
        assert_eq!(answer[0].0, key);
        assert_eq!(answer[0].1.data.decode(), Some(vec![2, 3]));
        assert_eq!(answer[0].1.space, Some(4));
        let answer = encode_answer(&accounts, UiAccountEncoding::Base64Zstd, None);
        assert!(matches!(
            answer[0].1.data,
            UiAccountData::Binary(_, UiAccountEncoding::Base64Zstd)
        ));
    }

    #[test]
    fn json_parsed_token_account_uses_mint_decimals() {
        let token: Pubkey = TOKEN.parse().unwrap();
        let mint = Pubkey::new_unique();
        let mut data = vec![0; TOKEN_ACCOUNT_LEN];
        data[..32].copy_from_slice(mint.as_ref());
        data[64..72].copy_from_slice(&1_500u64.to_le_bytes());
        data[TOKEN_STATE_OFFSET] = 1;
        let account = Account {
            lamports: 1,
            data,
            owner: token,
            ..Default::default()
        };
        assert_eq!(token_mint(&account.data), Some(mint));
        let mut mint_data = vec![0; 82];
        mint_data[44] = 3;
        mint_data[45] = 1;
        assert_json_amount(account, mint, mint_data);
    }

    #[test]
    fn json_parsed_token_2022_extended_account_uses_extended_mint() {
        let mint = Pubkey::new_unique();
        let data = extended_token_account(mint, 1_500);
        assert!(data.len() > TOKEN_ACCOUNT_LEN);
        assert_eq!(token_mint(&data), Some(mint));
        let mint_data = extended_mint(3, ExtensionType::MintCloseAuthority);
        assert!(mint_data.len() > 82);
        assert_eq!(additional_mint_data(&mint_data, 0).unwrap().decimals, 3);
        let account = Account {
            lamports: 1,
            data,
            owner: TOKEN_PROGRAM_IDS[1],
            ..Default::default()
        };
        assert_json_amount(account, mint, mint_data);
    }

    #[test]
    fn json_parsed_ui_amount_mints_match_the_decoder_at_the_clock_time() {
        const YEAR: i64 = 31_556_736;
        for extension in [
            ExtensionType::ScaledUiAmount,
            ExtensionType::InterestBearingConfig,
        ] {
            let mint = Pubkey::new_unique();
            let data = extended_mint(3, extension);
            let mints = HashMap::from([(mint, mint_account(data.clone()))]);
            assert!(needs_clock(&mints));
            let parsed = parsed_amount(token_account(mint, 1_500), &mint_data(&mints, YEAR));
            let state = StateWithExtensions::<Mint>::unpack(&data).unwrap();
            let expected = SplTokenAdditionalDataV2 {
                decimals: 3,
                interest_bearing_config: state
                    .get_extension::<InterestBearingConfig>()
                    .ok()
                    .map(|config| (*config, YEAR)),
                scaled_ui_amount_config: state
                    .get_extension::<ScaledUiAmountConfig>()
                    .ok()
                    .map(|config| (*config, YEAR)),
            };
            let expected = token_amount_to_ui_amount_v3(1_500, &expected);
            assert_eq!(parsed, serde_json::to_value(&expected).unwrap());
            assert_ne!(parsed["uiAmountString"], "1.5", "{extension:?}");
        }
    }

    #[test]
    fn json_parsed_token_account_without_mint_data_is_left_out() {
        let mint = Pubkey::new_unique();
        let data = extended_mint(3, ExtensionType::MintCloseAuthority);
        let accounts = [
            (Pubkey::new_unique(), Arc::new(token_account(mint, 1))),
            (mint, Arc::new(mint_account(data))),
        ];
        let garbage = HashMap::from([(mint, mint_account(vec![1, 2, 3]))]);
        for mints in [HashMap::new(), mint_data(&garbage, 0)] {
            let answer = encode_parsed_token_answer(&accounts, &mints);
            assert_eq!(answer.len(), 1);
            assert_eq!(answer[0].0, mint);
            assert!(matches!(answer[0].1.data, UiAccountData::Json(_)));
        }
    }

    #[test]
    fn clock_timestamp_reads_the_clock_sysvar() {
        let mut data = vec![0; 40];
        data[32..].copy_from_slice(&1_234i64.to_le_bytes());
        assert_eq!(clock_timestamp(&data), Some(1_234));
        assert_eq!(clock_timestamp(&data[..39]), None);
    }

    #[test]
    fn needs_rpc_for_large_base58_data() {
        let account = |len| {
            let data = vec![0; len];
            (
                Pubkey::new_unique(),
                Arc::new(Account {
                    data,
                    ..Default::default()
                }),
            )
        };
        let small = [account(128)];
        let large = [account(129)];
        let slice = UiDataSliceConfig {
            offset: 1,
            length: 200,
        };
        assert!(!needs_rpc(&small, UiAccountEncoding::Base58, None));
        assert!(needs_rpc(&large, UiAccountEncoding::Binary, None));
        assert!(needs_rpc(&large, UiAccountEncoding::Base58, None));
        assert!(!needs_rpc(&large, UiAccountEncoding::Base58, Some(slice)));
        assert!(!needs_rpc(&large, UiAccountEncoding::Base64, None));
        assert!(!needs_rpc(&large, UiAccountEncoding::JsonParsed, None));
        let plain = extended_mint(6, ExtensionType::MintCloseAuthority);
        assert!(!needs_clock(&HashMap::from([(
            Pubkey::new_unique(),
            mint_account(plain)
        )])));
    }

    #[test]
    fn unique_mints_drops_duplicates_and_non_token_data() {
        let mint = Pubkey::new_unique();
        let token = |data| {
            (
                Pubkey::new_unique(),
                Arc::new(Account {
                    data,
                    ..Default::default()
                }),
            )
        };
        let accounts = [
            token(extended_token_account(mint, 1)),
            token(extended_token_account(mint, 2)),
            token(vec![0; 10]),
        ];
        assert_eq!(unique_mints(&accounts), vec![mint]);
    }

    #[test]
    fn native_mint_has_nine_decimals_and_is_never_read() {
        let account = token_account(NATIVE_MINT, 1_500);
        let accounts = [(Pubkey::new_unique(), Arc::new(account.clone()))];
        assert!(unique_mints(&accounts).is_empty());
        let amount = parsed_amount(account, &token_data(HashMap::new()).unwrap());
        assert_eq!(amount["decimals"], 9);
        assert_eq!(amount["uiAmountString"], "0.0000015");
    }

    #[test]
    fn token_data_needs_the_clock_only_for_ui_amount_mints() {
        let mint = Pubkey::new_unique();
        let plain = extended_mint(3, ExtensionType::MintCloseAuthority);
        let scaled = extended_mint(3, ExtensionType::ScaledUiAmount);
        let found = |data| HashMap::from([(mint, Some(mint_account(data))), (CLOCK, None)]);
        assert_eq!(token_data(found(plain)).unwrap()[&mint].decimals, 3);
        assert!(token_data(found(scaled)).is_none());
    }

    fn assert_json_amount(account: Account, mint: Pubkey, data: Vec<u8>) {
        let mints = HashMap::from([(mint, mint_account(data))]);
        let amount = parsed_amount(account, &mint_data(&mints, 0));
        assert_eq!(amount["decimals"], 3);
        assert_eq!(amount["uiAmountString"], "1.5");
    }

    // Returns the parsed `tokenAmount` of one token account.
    pub(crate) fn parsed_amount(
        account: Account,
        mints: &HashMap<Pubkey, SplTokenAdditionalDataV2>,
    ) -> serde_json::Value {
        let answer =
            encode_parsed_token_answer(&[(Pubkey::new_unique(), Arc::new(account))], mints);
        let UiAccountData::Json(parsed) = &answer[0].1.data else {
            panic!("want parsed token account");
        };
        parsed.parsed["info"]["tokenAmount"].clone()
    }

    pub(crate) fn mint_account(data: Vec<u8>) -> Account {
        Account {
            lamports: 1,
            data,
            owner: TOKEN_PROGRAM_IDS[1],
            ..Default::default()
        }
    }

    pub(crate) fn token_account(mint: Pubkey, amount: u64) -> Account {
        Account {
            lamports: 1,
            data: extended_token_account(mint, amount),
            owner: TOKEN_PROGRAM_IDS[1],
            ..Default::default()
        }
    }

    fn extended_token_account(mint: Pubkey, amount: u64) -> Vec<u8> {
        let extensions = [ExtensionType::ImmutableOwner];
        let len = ExtensionType::try_calculate_account_len::<TokenAccount>(&extensions).unwrap();
        let mut data = vec![0; len];
        let mut state =
            StateWithExtensionsMut::<TokenAccount>::unpack_uninitialized(&mut data).unwrap();
        state.init_extension::<ImmutableOwner>(true).unwrap();
        state.base.mint = mint;
        state.base.amount = amount;
        state.base.state = AccountState::Initialized;
        state.pack_base();
        state.init_account_type().unwrap();
        data
    }

    // Scaled mints multiply by 2; interest-bearing mints earn 10% a year from time 0.
    pub(crate) fn extended_mint(decimals: u8, extension: ExtensionType) -> Vec<u8> {
        let len = ExtensionType::try_calculate_account_len::<Mint>(&[extension]).unwrap();
        let mut data = vec![0; len];
        let mut mint = StateWithExtensionsMut::<Mint>::unpack_uninitialized(&mut data).unwrap();
        match extension {
            ExtensionType::ScaledUiAmount => {
                let config = mint.init_extension::<ScaledUiAmountConfig>(true).unwrap();
                config.multiplier = 2.0.into();
                config.new_multiplier = 2.0.into();
            }
            ExtensionType::InterestBearingConfig => {
                let config = mint.init_extension::<InterestBearingConfig>(true).unwrap();
                config.pre_update_average_rate = 1_000.into();
                config.current_rate = 1_000.into();
            }
            _ => drop(mint.init_extension::<MintCloseAuthority>(true)),
        }
        mint.base.decimals = decimals;
        mint.base.is_initialized = true;
        mint.pack_base();
        mint.init_account_type().unwrap();
        data
    }
}
