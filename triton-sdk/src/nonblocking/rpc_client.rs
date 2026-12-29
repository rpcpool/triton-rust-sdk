use std::{collections::HashMap, ops::Deref, sync::Arc, time::Duration};

use solana_account::Account;
use solana_account_decoder::parse_account_data::SplTokenAdditionalDataV2;
use solana_account_decoder_client_types::{UiAccount, UiAccountEncoding};
use solana_client::nonblocking::rpc_client::RpcClient as SolanaRpcClient;
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::{
    client_error::{Error as ClientError, ErrorKind as ClientErrorKind, Result as ClientResult},
    config::RpcProgramAccountsConfig,
    custom_error::JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
    request::{RpcError, RpcRequest, RpcResponseErrorData},
    response::{Response, RpcResponseContext, RpcResult},
};

use crate::account_sync::runtime::PreparedRead;
use crate::account_sync::{
    cache::CachedAccount,
    gpa::{self, GpaKey},
    gpa_lane::{self, Extras, GpaCommand, GpaReply, ProgramAccounts},
    lane::Command,
};
use crate::{
    account_sync::AccountSyncRuntime,
    config::AccountSyncConfig,
    error::{AccountSyncError, ConfigError},
    stats::CacheStats,
};

const MAX_MULTIPLE_ACCOUNTS: usize = 100;

/// A Solana RPC client
#[derive(Clone)]
pub struct RpcClient<Mode = Plain> {
    inner: Arc<SolanaRpcClient>,
    mode: Mode,
}

/// Uses Solana RPC directly and owns no account-sync runtime.
#[derive(Clone, Debug)]
pub struct Plain;

/// Enables cached raw account reads and account-sync controls.
#[derive(Clone)]
pub struct Configured {
    account_sync: Arc<AccountSyncRuntime>,
}

impl RpcClient<Plain> {
    pub fn new(url: String) -> Self {
        Self::from_inner(SolanaRpcClient::new(url))
    }

    pub fn new_with_commitment(url: String, commitment: CommitmentConfig) -> Self {
        Self::from_inner(SolanaRpcClient::new_with_commitment(url, commitment))
    }

    pub fn new_with_timeout(url: String, timeout: Duration) -> Self {
        Self::from_inner(SolanaRpcClient::new_with_timeout(url, timeout))
    }

    pub fn new_with_timeout_and_commitment(
        url: String,
        timeout: Duration,
        commitment: CommitmentConfig,
    ) -> Self {
        Self::from_inner(SolanaRpcClient::new_with_timeout_and_commitment(
            url, timeout, commitment,
        ))
    }

    pub fn from_inner(inner: SolanaRpcClient) -> Self {
        Self {
            inner: Arc::new(inner),
            mode: Plain,
        }
    }

    /// Configures account sync without starting a background task.
    pub fn with_account_sync(
        self,
        config: AccountSyncConfig,
    ) -> Result<RpcClient<Configured>, ConfigError> {
        config.validate()?;
        let account_sync = Arc::new(AccountSyncRuntime::new(config, self.inner.clone()));
        Ok(RpcClient {
            inner: self.inner,
            mode: Configured { account_sync },
        })
    }
}

impl<Mode> RpcClient<Mode> {
    pub fn inner(&self) -> &SolanaRpcClient {
        &self.inner
    }
}

impl RpcClient<Configured> {
    /// Returns a snapshot including the current pinned account set.
    pub fn account_sync_config(&self) -> AccountSyncConfig {
        self.mode.account_sync.config()
    }

    pub async fn add_accounts(
        &self,
        keys: impl IntoIterator<Item = Pubkey>,
    ) -> Result<(), AccountSyncError> {
        self.mode.account_sync.add_accounts(keys).await
    }

    pub async fn remove_accounts(
        &self,
        keys: impl IntoIterator<Item = Pubkey>,
    ) -> Result<(), AccountSyncError> {
        self.mode.account_sync.remove_accounts(keys).await
    }

    pub async fn replace_accounts(
        &self,
        keys: impl IntoIterator<Item = Pubkey>,
    ) -> Result<(), AccountSyncError> {
        self.mode.account_sync.replace_accounts(keys).await
    }

    pub async fn close(&self) -> Result<(), AccountSyncError> {
        self.mode.account_sync.close().await
    }

    /// Returns totals of what the account-sync caches hold, for export to a metrics system.
    ///
    /// Each cache publishes its totals every `cache_stats_interval_ms`, so a value can be up to
    /// one interval old. The call sends nothing to the caches and does not start one.
    ///
    /// # Returns
    /// One [`AccountStats`](crate::AccountStats) per started account cache and one
    /// [`GpaStats`](crate::GpaStats) per started getProgramAccounts cache, each list ordered by
    /// commitment level.
    ///
    /// # Errors
    /// [`AccountSyncError::Closed`] after [`Self::close`].
    pub async fn cache_stats(&self) -> Result<CacheStats, AccountSyncError> {
        self.mode.account_sync.cache_stats().await
    }

    pub async fn get_account(&self, pubkey: &Pubkey) -> ClientResult<Account> {
        self.get_account_with_commitment(pubkey, self.inner.commitment())
            .await?
            .value
            .ok_or_else(|| RpcError::ForUser(format!("AccountNotFound: pubkey={pubkey}")).into())
    }

    pub async fn get_account_data(&self, pubkey: &Pubkey) -> ClientResult<Vec<u8>> {
        Ok(self.get_account(pubkey).await?.data)
    }

    pub async fn get_account_with_commitment(
        &self,
        pubkey: &Pubkey,
        commitment: CommitmentConfig,
    ) -> RpcResult<Option<Account>> {
        let Ok(prepared) = self
            .mode
            .account_sync
            .prepare(commitment, vec![*pubkey])
            .await
        else {
            return self
                .inner
                .get_account_with_commitment(pubkey, commitment)
                .await;
        };
        let PreparedRead { buffered, commands } = prepared;
        let rpc = self.inner.get_account_with_commitment(pubkey, commitment);
        tokio::pin!(rpc);
        let wait = self.mode.account_sync.cache_miss_wait();
        tokio::select! {
            biased;
            result = tokio::time::timeout(wait, buffered) => {
                if let Ok(Ok(mut values)) = result
                    && let Some(value) = values.pop()
                {
                    return Ok(Response { context: RpcResponseContext::new(value.slot), value: value.account });
                }
                let response = rpc.await;
                if let Ok(response) = &response {
                    record(&commands, vec![(*pubkey, response.value.clone())], response.context.slot).await;
                }
                response
            }
            response = &mut rpc => {
                if let Ok(response) = &response {
                    record(&commands, vec![(*pubkey, response.value.clone())], response.context.slot).await;
                }
                response
            }
        }
    }

    pub async fn get_multiple_accounts(
        &self,
        pubkeys: &[Pubkey],
    ) -> ClientResult<Vec<Option<Account>>> {
        Ok(self
            .get_multiple_accounts_with_commitment(pubkeys, self.inner.commitment())
            .await?
            .value)
    }

    pub async fn get_multiple_accounts_with_commitment(
        &self,
        pubkeys: &[Pubkey],
        commitment: CommitmentConfig,
    ) -> RpcResult<Vec<Option<Account>>> {
        if pubkeys.is_empty() || pubkeys.len() > MAX_MULTIPLE_ACCOUNTS {
            return self
                .inner
                .get_multiple_accounts_with_commitment(pubkeys, commitment)
                .await;
        }
        let Ok(prepared) = self
            .mode
            .account_sync
            .prepare(commitment, pubkeys.to_vec())
            .await
        else {
            return self
                .inner
                .get_multiple_accounts_with_commitment(pubkeys, commitment)
                .await;
        };
        let PreparedRead { buffered, commands } = prepared;
        let rpc = self
            .inner
            .get_multiple_accounts_with_commitment(pubkeys, commitment);
        tokio::pin!(rpc);
        let wait = self.mode.account_sync.cache_miss_wait();
        tokio::select! {
            biased;
            result = tokio::time::timeout(wait, buffered) => {
                if let Ok(Ok(values)) = result
                    && let Some(response) = buffered_multiple(values)
                {
                    return Ok(response);
                }
                let response = rpc.await;
                record_multiple(&commands, pubkeys, &response).await;
                response
            }
            response = &mut rpc => {
                record_multiple(&commands, pubkeys, &response).await;
                response
            }
        }
    }

    pub async fn get_program_accounts(
        &self,
        pubkey: &Pubkey,
    ) -> ClientResult<Vec<(Pubkey, Account)>> {
        let config = RpcProgramAccountsConfig::default();
        match self.cached_program_accounts(pubkey, &config).await {
            Some(result) => Ok(result?
                .into_iter()
                .map(|(key, account)| (key, Arc::unwrap_or_clone(account)))
                .collect()),
            None => self.inner.get_program_accounts(pubkey).await,
        }
    }

    pub async fn get_program_ui_accounts_with_config(
        &self,
        pubkey: &Pubkey,
        config: RpcProgramAccountsConfig,
    ) -> ClientResult<Vec<(Pubkey, UiAccount)>> {
        let Some(result) = self.cached_program_accounts(pubkey, &config).await else {
            return self
                .inner
                .get_program_ui_accounts_with_config(pubkey, config)
                .await;
        };
        let accounts = result?;
        match self.ui_answer(pubkey, &config, &accounts).await {
            Some(answer) => Ok(answer),
            None => {
                self.inner
                    .get_program_ui_accounts_with_config(pubkey, config)
                    .await
            }
        }
    }

    // Encodes cached accounts as RPC would. Returns `None` when the call must go to RPC.
    async fn ui_answer(
        &self,
        program: &Pubkey,
        config: &RpcProgramAccountsConfig,
        accounts: &ProgramAccounts,
    ) -> Option<Vec<(Pubkey, UiAccount)>> {
        let encoding = config
            .account_config
            .encoding
            .unwrap_or(UiAccountEncoding::Binary);
        let slice = config.account_config.data_slice;
        if gpa::needs_rpc(accounts, encoding, slice) {
            return None;
        }
        if encoding != UiAccountEncoding::JsonParsed || !gpa::is_token_program(program) {
            return Some(gpa::encode_answer(accounts, encoding, slice));
        }
        let mints = self
            .mint_data(accounts, self.gpa_commitment(config))
            .await?;
        Some(gpa::encode_parsed_token_answer(accounts, &mints))
    }

    fn gpa_commitment(&self, config: &RpcProgramAccountsConfig) -> CommitmentConfig {
        config
            .account_config
            .commitment
            .unwrap_or_else(|| self.inner.commitment())
    }

    // Returns `None` when the call must go to RPC uncached.
    async fn cached_program_accounts(
        &self,
        program: &Pubkey,
        config: &RpcProgramAccountsConfig,
    ) -> Option<ClientResult<ProgramAccounts>> {
        if !self.mode.account_sync.gpa_enabled() {
            return None;
        }
        let filters = config.filters.as_deref().unwrap_or_default();
        let key = GpaKey::new(*program, filters).ok()?;
        let commitment = self.gpa_commitment(config);
        let (reply, commands) = self
            .mode
            .account_sync
            .gpa_read(commitment, key.clone())
            .await
            .ok()?;
        let session = match reply {
            GpaReply::Hit { accounts, slot } => return Some(hit_answer(config, accounts, slot)),
            GpaReply::Load { session } => session,
            GpaReply::Rpc => return None,
        };
        let min_slot = config.account_config.min_context_slot;
        let loaded = self
            .first_load(key, commitment, min_slot, session, &commands)
            .await;
        Some(loaded.and_then(|(accounts, slot)| hit_answer(config, accounts, slot)))
    }

    // Loads full data with the context slot, then hands the accounts to the lane.
    async fn first_load(
        &self,
        key: GpaKey,
        commitment: CommitmentConfig,
        min_slot: Option<u64>,
        session: u64,
        commands: &tokio::sync::mpsc::Sender<GpaCommand>,
    ) -> ClientResult<(ProgramAccounts, u64)> {
        let (accounts, slot) = gpa_lane::load(&self.inner, &key, commitment, min_slot).await?;
        let loaded = GpaCommand::Loaded {
            session,
            key,
            accounts: accounts.clone(),
            slot,
        };
        let _ = commands.send(loaded).await;
        Ok((accounts, slot))
    }

    // Token data of the answer's mints, with mints and the Clock from the gPA lane.
    // Values the lane lacks are read from RPC. Returns `None` when that read fails.
    async fn mint_data(
        &self,
        accounts: &ProgramAccounts,
        commitment: CommitmentConfig,
    ) -> Option<HashMap<Pubkey, SplTokenAdditionalDataV2>> {
        let mut keys = gpa::unique_mints(accounts);
        keys.push(gpa::CLOCK);
        let account_sync = &self.mode.account_sync;
        let lookup = account_sync.gpa_extras(commitment, keys.clone(), Extras::new(), 0);
        let mut found = lookup.await.ok()?;
        let missing: Vec<Pubkey> = keys
            .into_iter()
            .filter(|key| !found.contains_key(key))
            .collect();
        for chunk in missing.chunks(MAX_MULTIPLE_ACCOUNTS) {
            found.extend(self.seed_extras(chunk, commitment).await?);
        }
        gpa::token_data(found)
    }

    // Reads mints or the Clock from plain RPC and merges them into the gPA lane.
    async fn seed_extras(&self, keys: &[Pubkey], commitment: CommitmentConfig) -> Option<Extras> {
        let response = self
            .inner
            .get_multiple_accounts_with_commitment(keys, commitment)
            .await
            .ok()?;
        if response.value.len() != keys.len() {
            return None;
        }
        let seeds = keys.iter().copied().zip(response.value).collect();
        let slot = response.context.slot;
        let account_sync = &self.mode.account_sync;
        let merged = account_sync.gpa_extras(commitment, keys.to_vec(), seeds, slot);
        merged.await.ok()
    }
}

// Sorts by pubkey bytes unless the caller set `sortResults: false`, as RPC does.
fn hit_answer(
    config: &RpcProgramAccountsConfig,
    mut accounts: ProgramAccounts,
    slot: u64,
) -> ClientResult<ProgramAccounts> {
    check_min_context_slot(config, slot)?;
    if config.sort_results != Some(false) {
        accounts.sort_unstable_by_key(|(key, _)| *key);
    }
    Ok(accounts)
}

fn check_min_context_slot(config: &RpcProgramAccountsConfig, slot: u64) -> ClientResult<()> {
    match config.account_config.min_context_slot {
        Some(min) if min > slot => Err(ClientError::new_with_request(
            ClientErrorKind::RpcError(RpcError::RpcResponseError {
                code: JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
                message: "Minimum context slot has not been reached".into(),
                data: RpcResponseErrorData::Empty,
            }),
            RpcRequest::GetProgramAccounts,
        )),
        _ => Ok(()),
    }
}

fn buffered_multiple(values: Vec<CachedAccount>) -> Option<Response<Vec<Option<Account>>>> {
    let slot = values.iter().map(|entry| entry.slot).min()?;
    Some(Response {
        context: RpcResponseContext::new(slot),
        value: values.into_iter().map(|entry| entry.account).collect(),
    })
}

async fn record(
    commands: &tokio::sync::mpsc::Sender<Command>,
    accounts: Vec<(Pubkey, Option<Account>)>,
    slot: u64,
) {
    let _ = commands.send(Command::Rpc { accounts, slot }).await;
}

async fn record_multiple(
    commands: &tokio::sync::mpsc::Sender<Command>,
    keys: &[Pubkey],
    response: &RpcResult<Vec<Option<Account>>>,
) {
    let Ok(response) = response else {
        return;
    };
    if response.value.len() != keys.len() {
        return;
    }
    let accounts = keys.iter().copied().zip(response.value.clone()).collect();
    record(commands, accounts, response.context.slot).await;
}

impl<Mode> Deref for RpcClient<Mode> {
    type Target = SolanaRpcClient;
    fn deref(&self) -> &Self::Target {
        self.inner()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account_sync::gpa::tests::{extended_mint, mint_account, token_account};
    use serde_json::json;
    use solana_account_decoder::encode_ui_account;
    use solana_account_decoder_client_types::{UiAccountData, UiAccountEncoding::Base64};
    use solana_client::nonblocking::rpc_client::Mocks;
    use solana_rpc_client_api::config::RpcAccountInfoConfig;
    use spl_token_2022_interface::extension::ExtensionType;

    const TOKEN_2022: Pubkey =
        Pubkey::from_str_const("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb");

    fn configured(keys: &[Pubkey]) -> RpcClient<Configured> {
        mock_configured("succeeds", keys)
    }

    // A listener that never answers, so the stream neither starts nor ends during a test.
    fn silent_endpoint() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::mem::forget(listener);
        format!("http://{address}")
    }

    // "fails" makes every mock RPC call return an error.
    fn mock_configured(mock: &str, keys: &[Pubkey]) -> RpcClient<Configured> {
        RpcClient::from_inner(SolanaRpcClient::new_mock(mock.into()))
            .with_account_sync(AccountSyncConfig {
                endpoint: silent_endpoint(),
                pinned_accounts: keys.iter().copied().collect(),
                automatic_subscriptions: false,
                ..Default::default()
            })
            .unwrap()
    }

    async fn seed(
        client: &RpcClient<Configured>,
        key: Pubkey,
        account: Option<Account>,
        slot: u64,
    ) {
        let prepared = client
            .mode
            .account_sync
            .prepare(CommitmentConfig::finalized(), vec![key])
            .await
            .unwrap();
        start_session(&prepared.commands).await;
        record(&prepared.commands, vec![(key, account)], slot).await;
    }

    // Stands in for a live stream: the lane caches only while a session is up.
    async fn start_session(commands: &tokio::sync::mpsc::Sender<Command>) {
        commands.send(Command::Session(1)).await.unwrap();
    }

    #[tokio::test]
    async fn multiple_rpc_answer_reaches_the_lane_as_one_command() {
        let (commands, mut receiver) = tokio::sync::mpsc::channel(1);
        let keys = [Pubkey::new_unique(), Pubkey::new_unique()];
        let response = Ok(Response {
            context: RpcResponseContext::new(9),
            value: vec![None, Some(Account::default())],
        });
        let recorded = record_multiple(&commands, &keys, &response);
        tokio::time::timeout(Duration::from_secs(1), recorded)
            .await
            .expect("one send fits the channel");
        let Some(Command::Rpc { accounts, slot }) = receiver.recv().await else {
            panic!("want one RPC command");
        };
        assert_eq!(slot, 9);
        assert_eq!(
            accounts,
            vec![(keys[0], None), (keys[1], Some(Account::default()))]
        );
    }

    #[test]
    fn constructors_and_configuration_need_no_tokio_runtime() {
        let commitment = CommitmentConfig::confirmed();
        let timeout = Duration::from_secs(3);
        let url = "http://localhost:8899";
        let clients: [RpcClient<Plain>; 4] = [
            RpcClient::new(url.into()),
            RpcClient::new_with_commitment(url.into(), commitment),
            RpcClient::new_with_timeout(url.into(), timeout),
            RpcClient::new_with_timeout_and_commitment(url.into(), timeout, commitment),
        ];
        assert_eq!(clients[1].commitment(), commitment);
        assert_eq!(clients[3].commitment(), commitment);
        for plain in clients {
            assert_eq!(plain.url(), url);
            assert_eq!(plain.inner().commitment(), plain.commitment());
            let configured: RpcClient<Configured> = plain
                .with_account_sync(AccountSyncConfig {
                    endpoint: "http://localhost:10000".into(),
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(configured.url(), url);
        }
        assert!(matches!(
            RpcClient::new(url.into()).with_account_sync(AccountSyncConfig::default()),
            Err(ConfigError::EndpointUrl(_))
        ));
    }

    #[tokio::test]
    async fn plain_account_methods_use_solana_rpc() {
        let client: RpcClient = RpcClient::from_inner(SolanaRpcClient::new_mock("succeeds".into()));
        let key = Pubkey::new_unique();
        let response = client
            .get_account_with_commitment(&key, CommitmentConfig::finalized())
            .await
            .unwrap();
        assert_eq!(response.context.slot, 1);
        assert!(response.value.is_none());
        assert_eq!(
            client.get_multiple_accounts(&[key, key]).await.unwrap(),
            vec![None, None]
        );
    }

    #[tokio::test]
    async fn cache_hits_take_priority_over_ready_rpc_and_respect_commitment() {
        let key = Pubkey::new_unique();
        let client = configured(&[key]);
        let account = Account {
            lamports: 42,
            data: vec![1, 2],
            ..Default::default()
        };
        seed(&client, key, Some(account.clone()), 12).await;
        assert_eq!(client.get_account(&key).await.unwrap(), account);
        assert_eq!(client.get_account_data(&key).await.unwrap(), vec![1, 2]);
        let confirmed = client
            .get_account_with_commitment(&key, CommitmentConfig::confirmed())
            .await
            .unwrap();
        assert_eq!(confirmed.context.slot, 1);
        assert!(confirmed.value.is_none());
        client.close().await.unwrap();
        assert!(
            client
                .get_account_with_commitment(&key, CommitmentConfig::finalized())
                .await
                .unwrap()
                .value
                .is_none()
        );
    }

    #[tokio::test]
    async fn multiple_reads_use_a_complete_source() {
        let keys = [Pubkey::new_unique(), Pubkey::new_unique()];
        let client = configured(&keys);
        let account = Account {
            lamports: 42,
            ..Default::default()
        };
        let response = client
            .get_multiple_accounts_with_commitment(&keys, CommitmentConfig::finalized())
            .await
            .unwrap();
        assert_eq!(response.context.slot, 1);
        assert_eq!(response.value, vec![None, None]);
        let requested = [keys[0], keys[1], keys[0]];
        seed(&client, keys[0], Some(account.clone()), 12).await;
        seed(&client, keys[1], None, 7).await;
        let response = client
            .get_multiple_accounts_with_commitment(&requested, CommitmentConfig::finalized())
            .await
            .unwrap();
        assert_eq!(response.context.slot, 7);
        assert_eq!(
            response.value,
            vec![Some(account.clone()), None, Some(account)]
        );
        client.close().await.unwrap();
    }

    #[tokio::test]
    async fn rpc_results_are_returned_when_the_account_is_not_wanted() {
        let client = configured(&[]);
        let key = Pubkey::new_unique();
        let response = client
            .get_account_with_commitment(&key, CommitmentConfig::finalized())
            .await
            .unwrap();
        assert_eq!(response.context.slot, 1);
        assert!(response.value.is_none());
        let mut prepared = client
            .mode
            .account_sync
            .prepare(CommitmentConfig::finalized(), vec![key])
            .await
            .unwrap();
        assert!(matches!(
            prepared.buffered.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        client.close().await.unwrap();
    }

    #[tokio::test]
    async fn cloned_clients_share_controls_and_config_snapshots_are_owned() {
        let first = Pubkey::new_unique();
        let second = Pubkey::new_unique();
        let client = configured(&[first]);
        let clone = client.clone();
        let snapshot = client.account_sync_config();
        clone.add_accounts([second, second]).await.unwrap();
        assert_eq!(client.account_sync_config().pinned_accounts.len(), 2);
        clone.remove_accounts([first]).await.unwrap();
        assert_eq!(
            client.account_sync_config().pinned_accounts,
            [second].into()
        );
        assert_eq!(snapshot.pinned_accounts, [first].into());
        clone.replace_accounts([first]).await.unwrap();
        assert_eq!(client.account_sync_config().pinned_accounts, [first].into());
        clone.close().await.unwrap();
        assert!(matches!(
            client.add_accounts([second]).await,
            Err(AccountSyncError::Closed)
        ));
    }

    #[tokio::test]
    async fn account_changes_reach_existing_and_new_lanes() {
        let first = Pubkey::new_unique();
        let second = Pubkey::new_unique();
        let client = configured(&[first]);
        let account = Account {
            lamports: 42,
            ..Default::default()
        };
        seed(&client, first, Some(account.clone()), 12).await;
        client.remove_accounts([first]).await.unwrap();
        assert!(client.get_account(&first).await.is_err());
        client.add_accounts([second]).await.unwrap();
        seed(&client, second, Some(account.clone()), 12).await;
        assert_eq!(client.get_account(&second).await.unwrap(), account);
        let commitment = CommitmentConfig::confirmed();
        let prepared = client
            .mode
            .account_sync
            .prepare(commitment, vec![second])
            .await
            .unwrap();
        start_session(&prepared.commands).await;
        record(
            &prepared.commands,
            vec![(second, Some(account.clone()))],
            13,
        )
        .await;
        assert_eq!(
            client
                .get_account_with_commitment(&second, commitment)
                .await
                .unwrap()
                .value,
            Some(account.clone())
        );
        client.replace_accounts([first]).await.unwrap();
        assert!(client.get_account(&second).await.is_err());
        seed(&client, first, Some(account.clone()), 14).await;
        assert_eq!(client.get_account(&first).await.unwrap(), account);
        client.close().await.unwrap();
    }

    #[test]
    fn buffered_multiple_keeps_positions_and_lowest_slot() {
        let account = Account {
            lamports: 42,
            ..Default::default()
        };
        let values = vec![
            CachedAccount {
                account: Some(account.clone()),
                slot: 12,
                version: 2,
                stream: true,
            },
            CachedAccount {
                account: None,
                slot: 7,
                version: 0,
                stream: false,
            },
            CachedAccount {
                account: Some(account),
                slot: 12,
                version: 2,
                stream: true,
            },
        ];
        let response = buffered_multiple(values).unwrap();
        assert_eq!(response.context.slot, 7);
        assert_eq!(response.value.len(), 3);
        assert_eq!(response.value[0], response.value[2]);
        assert!(response.value[1].is_none());
    }

    fn json_parsed() -> RpcProgramAccountsConfig {
        RpcProgramAccountsConfig {
            account_config: RpcAccountInfoConfig {
                encoding: Some(UiAccountEncoding::JsonParsed),
                commitment: Some(CommitmentConfig::finalized()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn json_parsed_mint_read_error_goes_to_rpc() {
        let client = mock_configured("fails", &[]);
        let accounts = vec![(
            Pubkey::new_unique(),
            Arc::new(token_account(Pubkey::new_unique(), 1)),
        )];
        let answer = client
            .ui_answer(&TOKEN_2022, &json_parsed(), &accounts)
            .await;
        assert!(answer.is_none());
        client.close().await.unwrap();
    }

    #[tokio::test]
    async fn json_parsed_absent_mint_leaves_the_account_out() {
        let client = configured(&[]);
        let accounts = vec![(
            Pubkey::new_unique(),
            Arc::new(token_account(Pubkey::new_unique(), 1)),
        )];
        let answer = client
            .ui_answer(&TOKEN_2022, &json_parsed(), &accounts)
            .await;
        assert_eq!(answer.map(|answer| answer.len()), Some(0));
        client.close().await.unwrap();
    }

    #[tokio::test]
    async fn json_parsed_seeds_mints_and_clock_from_rpc_not_the_account_cache() {
        let mint = Pubkey::new_unique();
        let scaled = mint_account(extended_mint(3, ExtensionType::ScaledUiAmount));
        let mut clock = vec![0; 40];
        clock[32..].copy_from_slice(&1i64.to_le_bytes());
        let clock = Account {
            lamports: 1,
            data: clock,
            ..Default::default()
        };
        let encode = |key, account| encode_ui_account(key, account, Base64, None, None);
        let value = json!({
            "context": { "slot": 5 },
            "value": [encode(&mint, &scaled), encode(&gpa::CLOCK, &clock)],
        });
        let mocks = Mocks::from([(RpcRequest::GetMultipleAccounts, value)]);
        let inner = SolanaRpcClient::new_mock_with_mocks("succeeds".into(), mocks);
        let client = RpcClient::from_inner(inner)
            .with_account_sync(AccountSyncConfig {
                endpoint: silent_endpoint(),
                pinned_accounts: [mint, gpa::CLOCK].into(),
                automatic_subscriptions: false,
                ..Default::default()
            })
            .unwrap();
        // The account cache holds other mint and Clock values, which the answer must not use.
        let plain = mint_account(extended_mint(6, ExtensionType::MintCloseAuthority));
        seed(&client, mint, Some(plain), 12).await;
        seed(&client, gpa::CLOCK, Some(clock.clone()), 12).await;
        let accounts = vec![(Pubkey::new_unique(), Arc::new(token_account(mint, 1_500)))];
        let answer = client
            .ui_answer(&TOKEN_2022, &json_parsed(), &accounts)
            .await;
        let UiAccountData::Json(parsed) = &answer.unwrap()[0].1.data else {
            panic!("want parsed token account");
        };
        assert_eq!(parsed.parsed["info"]["tokenAmount"]["uiAmountString"], "3");
        client.close().await.unwrap();
    }

    #[test]
    fn hit_answer_sorts_by_pubkey_unless_sorting_is_off() {
        let account = Arc::new(Account::default());
        let mut keys: Vec<Pubkey> = (0..8).map(|_| Pubkey::new_unique()).collect();
        keys.sort_by(|a, b| b.cmp(a));
        let accounts: ProgramAccounts = keys.iter().map(|key| (*key, account.clone())).collect();
        let order = |sort_results| {
            let config = RpcProgramAccountsConfig {
                sort_results,
                ..Default::default()
            };
            let answer = hit_answer(&config, accounts.clone(), 1).unwrap();
            answer.into_iter().map(|(key, _)| key).collect::<Vec<_>>()
        };
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(order(None), sorted);
        assert_eq!(order(Some(true)), sorted);
        assert_eq!(order(Some(false)), keys);
    }

    #[tokio::test]
    async fn unavailable_stream_keeps_native_rpc_results() {
        let config = AccountSyncConfig {
            endpoint: "http://127.0.0.1:9".into(),
            ..Default::default()
        };
        let client = RpcClient::from_inner(SolanaRpcClient::new_mock("succeeds".into()))
            .with_account_sync(config)
            .unwrap();
        let keys = [
            Pubkey::new_from_array([1; 32]),
            Pubkey::new_from_array([2; 32]),
        ];
        let response = client
            .get_multiple_accounts_with_commitment(&keys, CommitmentConfig::finalized())
            .await
            .unwrap();
        assert_eq!(response.context.slot, 1);
        assert_eq!(response.value, vec![None, None]);
        let account = client
            .get_account_with_commitment(&keys[0], CommitmentConfig::finalized())
            .await
            .unwrap();
        assert_eq!(account.context.slot, 1);
        assert!(account.value.is_none());
        assert!(client.get_account(&keys[0]).await.is_err());
        client.close().await.unwrap();
    }
}
