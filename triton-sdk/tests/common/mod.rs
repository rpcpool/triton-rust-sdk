//! Setup for the gPA tests: a real account-sync server and a real mainnet RPC endpoint.
//! Missing endpoints fail the tests. Error text never shows the RPC URL, which can hold a token.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde_json::Value;
use solana_account_decoder_client_types::UiAccount;
use solana_client::{
    client_error::Result as SenderResult,
    nonblocking::rpc_client::RpcClient as SolanaRpcClient,
    rpc_client::RpcClientConfig,
    rpc_config::RpcProgramAccountsConfig,
    rpc_request::RpcRequest,
    rpc_sender::{RpcSender, RpcTransportStats},
};
use triton_sdk::{
    AccountSyncConfig, ClientError, CommitmentConfig, Configured, GpaConfig, Pubkey, RpcClient,
};

const DEFAULT_ACCOUNT_SYNC_URL: &str = "http://127.0.0.1:11000";
const ORACLE_TRIES: usize = 5;
const MIN_SLOT_MARGIN: u64 = 100;
// How long a shape may wait for its first owner filter update, and how often the wait checks.
const SEED_WAIT: Duration = Duration::from_secs(20);
const SEED_POLL: Duration = Duration::from_millis(100);
pub const DEFAULT_TTL: Duration = Duration::from_secs(60);
// Shapes 03 and 13: these programs have 0 accounts on mainnet today.
const EMPTY_ON_MAINNET: [&str; 2] = ["03_", "13_"];
// Shapes whose owner filter got a matching update within a few seconds in every run.
const MUST_SEED: [&str; 3] = ["10_", "14_", "15_"];

pub type Accounts = Vec<(Pubkey, UiAccount)>;

pub struct Shape {
    pub name: String,
    pub program: Pubkey,
    pub config: RpcProgramAccountsConfig,
}

/// Returns the 20 baseline call shapes from `tests/fixtures/gpa_baseline.json`.
pub fn shapes() -> Vec<Shape> {
    let raw: Vec<Value> =
        serde_json::from_str(include_str!("../fixtures/gpa_baseline.json")).unwrap();
    raw.into_iter()
        .map(|shape| Shape {
            name: shape["name"].as_str().unwrap().to_string(),
            program: shape["program"].as_str().unwrap().parse().unwrap(),
            config: serde_json::from_value(shape["config"].clone()).unwrap(),
        })
        .collect()
}

/// Returns the baseline shape whose name starts with `prefix`, such as `"05_"`.
pub fn shape(prefix: &str) -> Shape {
    shapes()
        .into_iter()
        .find(|shape| shape.name.starts_with(prefix))
        .unwrap()
}

pub struct Env {
    rpc_url: String,
    account_sync_url: String,
    direct: SolanaRpcClient,
}

impl Env {
    /// Reads `RPC_URL` and `ACCOUNT_SYNC_URL` and checks that both endpoints answer.
    ///
    /// # Panics
    /// When `RPC_URL` is missing, or when either endpoint does not answer.
    pub async fn load() -> Self {
        let rpc_url = non_empty_var("RPC_URL")
            .expect("RPC_URL must be set to a mainnet JSON-RPC endpoint for the gPA tests");
        let account_sync_url =
            non_empty_var("ACCOUNT_SYNC_URL").unwrap_or(DEFAULT_ACCOUNT_SYNC_URL.into());
        check_account_sync(&account_sync_url).await;
        let direct = SolanaRpcClient::new(rpc_url.clone());
        if direct.get_slot().await.is_err() {
            panic!("RPC endpoint in RPC_URL should answer getSlot");
        }
        Self {
            rpc_url,
            account_sync_url,
            direct,
        }
    }

    /// Turns a client error into text without the RPC URL.
    pub fn redact(&self, error: ClientError) -> String {
        error.to_string().replace(&self.rpc_url, "<RPC_URL>")
    }

    /// Unwraps a client result; the panic text has the RPC URL removed.
    pub fn ok<T>(&self, result: Result<T, ClientError>) -> T {
        result.unwrap_or_else(|error| panic!("{}", self.redact(error)))
    }

    /// Sets a live `minContextSlot` when the shape has one, a little below the RPC slot.
    pub async fn live_config(
        &self,
        config: &RpcProgramAccountsConfig,
    ) -> Result<RpcProgramAccountsConfig, String> {
        let mut config = config.clone();
        if config.account_config.min_context_slot.is_some() {
            let commitment = config
                .account_config
                .commitment
                .unwrap_or(CommitmentConfig::finalized());
            let slot = self.slot(commitment).await?;
            config.account_config.min_context_slot = Some(slot.saturating_sub(MIN_SLOT_MARGIN));
        }
        Ok(config)
    }

    pub async fn slot(&self, commitment: CommitmentConfig) -> Result<u64, String> {
        self.direct
            .get_slot_with_commitment(commitment)
            .await
            .map_err(|error| self.redact(error))
    }

    async fn rpc_gpa(
        &self,
        shape: &Shape,
        config: &RpcProgramAccountsConfig,
    ) -> Result<Accounts, String> {
        self.direct
            .get_program_ui_accounts_with_config(&shape.program, config.clone())
            .await
            .map_err(|error| self.redact(error))
    }
}

fn non_empty_var(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

async fn check_account_sync(endpoint: &str) {
    let url = url::Url::parse(endpoint)
        .expect("ACCOUNT_SYNC_URL must start with http:// or https:// for the gPA tests");
    let host = url.host_str().unwrap_or_default();
    let port = url.port_or_known_default().unwrap_or_default();
    let shown = format!("{}://{host}:{port}", url.scheme());
    let connect = tokio::net::TcpStream::connect((host, port));
    if !matches!(
        tokio::time::timeout(Duration::from_secs(3), connect).await,
        Ok(Ok(_))
    ) {
        panic!("account-sync server should be running at {shown} (set ACCOUNT_SYNC_URL)");
    }
}

/// A configured SDK client whose RPC getProgramAccounts calls are counted.
pub struct Sdk {
    pub client: RpcClient<Configured>,
    gpa_calls: Arc<AtomicUsize>,
    gpa_done: Arc<AtomicUsize>,
}

impl Sdk {
    pub fn new(env: &Env, ttl: Duration) -> Self {
        let gpa_calls = Arc::new(AtomicUsize::new(0));
        let gpa_done = Arc::new(AtomicUsize::new(0));
        let sender = CountingSender {
            inner: SolanaRpcClient::new(env.rpc_url.clone()),
            url: env.rpc_url.clone(),
            gpa_calls: gpa_calls.clone(),
            gpa_done: gpa_done.clone(),
        };
        let inner = SolanaRpcClient::new_sender(
            sender,
            RpcClientConfig::with_commitment(CommitmentConfig::finalized()),
        );
        let client = RpcClient::from_inner(inner)
            .with_account_sync(AccountSyncConfig {
                endpoint: env.account_sync_url.clone(),
                gpa: Some(GpaConfig { ttl }),
                ..Default::default()
            })
            .unwrap_or_else(|error| panic!("account-sync config should be valid: {error}"));
        Self {
            client,
            gpa_calls,
            gpa_done,
        }
    }

    /// Closes the client. The panic uses the error's fixed text, which holds no endpoint.
    pub async fn close(&self) {
        if let Err(error) = self.client.close().await {
            panic!("closing the SDK client failed: {error}");
        }
    }

    pub fn gpa_calls(&self) -> usize {
        self.gpa_calls.load(Ordering::SeqCst)
    }

    // True when no RPC getProgramAccounts call is in flight.
    fn gpa_idle(&self) -> bool {
        self.gpa_done.load(Ordering::SeqCst) == self.gpa_calls()
    }

    pub async fn gpa(
        &self,
        shape: &Shape,
        config: &RpcProgramAccountsConfig,
    ) -> Result<Accounts, ClientError> {
        self.client
            .get_program_ui_accounts_with_config(&shape.program, config.clone())
            .await
    }
}

struct CountingSender {
    inner: SolanaRpcClient,
    url: String,
    gpa_calls: Arc<AtomicUsize>,
    gpa_done: Arc<AtomicUsize>,
}

#[async_trait]
impl RpcSender for CountingSender {
    async fn send(&self, request: RpcRequest, params: Value) -> SenderResult<Value> {
        if request != RpcRequest::GetProgramAccounts {
            return self.inner.send(request, params).await;
        }
        self.gpa_calls.fetch_add(1, Ordering::SeqCst);
        let result = self.inner.send(request, params).await;
        self.gpa_done.fetch_add(1, Ordering::SeqCst);
        result
    }

    fn get_transport_stats(&self) -> RpcTransportStats {
        RpcTransportStats::default()
    }

    fn url(&self) -> String {
        self.url.clone()
    }
}

/// Checks the seed contract of a shape, then checks the SDK against RPC.
///
/// The first call goes to RPC. The first stream update through the shape's owner filter starts
/// the seed load, and later calls make no RPC call. A shape with no such update within
/// `SEED_WAIT` stays on RPC; then every call must still match RPC.
///
/// # Errors
/// Text naming a wrong RPC call count, and any difference from RPC.
pub async fn check_shape(env: &Env, sdk: &Sdk, shape: &Shape) -> Result<(), String> {
    if first_call_then_seed(env, sdk, shape).await? {
        return check_hits(env, sdk, shape).await;
    }
    if MUST_SEED
        .iter()
        .any(|prefix| shape.name.starts_with(prefix))
    {
        return Err(format!("no seed in {SEED_WAIT:?}; this shape must seed"));
    }
    let count = compare_with_rpc(env, sdk, shape).await?;
    check_count(shape, count)?;
    println!(
        "{}: no owner filter update in {SEED_WAIT:?}; every call went to RPC and matched",
        shape.name
    );
    Ok(())
}

/// Checks a seeded shape against RPC and checks that no SDK call reached RPC.
///
/// # Errors
/// Text naming the RPC calls the SDK made, and any difference from RPC.
pub async fn check_hits(env: &Env, sdk: &Sdk, shape: &Shape) -> Result<(), String> {
    let calls = sdk.gpa_calls();
    let count = compare_with_rpc(env, sdk, shape).await?;
    check_count(shape, count)?;
    match sdk.gpa_calls() - calls {
        0 => Ok(()),
        extra => Err(format!(
            "{extra} RPC getProgramAccounts calls after the seed (want 0)"
        )),
    }
}

/// Makes the first call, which must go to RPC, then waits up to `SEED_WAIT` for the seed load.
///
/// A probe call is made only while no RPC call is in flight. A probe that reaches RPC is a
/// miss: the seed load returned, but the lane did not have it yet. A seed load can run more
/// than once, because the lane retries it while RPC is behind the stream.
///
/// # Returns
/// True when a probe is served from the cache, false when no seed load started.
///
/// # Errors
/// When the first call is not one RPC call, or when a seed load started but the cache never
/// served.
pub async fn first_call_then_seed(env: &Env, sdk: &Sdk, shape: &Shape) -> Result<bool, String> {
    let started = tokio::time::Instant::now();
    let first = sdk.gpa_calls() + 1;
    call(env, sdk, shape).await?;
    if sdk.gpa_calls() != first {
        return Err("the first call should make exactly one RPC call".into());
    }
    let mut misses = 0;
    while started.elapsed() < SEED_WAIT {
        let calls = sdk.gpa_calls();
        if calls == first || !sdk.gpa_idle() {
            tokio::time::sleep(SEED_POLL).await;
            continue;
        }
        call(env, sdk, shape).await?;
        if sdk.gpa_calls() == calls {
            let loads = calls - first - misses;
            let waited = started.elapsed();
            println!("{}: seeded in {waited:?}, {loads} seed load(s)", shape.name);
            return Ok(true);
        }
        misses += 1;
    }
    match sdk.gpa_calls() - first - misses {
        0 => Ok(false),
        _ => Err("a seed load started but the cache never served the shape".into()),
    }
}

async fn call(env: &Env, sdk: &Sdk, shape: &Shape) -> Result<(), String> {
    let config = env.live_config(&shape.config).await?;
    sdk.gpa(shape, &config)
        .await
        .map(drop)
        .map_err(|error| env.redact(error))
}

/// Reads RPC, then the SDK, then RPC again, and retries a few times on a difference.
///
/// The SDK must hold every key both RPC reads hold and no key neither holds. An account
/// must equal RPC only when both RPC reads agree on it; one that changed in between is skipped.
/// Returns the account count of the matching RPC read.
async fn compare_with_rpc(env: &Env, sdk: &Sdk, shape: &Shape) -> Result<usize, String> {
    let mut last = String::new();
    for _ in 0..ORACLE_TRIES {
        let config = env.live_config(&shape.config).await?;
        let before = env.rpc_gpa(shape, &config).await?;
        let got = sdk
            .gpa(shape, &config)
            .await
            .map_err(|error| env.redact(error))?;
        let after = env.rpc_gpa(shape, &config).await?;
        match compare(&got, &before, &after) {
            Ok(()) => return Ok(after.len()),
            Err(reason) => last = reason,
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Err(format!("differs after {ORACLE_TRIES} tries: {last}"))
}

fn check_count(shape: &Shape, count: usize) -> Result<(), String> {
    println!("{}: {count} accounts", shape.name);
    let allowed = EMPTY_ON_MAINNET
        .iter()
        .any(|prefix| shape.name.starts_with(prefix));
    if count == 0 && !allowed {
        return Err("RPC returned no accounts; pick values that match real accounts".into());
    }
    Ok(())
}

fn compare(got: &Accounts, before: &Accounts, after: &Accounts) -> Result<(), String> {
    let got_map = by_key(got);
    if got_map.len() != got.len() {
        return Err("SDK returned a pubkey twice".into());
    }
    let (before, after) = (by_key(before), by_key(after));
    if let Some(key) = before
        .keys()
        .find(|key| after.contains_key(*key) && !got_map.contains_key(*key))
    {
        return Err(format!("SDK is missing {key}"));
    }
    got_map
        .iter()
        .try_for_each(|(key, account)| check_account(key, account, before.get(key), after.get(key)))
}

fn check_account(
    key: &Pubkey,
    account: &Value,
    before: Option<&Value>,
    after: Option<&Value>,
) -> Result<(), String> {
    if before.is_none() && after.is_none() {
        return Err(format!("SDK has extra account {key}"));
    }
    if before.is_some() && before == after && before != Some(account) {
        return Err(format!("SDK account {key} differs from RPC"));
    }
    Ok(())
}

fn by_key(accounts: &Accounts) -> HashMap<Pubkey, Value> {
    accounts
        .iter()
        .map(|(key, account)| (*key, comparable(account)))
        .collect()
}

// Binary data is compared decoded, because two zstd encoders can give different bytes.
// The JSON text round trip gives floats as a client parses them from RPC.
fn comparable(account: &UiAccount) -> Value {
    let text = serde_json::to_string(account).unwrap();
    let mut value: Value = serde_json::from_str(&text).unwrap();
    if let Some(bytes) = account.data.decode() {
        value["data"] = Value::from(bytes);
    }
    value
}
