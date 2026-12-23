//! Calls each request of the requests file through the SDK gPA cache until SIGINT or SIGTERM.
//! Exports call latency, errors, answer size, SDK cache size, memory and SDK-versus-RPC checks.

use std::{
    collections::{HashMap, HashSet},
    env,
    hash::{DefaultHasher, Hash, Hasher},
    net::SocketAddr,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use metrics::{Counter, Gauge, Histogram, counter, gauge, histogram};
use metrics_exporter_prometheus::{BuildError, PrometheusBuilder};
use serde::Deserialize;
use serde_json::Value;
use solana_account_decoder_client_types::{UiAccount, UiAccountData};
use solana_pubkey::Pubkey;
use solana_rpc_client_api::config::RpcProgramAccountsConfig;
use tokio::{
    signal::unix::{SignalKind, signal},
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, interval_at},
};
use triton_sdk::{AccountSyncConfig, CacheStats, Configured, GpaConfig, RpcClient};

const DEFAULT_RATE: &str = "10";
const DEFAULT_METRICS_ADDR: &str = "0.0.0.0:9100";
const STATS_PERIOD: Duration = Duration::from_secs(5);
const DEFAULT_CHECK_PERIOD: &str = "10";
/// Wait before a mismatch is checked again, as the SDK may be a few slots behind RPC.
const CHECK_RETRY_WAIT: Duration = Duration::from_secs(1);

/// Upper bounds, in seconds, of the call latency histogram buckets.
const BUCKETS: [f64; 18] = [
    0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0,
    2.5, 5.0, 10.0, 30.0,
];

const NAME_LABEL: &str = "gpa_load_request_name";
const IN_FLIGHT: &str = "gpa_load_calls_in_flight";

struct Settings {
    requests: Vec<Request>,
    periods: Vec<Duration>,
    metrics_addr: SocketAddr,
    account_sync_url: String,
    rpc_url: String,
    /// Time between two SDK-versus-RPC checks, or `None` when checks are off.
    check_period: Option<Duration>,
}

/// One getProgramAccounts call to repeat, taken from the requests file.
#[derive(Clone, Debug)]
struct Request {
    /// Label value for this request's metrics.
    name: String,
    /// Share of the total call rate.
    weight: f64,
    /// The program id in `params[0]`.
    program: Pubkey,
    /// The config in `params[1]`, or the default config when it is missing or null.
    config: RpcProgramAccountsConfig,
}

#[derive(Deserialize)]
struct Entry {
    name: String,
    weight: f64,
    request: Value,
}

#[derive(Deserialize)]
struct Body {
    method: String,
    #[serde(default)]
    params: Vec<Value>,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("gpa-load: {message}");
            ExitCode::FAILURE
        }
    }
}

// Every error is a fixed message: SDK errors can hold the RPC URL and its token.
async fn run() -> Result<(), String> {
    let settings = settings()?;
    builder()
        .and_then(|builder| builder.with_http_listener(settings.metrics_addr).install())
        .map_err(|error| format!("cannot start the metrics listener: {error}"))?;
    eprintln!(
        "gpa-load: {} requests, metrics on {}",
        settings.requests.len(),
        settings.metrics_addr
    );
    let config = AccountSyncConfig {
        endpoint: settings.account_sync_url,
        gpa: Some(GpaConfig::default()),
        ..Default::default()
    };
    let client = RpcClient::new(settings.rpc_url.clone())
        .with_account_sync(config)
        .map_err(|_| "ACCOUNT_SYNC_URL is not a valid account-sync endpoint".to_string())?;
    let requests: Vec<Arc<Request>> = settings.requests.into_iter().map(Arc::new).collect();
    let mut tasks = JoinSet::new();
    start_tickers(&mut tasks, &client, &requests, &settings.periods);
    tasks.spawn(stats_loop(client.clone()));
    if let Some(period) = settings.check_period {
        let rpc = RpcClient::new(settings.rpc_url);
        tasks.spawn(check_loop(client.clone(), rpc, requests, period));
    }
    wait_for_signal().await?;
    tasks.abort_all();
    if client.close().await.is_err() {
        eprintln!("gpa-load: account sync did not close cleanly");
    }
    Ok(())
}

fn settings() -> Result<Settings, String> {
    let path = required("REQUESTS_FILE")?;
    let text = std::fs::read_to_string(&path)
        .map_err(|error| format!("cannot read REQUESTS_FILE {path}: {error}"))?;
    let requests = load(&text)?;
    let periods = periods(&requests, rate()?)?;
    Ok(Settings {
        requests,
        periods,
        metrics_addr: metrics_addr()?,
        account_sync_url: required("ACCOUNT_SYNC_URL")?,
        rpc_url: rpc_url()?,
        check_period: parse_check_period(
            &env::var("CHECK_PERIOD").unwrap_or_else(|_| DEFAULT_CHECK_PERIOD.to_string()),
        )?,
    })
}

/// Parses `CHECK_PERIOD`, the seconds between two SDK-versus-RPC checks.
///
/// # Arguments
/// * `text` - The variable's value.
///
/// # Returns
/// The period, or `None` for `0`, which turns checks off.
///
/// # Errors
/// A message when the value is not a finite number of seconds, zero or above.
fn parse_check_period(text: &str) -> Result<Option<Duration>, String> {
    let period = text
        .trim()
        .parse::<f64>()
        .ok()
        .filter(|seconds| *seconds >= 0.0)
        .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
        .ok_or("CHECK_PERIOD must be a number of seconds, or 0 to turn checks off")?;
    Ok((!period.is_zero()).then_some(period))
}

fn required(name: &str) -> Result<String, String> {
    let value = env::var(name).unwrap_or_default();
    match value.trim() {
        "" => Err(format!("{name} must be set and not empty")),
        value => Ok(value.to_string()),
    }
}

fn rate() -> Result<f64, String> {
    let text = env::var("RATE").unwrap_or_else(|_| DEFAULT_RATE.to_string());
    text.trim()
        .parse::<f64>()
        .ok()
        .filter(|rate| rate.is_finite() && *rate > 0.0)
        .ok_or_else(|| "RATE must be a finite number of calls per second above zero".to_string())
}

fn metrics_addr() -> Result<SocketAddr, String> {
    let text = env::var("METRICS_ADDR").unwrap_or_else(|_| DEFAULT_METRICS_ADDR.to_string());
    text.trim()
        .parse()
        .map_err(|_| format!("METRICS_ADDR must be an address like {DEFAULT_METRICS_ADDR}"))
}

// Reads RPC_URL_FILE when set, else RPC_URL. The URL is never printed.
fn rpc_url() -> Result<String, String> {
    let Ok(path) = env::var("RPC_URL_FILE") else {
        return required("RPC_URL");
    };
    let text = std::fs::read_to_string(&path)
        .map_err(|error| format!("cannot read RPC_URL_FILE {path}: {error}"))?;
    match text.trim() {
        "" => Err(format!("RPC_URL_FILE {path} is empty")),
        url => Ok(url.to_string()),
    }
}

/// Parses the requests file: a JSON array of `{"name", "weight", "request"}` entries.
///
/// # Arguments
/// * `text` - The file content.
///
/// # Returns
/// One [`Request`] per entry, in file order.
///
/// # Errors
/// A message with the entry index and name when the file is empty, a name is empty or repeated,
/// a weight is not a finite number above zero, or a request is not a valid getProgramAccounts call.
fn load(text: &str) -> Result<Vec<Request>, String> {
    let entries: Vec<Entry> =
        serde_json::from_str(text).map_err(|error| format!("requests file: {error}"))?;
    if entries.is_empty() {
        return Err("requests file has no entries".to_string());
    }
    let mut names = HashSet::new();
    entries
        .into_iter()
        .enumerate()
        .map(|(index, entry)| {
            let name = entry.name.clone();
            let request = parse_entry(entry).map_err(|e| format!("entry {index} {name:?}: {e}"))?;
            if !names.insert(name.clone()) {
                return Err(format!("entry {index} {name:?}: duplicate name"));
            }
            Ok(request)
        })
        .collect()
}

fn parse_entry(entry: Entry) -> Result<Request, String> {
    if entry.name.trim().is_empty() {
        return Err("name is empty".to_string());
    }
    if !(entry.weight.is_finite() && entry.weight > 0.0) {
        return Err("weight must be a finite number above zero".to_string());
    }
    let body: Body =
        serde_json::from_value(entry.request).map_err(|error| format!("request: {error}"))?;
    if body.method != "getProgramAccounts" {
        return Err("method must be getProgramAccounts".to_string());
    }
    Ok(Request {
        name: entry.name,
        weight: entry.weight,
        program: parse_program(body.params.first())?,
        config: parse_config(body.params.get(1))?,
    })
}

fn parse_program(value: Option<&Value>) -> Result<Pubkey, String> {
    let text = value
        .and_then(Value::as_str)
        .ok_or("params[0] must be a program id string")?;
    text.parse()
        .map_err(|_| "params[0] is not a valid program id".to_string())
}

fn parse_config(value: Option<&Value>) -> Result<RpcProgramAccountsConfig, String> {
    match value {
        None | Some(Value::Null) => Ok(RpcProgramAccountsConfig::default()),
        Some(value) => RpcProgramAccountsConfig::deserialize(value)
            .map_err(|error| format!("params[1]: {error}")),
    }
}

/// Works out the wait between two calls of each request, so all calls add up to `rate` per second.
///
/// Request `i` runs every `sum_of_weights / (rate * weight_i)` seconds.
///
/// # Arguments
/// * `requests` - The loaded requests.
/// * `rate` - Total calls per second, a finite number above zero.
///
/// # Returns
/// One period per request, in the same order.
///
/// # Errors
/// A message naming the request when its period is zero or too large for a [`Duration`].
fn periods(requests: &[Request], rate: f64) -> Result<Vec<Duration>, String> {
    let total: f64 = requests.iter().map(|request| request.weight).sum();
    requests
        .iter()
        .map(|request| {
            Duration::try_from_secs_f64(total / (rate * request.weight))
                .ok()
                .filter(|period| !period.is_zero())
                .ok_or_else(|| format!("{:?}: period out of range, check RATE", request.name))
        })
        .collect()
}

/// Returns when request `index` of `count` makes its first call, so the first calls spread out.
///
/// # Arguments
/// * `period` - The request's period.
/// * `index` - The request's position in the file.
/// * `count` - The number of requests.
///
/// # Returns
/// `period * index / count`.
fn start_offset(period: Duration, index: usize, count: usize) -> Duration {
    period.mul_f64(index as f64 / count as f64)
}

fn start_tickers(
    tasks: &mut JoinSet<()>,
    client: &RpcClient<Configured>,
    requests: &[Arc<Request>],
    periods: &[Duration],
) {
    let now = Instant::now();
    let count = requests.len();
    for (index, (request, &period)) in requests.iter().zip(periods).enumerate() {
        let start = now + start_offset(period, index, count);
        tasks.spawn(ticker(client.clone(), request.clone(), start, period));
    }
}

// Starts one call per period. Each call runs in its own task, so a slow call delays nothing.
async fn ticker(
    client: RpcClient<Configured>,
    request: Arc<Request>,
    start: Instant,
    period: Duration,
) {
    let metrics = CallMetrics::new(&request.name);
    let mut ticks = interval_at(start, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        tokio::spawn(call(client.clone(), request.clone(), metrics.clone()));
    }
}

async fn call(client: RpcClient<Configured>, request: Arc<Request>, metrics: CallMetrics) {
    let _in_flight = InFlight::start();
    let started = Instant::now();
    let result = client
        .get_program_ui_accounts_with_config(&request.program, request.config.clone())
        .await;
    metrics.record(
        started.elapsed(),
        result.ok().map(|accounts| accounts.len()),
    );
}

// Copies the SDK cache totals and the resident memory into the gauges. A failed read is skipped.
async fn stats_loop(client: RpcClient<Configured>) {
    let mut ticks = interval(STATS_PERIOD);
    loop {
        ticks.tick().await;
        if let Ok(stats) = client.cache_stats().await {
            record_cache(&stats);
        }
        if let Some(bytes) = resident_bytes() {
            record_resident(bytes);
        }
    }
}

// Checks one request per period against RPC, in file order, round and round.
async fn check_loop(
    sdk: RpcClient<Configured>,
    rpc: RpcClient,
    requests: Vec<Arc<Request>>,
    period: Duration,
) {
    let mut ticks = interval(period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    for request in requests.iter().cycle() {
        ticks.tick().await;
        let outcome = check(&sdk, &rpc, request).await;
        record_check(&request.name, &outcome);
    }
}

/// The result of comparing one SDK answer with RPC.
#[derive(Debug, PartialEq)]
enum Check {
    /// The SDK matched RPC. `skipped` accounts changed between the two RPC reads.
    Match { skipped: usize },
    /// The SDK differed from RPC, for the given reason.
    Mismatch(String),
    /// An RPC read failed, so nothing was compared.
    RpcError,
    /// The SDK call failed, so nothing was compared.
    SdkError,
}

impl Check {
    /// Returns the `result` label of `gpa_load_check_total`.
    fn label(&self) -> &'static str {
        match self {
            Check::Match { .. } => "match",
            Check::Mismatch(_) => "mismatch",
            Check::RpcError => "rpc_error",
            Check::SdkError => "sdk_error",
        }
    }
}

// A mismatch counts only when it is still there after CHECK_RETRY_WAIT.
async fn check(sdk: &RpcClient<Configured>, rpc: &RpcClient, request: &Request) -> Check {
    let first = check_once(sdk, rpc, request).await;
    if !matches!(first, Check::Mismatch(_)) {
        return first;
    }
    tokio::time::sleep(CHECK_RETRY_WAIT).await;
    check_once(sdk, rpc, request).await
}

// Reads RPC, then the SDK, then RPC again. Each answer is reduced to fingerprints at once,
// so a large answer is not held three times.
async fn check_once(sdk: &RpcClient<Configured>, rpc: &RpcClient, request: &Request) -> Check {
    let read_rpc = || async {
        rpc.get_program_ui_accounts_with_config(&request.program, request.config.clone())
            .await
            .ok()
            .map(fingerprints)
    };
    let Some(before) = read_rpc().await else {
        return Check::RpcError;
    };
    let Ok(answer) = sdk
        .get_program_ui_accounts_with_config(&request.program, request.config.clone())
        .await
    else {
        return Check::SdkError;
    };
    let count = answer.len();
    let got = fingerprints(answer);
    if got.len() != count {
        return Check::Mismatch("the SDK returned a pubkey twice".to_string());
    }
    let Some(after) = read_rpc().await else {
        return Check::RpcError;
    };
    compare(&got, &before, &after)
}

/// What a check compares of one account: every field, with the data as a hash of its bytes.
#[derive(Debug, PartialEq)]
struct Fingerprint {
    lamports: u64,
    owner: String,
    executable: bool,
    rent_epoch: u64,
    space: Option<u64>,
    data: u64,
}

impl Fingerprint {
    /// Reduces one account of an answer to its fingerprint.
    ///
    /// # Arguments
    /// * `account` - The account, in any encoding.
    ///
    /// # Returns
    /// The fingerprint. Binary data is hashed decoded, so two zstd encoders of the same bytes match.
    fn of(account: &UiAccount) -> Self {
        Self {
            lamports: account.lamports,
            owner: account.owner.clone(),
            executable: account.executable,
            rent_epoch: account.rent_epoch,
            space: account.space,
            data: data_hash(&account.data),
        }
    }
}

type Fingerprints = HashMap<Pubkey, Fingerprint>;

/// Reduces an answer to fingerprints by pubkey, dropping each account as it goes.
///
/// # Arguments
/// * `accounts` - A getProgramAccounts answer.
///
/// # Returns
/// One fingerprint per pubkey. A repeated pubkey keeps one entry, so the map is shorter.
fn fingerprints(accounts: Vec<(Pubkey, UiAccount)>) -> Fingerprints {
    accounts
        .into_iter()
        .map(|(key, account)| (key, Fingerprint::of(&account)))
        .collect()
}

fn data_hash(data: &UiAccountData) -> u64 {
    let mut hasher = DefaultHasher::new();
    match data.decode() {
        Some(bytes) => bytes.hash(&mut hasher),
        None => serde_json::to_string(data)
            .unwrap_or_default()
            .hash(&mut hasher),
    }
    hasher.finish()
}

/// Compares the SDK answer with two RPC reads, one before it and one after.
///
/// The SDK must hold every key both RPC reads hold and no key neither holds. An account must
/// equal RPC only when both RPC reads agree on it; the others are counted as skipped.
///
/// # Arguments
/// * `got` - The SDK answer.
/// * `before` - The RPC read before the SDK call.
/// * `after` - The RPC read after the SDK call.
///
/// # Returns
/// [`Check::Match`] with the skipped count, or [`Check::Mismatch`] naming the first difference.
fn compare(got: &Fingerprints, before: &Fingerprints, after: &Fingerprints) -> Check {
    if let Some(key) = before
        .keys()
        .find(|key| after.contains_key(*key) && !got.contains_key(*key))
    {
        return Check::Mismatch(format!("missing account {key}"));
    }
    let mut skipped = 0;
    for (key, account) in got {
        match (before.get(key), after.get(key)) {
            (None, None) => return Check::Mismatch(format!("extra account {key}")),
            (Some(rpc), Some(again)) if rpc == again && rpc != account => {
                let field = differing_field(rpc, account);
                return Check::Mismatch(format!("account {key} differs in {field}"));
            }
            (Some(rpc), Some(again)) if rpc == again => {}
            _ => skipped += 1,
        }
    }
    Check::Match { skipped }
}

fn differing_field(rpc: &Fingerprint, sdk: &Fingerprint) -> &'static str {
    [
        ("lamports", rpc.lamports != sdk.lamports),
        ("data", rpc.data != sdk.data),
        ("owner", rpc.owner != sdk.owner),
        ("executable", rpc.executable != sdk.executable),
        ("rentEpoch", rpc.rent_epoch != sdk.rent_epoch),
        ("space", rpc.space != sdk.space),
    ]
    .into_iter()
    .find_map(|(field, differs)| differs.then_some(field))
    .unwrap_or("an unknown field")
}

/// Counts one check in `gpa_load_check_total` and prints the reason of a mismatch.
///
/// # Arguments
/// * `name` - The request name.
/// * `outcome` - The check result. Errors are not printed: they can hold the RPC URL.
fn record_check(name: &str, outcome: &Check) {
    counter!("gpa_load_check_total", NAME_LABEL => name.to_string(), "result" => outcome.label())
        .increment(1);
    match outcome {
        Check::Match { skipped } => {
            counter!("gpa_load_check_skipped_accounts_total", NAME_LABEL => name.to_string())
                .increment(*skipped as u64);
        }
        Check::Mismatch(reason) => eprintln!("gpa-load: check {name}: {reason}"),
        Check::RpcError | Check::SdkError => {}
    }
}

async fn wait_for_signal() -> Result<(), String> {
    let mut terminate = signal(SignalKind::terminate())
        .map_err(|error| format!("cannot listen for SIGTERM: {error}"))?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
    Ok(())
}

/// Returns an exporter config that writes histograms with [`BUCKETS`], not summaries.
///
/// # Returns
/// A [`PrometheusBuilder`] with no listener set.
///
/// # Errors
/// [`BuildError`] if the buckets are rejected.
fn builder() -> Result<PrometheusBuilder, BuildError> {
    PrometheusBuilder::new().set_buckets(&BUCKETS)
}

/// The metrics of one request name.
#[derive(Clone)]
struct CallMetrics {
    duration: Histogram,
    errors: Counter,
    accounts: Gauge,
}

impl CallMetrics {
    /// Registers the metrics of one request name with the installed recorder.
    ///
    /// # Arguments
    /// * `name` - The request name, used as the `gpa_load_request_name` label.
    ///
    /// # Returns
    /// Handles that record into the latency histogram, error counter and answer size gauge.
    fn new(name: &str) -> Self {
        Self {
            duration: histogram!("gpa_load_call_duration_seconds", NAME_LABEL => name.to_string()),
            errors: counter!("gpa_load_call_errors_total", NAME_LABEL => name.to_string()),
            accounts: gauge!("gpa_load_answer_accounts", NAME_LABEL => name.to_string()),
        }
    }

    /// Records one call.
    ///
    /// # Arguments
    /// * `elapsed` - How long the call took, good or not.
    /// * `accounts` - The account count of a good answer, or `None` for an error.
    fn record(&self, elapsed: Duration, accounts: Option<usize>) {
        self.duration.record(elapsed);
        match accounts {
            Some(count) => self.accounts.set(count as f64),
            None => self.errors.increment(1),
        }
    }
}

/// Counts one call in `gpa_load_calls_in_flight` until it is dropped.
struct InFlight(Gauge);

impl InFlight {
    /// Adds one to `gpa_load_calls_in_flight`.
    ///
    /// # Returns
    /// A guard that takes the one away again when dropped.
    fn start() -> Self {
        let gauge = gauge!(IN_FLIGHT);
        gauge.increment(1.0);
        Self(gauge)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.decrement(1.0);
    }
}

/// Sets the SDK cache gauges, labelled by commitment, from one [`CacheStats`] snapshot.
///
/// # Arguments
/// * `stats` - The value of `RpcClient::cache_stats`.
fn record_cache(stats: &CacheStats) {
    for gpa in &stats.gpa {
        let commitment = gpa.commitment.commitment.to_string();
        gauge!("gpa_load_sdk_gpa_query_count", "commitment" => commitment.clone())
            .set(gpa.queries as f64);
        gauge!("gpa_load_sdk_gpa_account_count", "commitment" => commitment.clone())
            .set(gpa.accounts as f64);
        gauge!("gpa_load_sdk_gpa_data_size_bytes", "commitment" => commitment.clone())
            .set(gpa.data_bytes as f64);
        gauge!("gpa_load_sdk_gpa_queue_count", "commitment" => commitment.clone())
            .set(gpa.queued_commands as f64);
        counter!("gpa_load_sdk_gpa_stream_errors_total", "commitment" => commitment)
            .absolute(gpa.stream_errors);
    }
    for account in &stats.accounts {
        let commitment = account.commitment.commitment.to_string();
        gauge!("gpa_load_sdk_account_cached_count", "commitment" => commitment.clone())
            .set(account.cached as f64);
        gauge!("gpa_load_sdk_account_data_size_bytes", "commitment" => commitment.clone())
            .set(account.data_bytes as f64);
        counter!("gpa_load_sdk_account_stream_errors_total", "commitment" => commitment)
            .absolute(account.stream_errors);
    }
}

/// Sets `process_resident_memory_bytes`.
///
/// # Arguments
/// * `bytes` - The resident memory, from [`resident_bytes`].
fn record_resident(bytes: u64) {
    gauge!("process_resident_memory_bytes").set(bytes as f64);
}

/// Reads the resident memory of this process from the `VmRSS` line of `/proc/self/status`.
///
/// # Returns
/// The size in bytes, or `None` when the file is missing or has no valid `VmRSS` line.
fn resident_bytes() -> Option<u64> {
    parse_vm_rss(&std::fs::read_to_string("/proc/self/status").ok()?)
}

fn parse_vm_rss(status: &str) -> Option<u64> {
    let value = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kib: u64 = value.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account_decoder::encode_ui_account;
    use solana_account_decoder_client_types::UiAccountEncoding;
    use triton_sdk::{AccountStats, CommitmentConfig, GpaStats};

    const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";

    fn entry(name: &str, weight: &str, request: &str) -> String {
        format!(r#"{{"name": "{name}", "weight": {weight}, "request": {request}}}"#)
    }

    fn gpa(params: &str) -> String {
        format!(
            r#"{{"jsonrpc": "2.0", "id": 1, "method": "getProgramAccounts", "params": {params}}}"#
        )
    }

    fn file(entries: &[String]) -> String {
        format!("[{}]", entries.join(","))
    }

    // Runs `record` against a fresh recorder and returns the /metrics text.
    fn render(record: impl FnOnce()) -> String {
        let recorder = builder().unwrap().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, record);
        handle.render()
    }

    #[test]
    fn valid_entry_parses() {
        let params = format!(
            r#"["{SYSTEM_PROGRAM}", {{"encoding": "base64", "commitment": "confirmed",
            "filters": [{{"dataSize": 165}}, {{"memcmp": {{"offset": 0, "bytes": "2"}}}}]}}]"#
        );
        let requests = load(&file(&[entry("a", "2.5", &gpa(&params))])).unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].name, "a");
        assert_eq!(requests[0].weight, 2.5);
        assert_eq!(requests[0].program.to_string(), SYSTEM_PROGRAM);
        assert_eq!(requests[0].config.filters.as_ref().unwrap().len(), 2);
    }

    #[test]
    fn missing_config_gives_default() {
        let params = format!(r#"["{SYSTEM_PROGRAM}"]"#);
        let requests = load(&file(&[entry("a", "1", &gpa(&params))])).unwrap();
        assert!(requests[0].config.filters.is_none());
        assert!(requests[0].config.account_config.encoding.is_none());
    }

    #[test]
    fn wrong_method_is_rejected() {
        let request = format!(r#"{{"method": "getAccountInfo", "params": ["{SYSTEM_PROGRAM}"]}}"#);
        let error = load(&file(&[entry("a", "1", &request)])).unwrap_err();
        assert!(error.contains("getProgramAccounts"), "{error}");
    }

    #[test]
    fn bad_program_is_rejected() {
        let error = load(&file(&[entry("a", "1", &gpa(r#"["not-a-key"]"#))])).unwrap_err();
        assert!(error.contains("params[0]"), "{error}");
    }

    #[test]
    fn bad_config_is_rejected() {
        let params = format!(r#"["{SYSTEM_PROGRAM}", {{"filters": 7}}]"#);
        let error = load(&file(&[entry("a", "1", &gpa(&params))])).unwrap_err();
        assert!(error.contains("params[1]"), "{error}");
    }

    #[test]
    fn zero_and_negative_weights_are_rejected() {
        let request = gpa(&format!(r#"["{SYSTEM_PROGRAM}"]"#));
        for weight in ["0", "-1"] {
            let error = load(&file(&[entry("a", weight, &request)])).unwrap_err();
            assert!(error.contains("weight"), "{error}");
        }
    }

    #[test]
    fn non_finite_weight_is_rejected() {
        // JSON has no NaN or infinity, so the entry is built in code.
        for weight in [f64::NAN, f64::INFINITY] {
            let entry = Entry {
                name: "a".to_string(),
                weight,
                request: serde_json::from_str(&gpa(&format!(r#"["{SYSTEM_PROGRAM}"]"#))).unwrap(),
            };
            assert!(parse_entry(entry).unwrap_err().contains("weight"));
        }
    }

    #[test]
    fn duplicate_name_is_rejected() {
        let request = gpa(&format!(r#"["{SYSTEM_PROGRAM}"]"#));
        let text = file(&[entry("a", "1", &request), entry("a", "1", &request)]);
        let error = load(&text).unwrap_err();
        assert!(
            error.contains("entry 1") && error.contains("duplicate"),
            "{error}"
        );
    }

    #[test]
    fn empty_name_and_empty_file_are_rejected() {
        let request = gpa(&format!(r#"["{SYSTEM_PROGRAM}"]"#));
        assert!(
            load(&file(&[entry(" ", "1", &request)]))
                .unwrap_err()
                .contains("name")
        );
        assert!(load("[]").unwrap_err().contains("no entries"));
    }

    #[test]
    fn periods_use_the_file_weight_sum() {
        let request = gpa(&format!(r#"["{SYSTEM_PROGRAM}"]"#));
        let text = file(&[entry("a", "3", &request), entry("b", "1", &request)]);
        let requests = load(&text).unwrap();
        // Sum 4 at 2 calls/s: "a" runs 1.5 times/s and "b" 0.5 times/s.
        let periods = periods(&requests, 2.0).unwrap();
        assert_eq!(periods[0], Duration::from_secs_f64(4.0 / 6.0));
        assert_eq!(periods[1], Duration::from_secs(2));
    }

    #[test]
    fn out_of_range_period_is_rejected() {
        let request = gpa(&format!(r#"["{SYSTEM_PROGRAM}"]"#));
        let requests = load(&file(&[entry("a", "1", &request)])).unwrap();
        assert!(periods(&requests, 1e-300).is_err());
        assert!(periods(&requests, 1e300).is_err());
    }

    #[test]
    fn start_offsets_spread_over_one_period() {
        let period = Duration::from_secs(4);
        assert_eq!(start_offset(period, 0, 4), Duration::ZERO);
        assert_eq!(start_offset(period, 3, 4), Duration::from_secs(3));
    }

    #[test]
    fn calls_render_as_histogram_counter_and_gauge() {
        let text = render(|| {
            let metrics = CallMetrics::new("a");
            metrics.record(Duration::from_millis(3), Some(7));
            metrics.record(Duration::from_millis(40), None);
        });
        assert!(
            text.contains("# TYPE gpa_load_call_duration_seconds histogram"),
            "{text}"
        );
        let label = r#"gpa_load_request_name="a""#;
        assert!(
            text.contains(&format!(
                r#"gpa_load_call_duration_seconds_bucket{{{label},le="0.005"}} 1"#
            )),
            "{text}"
        );
        assert!(
            text.contains(&format!(
                r#"gpa_load_call_duration_seconds_bucket{{{label},le="0.05"}} 2"#
            )),
            "{text}"
        );
        assert!(
            text.contains(&format!(
                "gpa_load_call_duration_seconds_count{{{label}}} 2"
            )),
            "{text}"
        );
        assert!(
            text.contains(&format!("gpa_load_call_errors_total{{{label}}} 1")),
            "{text}"
        );
        assert!(
            text.contains(&format!("gpa_load_answer_accounts{{{label}}} 7")),
            "{text}"
        );
    }

    #[test]
    fn in_flight_goes_back_to_zero() {
        let text = render(|| {
            let first = InFlight::start();
            drop(InFlight::start());
            drop(first);
        });
        assert!(text.contains("gpa_load_calls_in_flight 0"), "{text}");
    }

    #[test]
    fn cache_stats_render_per_commitment() {
        let stats = CacheStats {
            accounts: vec![AccountStats {
                commitment: CommitmentConfig::processed(),
                cached: 3,
                data_bytes: 300,
                stream_errors: 4,
                ..Default::default()
            }],
            gpa: vec![GpaStats {
                commitment: CommitmentConfig::confirmed(),
                queries: 2,
                accounts: 5,
                data_bytes: 500,
                queued_commands: 1,
                stream_errors: 7,
                ..Default::default()
            }],
        };
        let text = render(|| record_cache(&stats));
        for line in [
            r#"gpa_load_sdk_gpa_query_count{commitment="confirmed"} 2"#,
            r#"gpa_load_sdk_gpa_account_count{commitment="confirmed"} 5"#,
            r#"gpa_load_sdk_gpa_data_size_bytes{commitment="confirmed"} 500"#,
            r#"gpa_load_sdk_gpa_queue_count{commitment="confirmed"} 1"#,
            r#"gpa_load_sdk_account_cached_count{commitment="processed"} 3"#,
            r#"gpa_load_sdk_account_data_size_bytes{commitment="processed"} 300"#,
            r#"gpa_load_sdk_gpa_stream_errors_total{commitment="confirmed"} 7"#,
            r#"gpa_load_sdk_account_stream_errors_total{commitment="processed"} 4"#,
        ] {
            assert!(text.contains(line), "missing {line} in {text}");
        }
    }

    #[test]
    fn resident_memory_renders() {
        let text = render(|| record_resident(4096));
        assert!(
            text.contains("process_resident_memory_bytes 4096"),
            "{text}"
        );
    }

    #[test]
    fn vm_rss_parses_kib() {
        let status = "Name:\tgpa-load\nVmRSS:\t   1234 kB\nThreads:\t4\n";
        assert_eq!(parse_vm_rss(status), Some(1234 * 1024));
        assert_eq!(parse_vm_rss("Name:\tx\n"), None);
        assert_eq!(parse_vm_rss("VmRSS:\tlots kB\n"), None);
    }

    #[test]
    fn resident_bytes_reads_this_process() {
        if cfg!(target_os = "linux") {
            assert!(resident_bytes().unwrap() > 0);
        }
    }

    #[test]
    fn check_period_parses_seconds_and_zero_turns_checks_off() {
        assert_eq!(
            parse_check_period(" 10 "),
            Ok(Some(Duration::from_secs(10)))
        );
        assert_eq!(
            parse_check_period("0.5"),
            Ok(Some(Duration::from_millis(500)))
        );
        assert_eq!(parse_check_period("0"), Ok(None));
        for bad in ["-1", "abc", "", "NaN", "inf", "1e300"] {
            assert!(parse_check_period(bad).is_err(), "{bad:?}");
        }
    }

    fn ui_account(lamports: u64, data: &[u8], encoding: UiAccountEncoding) -> UiAccount {
        let account = solana_account::Account {
            lamports,
            data: data.to_vec(),
            owner: Pubkey::new_from_array([9; 32]),
            executable: false,
            rent_epoch: u64::MAX,
        };
        encode_ui_account(&Pubkey::default(), &account, encoding, None, None)
    }

    fn print(lamports: u64, data: &[u8]) -> Fingerprint {
        Fingerprint::of(&ui_account(lamports, data, UiAccountEncoding::Base64))
    }

    fn key(byte: u8) -> Pubkey {
        Pubkey::new_from_array([byte; 32])
    }

    fn map(entries: &[(u8, u64, &[u8])]) -> Fingerprints {
        entries
            .iter()
            .map(|&(byte, lamports, data)| (key(byte), print(lamports, data)))
            .collect()
    }

    #[test]
    fn equal_answers_match() {
        let rpc = map(&[(1, 10, b"a"), (2, 20, b"b")]);
        assert_eq!(
            compare(&map(&[(1, 10, b"a"), (2, 20, b"b")]), &rpc, &rpc),
            Check::Match { skipped: 0 }
        );
    }

    #[test]
    fn account_missing_from_the_sdk_is_a_mismatch() {
        let rpc = map(&[(1, 10, b"a"), (2, 20, b"b")]);
        let got = map(&[(1, 10, b"a")]);
        assert_eq!(
            compare(&got, &rpc, &rpc),
            Check::Mismatch(format!("missing account {}", key(2)))
        );
    }

    #[test]
    fn account_in_neither_rpc_read_is_a_mismatch() {
        let rpc = map(&[(1, 10, b"a")]);
        let got = map(&[(1, 10, b"a"), (3, 30, b"c")]);
        assert_eq!(
            compare(&got, &rpc, &rpc),
            Check::Mismatch(format!("extra account {}", key(3)))
        );
    }

    #[test]
    fn accounts_that_changed_between_rpc_reads_are_skipped() {
        // Account 1 changed, account 2 was created and account 3 was closed between the reads.
        let before = map(&[(1, 10, b"a"), (3, 30, b"c")]);
        let after = map(&[(1, 11, b"a"), (2, 20, b"b")]);
        let got = map(&[(1, 99, b"a"), (2, 20, b"b"), (3, 30, b"c")]);
        assert_eq!(compare(&got, &before, &after), Check::Match { skipped: 3 });
    }

    #[test]
    fn stale_data_or_lamports_are_named_in_the_mismatch() {
        let rpc = map(&[(1, 10, b"new")]);
        let stale_data = map(&[(1, 10, b"old")]);
        let stale_lamports = map(&[(1, 9, b"new")]);
        let differs =
            |field: &str| Check::Mismatch(format!("account {} differs in {field}", key(1)));
        assert_eq!(compare(&stale_data, &rpc, &rpc), differs("data"));
        assert_eq!(compare(&stale_lamports, &rpc, &rpc), differs("lamports"));
    }

    #[test]
    fn zstd_and_base64_of_the_same_bytes_match() {
        let data = vec![7; 4096];
        let zstd = ui_account(10, &data, UiAccountEncoding::Base64Zstd);
        assert!(matches!(
            zstd.data,
            UiAccountData::Binary(_, UiAccountEncoding::Base64Zstd)
        ));
        assert_eq!(Fingerprint::of(&zstd), print(10, &data));
        assert_ne!(print(10, &data), print(10, &[7; 4095]));
    }

    #[test]
    fn repeated_pubkey_shortens_the_fingerprints() {
        let account = ui_account(10, b"a", UiAccountEncoding::Base64);
        let answer = vec![(key(1), account.clone()), (key(1), account)];
        assert_eq!(fingerprints(answer).len(), 1);
    }

    #[test]
    fn checks_render_per_request_and_result() {
        let text = render(|| {
            record_check("a", &Check::Match { skipped: 2 });
            record_check("a", &Check::Mismatch("x".to_string()));
            record_check("a", &Check::RpcError);
            record_check("a", &Check::SdkError);
        });
        let label = r#"gpa_load_request_name="a""#;
        for result in ["match", "mismatch", "rpc_error", "sdk_error"] {
            let line = format!(r#"gpa_load_check_total{{{label},result="{result}"}} 1"#);
            assert!(text.contains(&line), "missing {line} in {text}");
        }
        let line = format!("gpa_load_check_skipped_accounts_total{{{label}}} 2");
        assert!(text.contains(&line), "missing {line} in {text}");
    }
}
