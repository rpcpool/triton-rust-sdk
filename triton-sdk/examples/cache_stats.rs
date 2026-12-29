use std::{env, error::Error, time::Duration};

use serde_json::Value;
use solana_rpc_client_api::config::RpcProgramAccountsConfig;
use triton_sdk::{
    AccountSyncConfig, CacheStats, CommitmentConfig, Configured, GpaConfig, Pubkey, RpcClient,
};

// Every Kamino Lend reserve (about 660 accounts, about 7.7 MB of JSON).
// - params[0]: the Kamino Lend program.
// - dataSize 8624: only Reserve accounts have this size.
// - encoding base64, commitment confirmed: full account data at confirmed commitment.
const REQUEST: &str = r#"{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "getProgramAccounts",
  "params": [
    "KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD",
    {
      "encoding": "base64",
      "commitment": "confirmed",
      "filters": [
        { "dataSize": 8624 }
      ]
    }
  ]
}"#;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let keys: [Pubkey; 3] = [
        "So11111111111111111111111111111111111111112".parse()?,
        "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".parse()?,
        "SysvarC1ock11111111111111111111111111111111".parse()?,
    ];
    let client =
        RpcClient::new_with_commitment(required_url("RPC_URL")?, CommitmentConfig::confirmed())
            .with_account_sync(AccountSyncConfig {
                endpoint: required_url("ACCOUNT_SYNC_URL")?,
                gpa: Some(GpaConfig::default()),
                ..Default::default()
            })
            .map_err(|error| format!("cache stats: invalid account-sync configuration: {error}"))?;
    let request: Value = serde_json::from_str(REQUEST)?;
    let program: Pubkey =
        serde_json::from_value::<String>(request["params"][0].clone())?.parse()?;
    let query: RpcProgramAccountsConfig = serde_json::from_value(request["params"][1].clone())?;

    // Error text can hold the endpoint token, so only the failed call is named.
    client
        .get_multiple_accounts(&keys)
        .await
        .map_err(|_| "cache stats: get_multiple_accounts failed")?;
    client
        .get_program_ui_accounts_with_config(&program, query)
        .await
        .map_err(|_| "cache stats: get_program_ui_accounts_with_config failed")?;

    tokio::select! {
        result = print_every(&client, Duration::from_secs(2)) => result?,
        result = tokio::signal::ctrl_c() => result?,
    }
    client
        .close()
        .await
        .map_err(|error| format!("cache stats: close failed: {error}"))?;
    Ok(())
}

/// Prints the cache stats on every `period` until reading them fails.
///
/// # Arguments
/// * `client` - the configured client to read the stats from.
/// * `period` - the time between two prints.
///
/// # Errors
/// When the client is closed.
async fn print_every(
    client: &RpcClient<Configured>,
    period: Duration,
) -> Result<(), Box<dyn Error>> {
    let mut ticks = tokio::time::interval(period);
    loop {
        ticks.tick().await;
        print_stats(&client.cache_stats().await?);
    }
}

/// Prints one line per started cache.
///
/// # Arguments
/// * `stats` - the totals returned by `cache_stats()`.
fn print_stats(stats: &CacheStats) {
    for lane in &stats.accounts {
        println!(
            "accounts {:?} pinned={} dynamic={} cached={} data_bytes={} queued={}",
            lane.commitment.commitment,
            lane.pinned,
            lane.dynamic,
            lane.cached,
            lane.data_bytes,
            lane.queued_commands
        );
    }
    for lane in &stats.gpa {
        println!(
            "gpa      {:?} queries={} accounts={} data_bytes={} queued={}",
            lane.commitment.commitment,
            lane.queries,
            lane.accounts,
            lane.data_bytes,
            lane.queued_commands
        );
    }
}

/// Reads a URL from the environment variable `name`.
///
/// # Errors
/// When the variable is missing or empty. The message holds the name only, never the value.
fn required_url(name: &str) -> Result<String, Box<dyn Error>> {
    let value = env::var(name).map_err(|_| format!("{name} must be set"))?;
    if value.trim().is_empty() {
        return Err(format!("{name} must not be empty").into());
    }
    Ok(value)
}
