use std::{
    env,
    error::Error,
    time::{Duration, Instant},
};

use serde_json::Value;
use solana_rpc_client_api::config::RpcProgramAccountsConfig;
use triton_sdk::{AccountSyncConfig, CommitmentConfig, GpaConfig, Pubkey, RpcClient};

// A small request: the Kamino Lend obligations of one owner in the Kamino main market
// (4 accounts, about 19 KB of JSON).
// - params[0]: the Kamino Lend program.
// - dataSize 3344: only Obligation accounts have this size.
// - memcmp at 0: the 8-byte Obligation account discriminator.
// - memcmp at 32: the lending market the obligation belongs to (Kamino main market).
// - memcmp at 64: the obligation owner (one wallet taken from chain data).
// - encoding base64, commitment confirmed: full account data at confirmed commitment.
// const REQUEST: &str = r#"{
//   "jsonrpc": "2.0",
//   "id": 1,
//   "method": "getProgramAccounts",
//   "params": [
//     "KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD",
//     {
//       "encoding": "base64",
//       "commitment": "confirmed",
//       "filters": [
//         { "dataSize": 3344 },
//         { "memcmp": { "offset": 0, "bytes": "VEdzkJnDweW", "encoding": "base58" } },
//         { "memcmp": { "offset": 32, "bytes": "7u3HeHxYDLhnCoErrtycNokbQYbWGzLs6JSDqGAv5PfF", "encoding": "base58" } },
//         { "memcmp": { "offset": 64, "bytes": "6xoSvjbsYTeaST4DvH669qvPQe3WjWjyigDWSq5DLYn", "encoding": "base58" } }
//       ]
//     }
//   ]
// }"#;

// A big request: every Kamino Lend reserve (about 660 accounts, about 7.7 MB of JSON).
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
    let config = AccountSyncConfig {
        endpoint: env::var("ACCOUNT_SYNC_URL")?,
        gpa: Some(GpaConfig::default()),
        ..Default::default()
    };
    let client =
        RpcClient::new_with_commitment(env::var("RPC_URL")?, CommitmentConfig::confirmed())
            .with_account_sync(config)?;
    let request: Value = serde_json::from_str(REQUEST)?;
    let program: Pubkey =
        serde_json::from_value::<String>(request["params"][0].clone())?.parse()?;
    let query: RpcProgramAccountsConfig = serde_json::from_value(request["params"][1].clone())?;

    println!("the first call loads the query from RPC; later calls are served from the SDK cache");
    tokio::select! {
        _ = async {
            loop {
                let started = Instant::now();
                let result = client.get_program_ui_accounts_with_config(&program, query.clone()).await;
                match result {
                    Ok(accounts) => println!("{:?} accounts={}", started.elapsed(), accounts.len()),
                    // The error text can hold the endpoint token, so it is not printed.
                    Err(_) => println!("{:?} error", started.elapsed()),
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        } => {}
        result = tokio::signal::ctrl_c() => result?,
    }
    client.close().await?;
    Ok(())
}
