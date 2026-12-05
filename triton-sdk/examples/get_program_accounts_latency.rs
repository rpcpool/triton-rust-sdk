use std::{
    env,
    error::Error,
    time::{Duration, Instant},
};

use solana_account_decoder_client_types::UiAccountEncoding;
use solana_rpc_client_api::{
    config::{RpcAccountInfoConfig, RpcProgramAccountsConfig},
    filter::{Memcmp, MemcmpEncodedBytes, RpcFilterType},
};
use triton_sdk::{AccountSyncConfig, CommitmentConfig, GpaConfig, Pubkey, RpcClient};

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
    let program: Pubkey = "KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD".parse()?;
    // Kamino lending obligations of one owner: dataSize plus three memcmp filters.
    let query = RpcProgramAccountsConfig {
        filters: Some(vec![
            RpcFilterType::DataSize(3344),
            memcmp(0, "VEdzkJnDweW"),
            memcmp(64, "6xoSvjbsYTeaST4DvH669qvPQe3WjWjyigDWSq5DLYn"),
            memcmp(32, "7u3HeHxYDLhnCoErrtycNokbQYbWGzLs6JSDqGAv5PfF"),
        ]),
        account_config: RpcAccountInfoConfig {
            encoding: Some(UiAccountEncoding::Base64),
            ..Default::default()
        },
        ..Default::default()
    };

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

fn memcmp(offset: usize, base58: &str) -> RpcFilterType {
    RpcFilterType::Memcmp(Memcmp::new(
        offset,
        MemcmpEncodedBytes::Base58(base58.into()),
    ))
}
