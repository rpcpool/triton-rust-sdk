//! gPA cache tests against a real account-sync server and a real mainnet RPC endpoint.
//! Set `RPC_URL`; `ACCOUNT_SYNC_URL` defaults to http://127.0.0.1:11000.

mod common;

use std::time::Duration;

use common::{DEFAULT_TTL, Env, Sdk, Shape};
use solana_account_decoder_client_types::UiAccountEncoding;
use solana_client::{
    client_error::ClientErrorKind,
    rpc_config::{RpcAccountInfoConfig, RpcProgramAccountsConfig},
    rpc_custom_error::JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
    rpc_filter::{Memcmp, RpcFilterType},
    rpc_request::RpcError,
};
use triton_sdk::{CommitmentConfig, Pubkey};

const JITO_POOL_AUTHORITY: &str = "6iQKfEyhr3bZMotVkW6beNZz5CPAkiwvgV2CTje9pVSS";
// A Token-2022 mint with a ScaledUiAmountConfig multiplier above 1, and its multiplier authority.
const SCALED_MINT: &str = "Xsc9qvGR1efVDFGLrVsmkzv3qi45LTBjeUKSPmx9qEh";
const SCALED_MINT_AUTHORITY: &str = "S7vYFFWH6BjJyEsdrPQpqpYTqLTrPRK6KW3VwsJuRaS";
const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

#[tokio::test]
async fn baseline_shapes_are_served_from_cache_and_match_rpc() {
    let env = Env::load().await;
    let mut failures = Vec::new();
    for shape in common::shapes() {
        let sdk = Sdk::new(&env, DEFAULT_TTL);
        if let Err(reason) = common::check_shape(&env, &sdk, &shape).await {
            failures.push(format!("{}: {reason}", shape.name));
        }
        let _ = sdk.client.close().await;
    }
    assert!(
        failures.is_empty(),
        "{} of 20 shapes failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn sliced_load_serves_the_full_query_without_rpc() {
    let env = Env::load().await;
    let sliced = common::shape("04_");
    let mut full = common::shape("04_");
    full.config.account_config.data_slice = None;
    assert_eq!(
        full.config.account_config.encoding,
        Some(UiAccountEncoding::Base64)
    );
    let sdk = Sdk::new(&env, DEFAULT_TTL);
    env.ok(sdk.gpa(&sliced, &sliced.config).await);
    if let Err(reason) = common::check_shape(&env, &sdk, &full).await {
        panic!("full query after a sliced load: {reason}");
    }
    assert_eq!(sdk.gpa_calls(), 1);
    sdk.close().await;
}

#[tokio::test]
async fn json_parsed_scaled_ui_amount_mint_is_served_from_cache() {
    let env = Env::load().await;
    let key = |text: &str| text.parse::<Pubkey>().unwrap().to_bytes().to_vec();
    let shape = Shape {
        name: "json_parsed_scaled_ui_amount_holder".into(),
        program: TOKEN_2022.parse().unwrap(),
        config: RpcProgramAccountsConfig {
            filters: Some(vec![
                RpcFilterType::Memcmp(Memcmp::new_raw_bytes(0, key(SCALED_MINT))),
                RpcFilterType::Memcmp(Memcmp::new_raw_bytes(32, key(SCALED_MINT_AUTHORITY))),
            ]),
            account_config: RpcAccountInfoConfig {
                encoding: Some(UiAccountEncoding::JsonParsed),
                commitment: Some(CommitmentConfig::confirmed()),
                ..Default::default()
            },
            ..Default::default()
        },
    };
    let sdk = Sdk::new(&env, DEFAULT_TTL);
    if let Err(reason) = common::check_shape(&env, &sdk, &shape).await {
        panic!("{}: {reason}", shape.name);
    }
    sdk.close().await;
}

#[tokio::test]
async fn ttl_expiry_reloads_from_rpc_once() {
    let env = Env::load().await;
    let shape = common::shape("02_");
    let sdk = Sdk::new(&env, Duration::from_secs(3));
    for _ in 0..3 {
        env.ok(sdk.gpa(&shape, &shape.config).await);
    }
    assert_eq!(sdk.gpa_calls(), 1, "calls inside one TTL");
    tokio::time::sleep(Duration::from_secs(4)).await;
    for _ in 0..3 {
        env.ok(sdk.gpa(&shape, &shape.config).await);
    }
    assert_eq!(sdk.gpa_calls(), 2, "one reload after the TTL");
    sdk.close().await;
}

#[tokio::test]
async fn min_context_slot_above_the_stream_returns_the_rpc_error() {
    let env = Env::load().await;
    let shape = common::shape("07_");
    let sdk = Sdk::new(&env, DEFAULT_TTL);
    let mut config = env.live_config(&shape.config).await.unwrap();
    env.ok(sdk.gpa(&shape, &config).await);
    let slot = env.slot(CommitmentConfig::confirmed()).await.unwrap();
    config.account_config.min_context_slot = Some(slot + 1_000_000);
    let Err(error) = sdk.gpa(&shape, &config).await else {
        panic!("want a min context slot error, got accounts");
    };
    let code = match error.kind() {
        ClientErrorKind::RpcError(RpcError::RpcResponseError { code, .. }) => *code,
        _ => panic!("want an RPC response error, got {}", env.redact(error)),
    };
    assert_eq!(code, JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED);
    assert_eq!(
        sdk.gpa_calls(),
        1,
        "the error comes from the cache, not RPC"
    );
    sdk.close().await;
}

#[tokio::test]
async fn filters_the_server_refuses_go_to_rpc_each_call() {
    let env = Env::load().await;
    let mut shape = common::shape("19_");
    let authority: Pubkey = JITO_POOL_AUTHORITY.parse().unwrap();
    let filters = shape.config.filters.get_or_insert_default();
    filters.push(RpcFilterType::Memcmp(Memcmp::new_raw_bytes(
        0,
        vec![2, 0, 0, 0],
    )));
    filters.push(RpcFilterType::Memcmp(Memcmp::new_raw_bytes(
        44,
        authority.to_bytes().to_vec(),
    )));
    assert_eq!(filters.len(), 5, "more than the server's 4 filters");
    let sdk = Sdk::new(&env, DEFAULT_TTL);
    let config = env.live_config(&shape.config).await.unwrap();
    for _ in 0..3 {
        env.ok(sdk.gpa(&shape, &config).await);
    }
    assert_eq!(sdk.gpa_calls(), 3);
    sdk.close().await;
}
