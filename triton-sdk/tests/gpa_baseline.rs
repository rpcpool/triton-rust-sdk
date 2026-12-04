//! gPA cache tests against a real account-sync server and a real mainnet RPC endpoint.
//! Set `RPC_URL`; `ACCOUNT_SYNC_URL` defaults to http://127.0.0.1:11000.

mod common;

use std::{sync::Arc, time::Duration};

use common::{DEFAULT_TTL, Env, Sdk, Shape};
use solana_account_decoder_client_types::{UiAccountEncoding, UiDataSliceConfig};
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
// A shape whose owner filter gets a matching update within a few seconds, so it seeds.
const BUSY: &str = "10_";

// Shapes run at once, on one client each, so the test takes about one shape's time.
#[tokio::test]
async fn baseline_shapes_are_served_from_cache_and_match_rpc() {
    let env = Arc::new(Env::load().await);
    let mut checks = tokio::task::JoinSet::new();
    for shape in common::shapes() {
        let env = env.clone();
        checks.spawn(async move {
            let sdk = Sdk::new(&env, DEFAULT_TTL);
            let result = common::check_shape(&env, &sdk, &shape).await;
            let _ = sdk.client.close().await;
            result.map_err(|reason| format!("{}: {reason}", shape.name))
        });
    }
    let mut failures: Vec<String> = checks
        .join_all()
        .await
        .into_iter()
        .filter_map(Result::err)
        .collect();
    failures.sort();
    assert!(
        failures.is_empty(),
        "{} of 20 shapes failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

// Makes the first call and waits until the cache serves the shape.
async fn seed(env: &Env, sdk: &Sdk, shape: &Shape) {
    match common::first_call_then_seed(env, sdk, shape).await {
        Ok(true) => {}
        Ok(false) => panic!("{}: no owner filter update in time", shape.name),
        Err(reason) => panic!("{}: {reason}", shape.name),
    }
}

#[tokio::test]
async fn sliced_first_call_seeds_the_full_query() {
    let env = Env::load().await;
    let full = common::shape(BUSY);
    let mut sliced = common::shape(BUSY);
    sliced.config.account_config.data_slice = Some(UiDataSliceConfig {
        offset: 0,
        length: 8,
    });
    assert_eq!(
        full.config.account_config.encoding,
        Some(UiAccountEncoding::Base64)
    );
    let sdk = Sdk::new(&env, DEFAULT_TTL);
    // The sliced call goes to RPC; the seed load reads full data, so the full query then
    // makes no RPC call.
    seed(&env, &sdk, &sliced).await;
    if let Err(reason) = common::check_hits(&env, &sdk, &full).await {
        panic!("full query after a sliced first call: {reason}");
    }
    sdk.close().await;
}

// This holder query is quiet, so it often stays on RPC; the lane unit tests cover the cached path.
#[tokio::test]
async fn json_parsed_scaled_ui_amount_mint_matches_rpc() {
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
async fn ttl_expiry_goes_to_rpc_then_seeds_again() {
    let env = Env::load().await;
    let shape = common::shape(BUSY);
    let ttl = Duration::from_secs(10);
    let sdk = Sdk::new(&env, ttl);
    // One RPC call for the first call, then the seed load.
    seed(&env, &sdk, &shape).await;
    let seeded = sdk.gpa_calls();
    for _ in 0..3 {
        env.ok(sdk.gpa(&shape, &shape.config).await);
    }
    assert_eq!(
        sdk.gpa_calls(),
        seeded,
        "calls inside one TTL make no RPC call"
    );
    tokio::time::sleep(ttl).await;
    // After the TTL the next call goes to RPC again, and a new seed load follows.
    seed(&env, &sdk, &shape).await;
    sdk.close().await;
}

#[tokio::test]
async fn min_context_slot_above_the_stream_returns_the_rpc_error() {
    let env = Env::load().await;
    let shape = common::shape(BUSY);
    let sdk = Sdk::new(&env, DEFAULT_TTL);
    seed(&env, &sdk, &shape).await;
    let seeded = sdk.gpa_calls();
    let mut config = env.live_config(&shape.config).await.unwrap();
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
        seeded,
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
    // The SDK never caches this query, so each call is one RPC call.
    for _ in 0..3 {
        env.ok(sdk.gpa(&shape, &config).await);
    }
    assert_eq!(sdk.gpa_calls(), 3);
    sdk.close().await;
}
