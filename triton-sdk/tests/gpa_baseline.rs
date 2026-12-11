//! gPA cache tests against a real account-sync server and a real mainnet RPC endpoint.
//! Set `RPC_URL`; `ACCOUNT_SYNC_URL` defaults to http://127.0.0.1:11000.

mod common;

use std::{sync::Arc, time::Duration};

use common::{DEFAULT_TTL, Env, Sdk, Shape};
use solana_account_decoder_client_types::UiAccountEncoding;
use solana_client::{
    client_error::ClientErrorKind,
    rpc_config::{RpcAccountInfoConfig, RpcProgramAccountsConfig},
    rpc_custom_error::JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
    rpc_filter::{Memcmp, RpcFilterType},
    rpc_request::RpcError,
};
use triton_sdk::{AccountSyncError, CommitmentConfig, Pubkey};

const JITO_POOL_AUTHORITY: &str = "6iQKfEyhr3bZMotVkW6beNZz5CPAkiwvgV2CTje9pVSS";
// A Token-2022 mint with a ScaledUiAmountConfig multiplier above 1, and its multiplier authority.
const SCALED_MINT: &str = "Xsc9qvGR1efVDFGLrVsmkzv3qi45LTBjeUKSPmx9qEh";
const SCALED_MINT_AUTHORITY: &str = "S7vYFFWH6BjJyEsdrPQpqpYTqLTrPRK6KW3VwsJuRaS";
const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";
const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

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

// The first call makes one RPC call, and the next call is a cache hit.
async fn first_call(env: &Env, sdk: &Sdk, shape: &Shape) {
    if let Err(reason) = common::first_call_cached(env, sdk, shape).await {
        panic!("{}: {reason}", shape.name);
    }
}

#[tokio::test]
async fn sliced_load_serves_the_full_query_without_rpc() {
    let env = Env::load().await;
    let sliced = common::shape("04_");
    let mut full = common::shape("04_");
    full.config.account_config.data_slice = None;
    assert!(sliced.config.account_config.data_slice.is_some());
    assert_eq!(
        full.config.account_config.encoding,
        Some(UiAccountEncoding::Base64)
    );
    let sdk = Sdk::new(&env, DEFAULT_TTL);
    // The sliced first call loads full data, so the full query then makes no RPC call.
    first_call(&env, &sdk, &sliced).await;
    if let Err(reason) = common::check_hits(&env, &sdk, &full).await {
        panic!("full query after a sliced first call: {reason}");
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
async fn query_in_use_stays_cached_and_idle_query_reloads_once() {
    let env = Env::load().await;
    let shape = common::shape("02_");
    let ttl = Duration::from_secs(3);
    let sdk = Sdk::new(&env, ttl);
    first_call(&env, &sdk, &shape).await;
    // Reads every second for three TTLs keep the query cached, and the stream keeps it fresh.
    for _ in 0..9 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        env.ok(sdk.gpa(&shape, &shape.config).await);
    }
    assert_eq!(sdk.gpa_calls(), 1, "a query in use makes no RPC call");
    if let Err(reason) = common::check_hits(&env, &sdk, &shape).await {
        panic!("{}: {reason}", shape.name);
    }
    // Not read for the TTL and a refresh tick, the query is dropped and the next call loads it.
    tokio::time::sleep(ttl + Duration::from_secs(2)).await;
    first_call(&env, &sdk, &shape).await;
    assert_eq!(sdk.gpa_calls(), 2, "one load after the query was idle");
    sdk.close().await;
}

#[tokio::test]
async fn min_context_slot_above_the_stream_returns_the_rpc_error() {
    let env = Env::load().await;
    let shape = common::shape("07_");
    let sdk = Sdk::new(&env, DEFAULT_TTL);
    first_call(&env, &sdk, &shape).await;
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
async fn cache_stats_report_what_is_cached() {
    let env = Env::load().await;
    let shape = common::shape("02_");
    let commitment = CommitmentConfig::confirmed();
    assert_eq!(shape.config.account_config.commitment, Some(commitment));
    let sdk = Sdk::with_stats_interval(&env, DEFAULT_TTL, 200);
    let keys: Vec<Pubkey> = [WSOL_MINT, USDC_MINT]
        .map(|key| key.parse().unwrap())
        .into();
    let read = sdk
        .client
        .get_multiple_accounts_with_commitment(&keys, commitment)
        .await;
    let found: Vec<bool> = env.ok(read).value.iter().map(Option::is_some).collect();
    assert_eq!(found, [true, true], "both accounts exist");
    let config = env.live_config(&shape.config).await.unwrap();
    let answer = env.ok(sdk.gpa(&shape, &config).await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stats = sdk.client.cache_stats().await.unwrap();
    let [accounts] = stats.accounts.as_slice() else {
        panic!("want one account cache, got {:?}", stats.accounts);
    };
    assert_eq!(accounts.commitment, commitment);
    assert!(
        accounts.cached >= 2 && accounts.data_bytes > 0,
        "{accounts:?}"
    );
    let [gpa] = stats.gpa.as_slice() else {
        panic!("want one gPA cache, got {:?}", stats.gpa);
    };
    assert_eq!(gpa.commitment, commitment);
    assert_eq!((gpa.queries, gpa.accounts), (1, answer.len()), "{gpa:?}");
    assert!(gpa.data_bytes > 0, "{gpa:?}");
    sdk.close().await;
    assert!(matches!(
        sdk.client.cache_stats().await,
        Err(AccountSyncError::Closed)
    ));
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
