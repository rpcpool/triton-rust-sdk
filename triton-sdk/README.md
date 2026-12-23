# Rust SDK for Triton One RPC and Streaming Services

Checkout the docs at [https://docs.triton.one](https://docs.triton.one)

## Cache stats

`RpcClient::cache_stats()` returns totals of what the account-sync caches hold, with one entry per started commitment. The SDK has no metrics exporter, so you copy the values into your own. This example uses the [`prometheus`](https://crates.io/crates/prometheus) crate:

```rust
let cached = IntGaugeVec::new(Opts::new("account_sync_cached_accounts", "Cached accounts"), &["commitment"])?;
let gpa_bytes = IntGaugeVec::new(Opts::new("account_sync_gpa_data_bytes", "gPA data bytes, upper bound"), &["commitment"])?;
registry.register(Box::new(cached.clone()))?;
registry.register(Box::new(gpa_bytes.clone()))?;

let stats = client.cache_stats().await?;
for cache in &stats.accounts {
    cached.with_label_values(&[&format!("{:?}", cache.commitment.commitment)]).set(cache.cached as i64);
}
for cache in &stats.gpa {
    gpa_bytes.with_label_values(&[&format!("{:?}", cache.commitment.commitment)]).set(cache.data_bytes as i64);
}
```

- Use the commitment as the only label. Never use account keys or queries as labels.
- Each cache publishes its totals every `cache_stats_interval_ms` (default 1000), so a value can be up to one interval old.
- The gPA `accounts` and `data_bytes` are an upper bound: an account that two queries return counts once per query.
- `cache_stats()` returns `AccountSyncError::Closed` after `close()`.
