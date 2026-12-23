//! Totals of what the account-sync caches hold, for export to a metrics system.

use solana_commitment_config::CommitmentConfig;

/// Totals of every started cache, one entry per commitment, ordered by commitment level.
///
/// Each cache publishes its totals every `cache_stats_interval_ms` and once at start, so a value
/// can be up to one interval old. A commitment that has not started has no entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    /// The account caches that serve account reads.
    pub accounts: Vec<AccountStats>,
    /// The getProgramAccounts caches.
    pub gpa: Vec<GpaStats>,
}

/// Totals of the account cache for one commitment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AccountStats {
    /// The commitment this cache serves.
    pub commitment: CommitmentConfig,
    /// Accounts the stream watches because the config or the caller pinned them.
    pub pinned: usize,
    /// Accounts the stream watches because a read asked for them.
    pub dynamic: usize,
    /// Cached accounts that exist. Entries for missing accounts are not counted.
    pub cached: usize,
    /// Sum of the data length of the cached accounts.
    pub data_bytes: u64,
    /// Commands waiting in the cache's queue.
    pub queued_commands: usize,
    /// Stream attempts that ended with an error, a failed connect included, since the start.
    pub stream_errors: u64,
}

/// Totals of the getProgramAccounts cache for one commitment.
///
/// An account that two queries return counts once per query, so `accounts` and `data_bytes`
/// are an upper bound of what the cache holds. Mint and Clock accounts are not counted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GpaStats {
    /// The commitment this cache serves.
    pub commitment: CommitmentConfig,
    /// Cached program queries.
    pub queries: usize,
    /// Sum over the queries of the accounts each one returns.
    pub accounts: usize,
    /// Sum over the queries of the data length of the accounts each one returns.
    pub data_bytes: u64,
    /// Commands waiting in the cache's queue.
    pub queued_commands: usize,
    /// Stream attempts that ended with an error, a failed connect included, since the start.
    pub stream_errors: u64,
    /// Live cached accounts that a stream write marked as gone, once per query, since the start.
    pub stream_tombstones: u64,
}
