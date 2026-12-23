//! getProgramAccounts cache for one commitment, fed by its own account-sync stream.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use serde_json::json;
use solana_account::Account;
use solana_account_decoder_client_types::UiAccountEncoding;
use solana_client::nonblocking::rpc_client::RpcClient as SolanaRpcClient;
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::{
    client_error::{Error as ClientError, ErrorKind as ClientErrorKind, Result as ClientResult},
    config::{RpcAccountInfoConfig, RpcProgramAccountsConfig},
    custom_error::JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
    request::{RpcError, RpcRequest},
    response::{OptionalContext, RpcKeyedAccount},
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;

use super::{
    cache::{Cache, CachedAccount},
    gpa::{self, GpaEntry, GpaKey, GpaState},
    transport::{self, Desired, Event, StreamAccount},
};
use crate::{config::AccountSyncConfig, stats::GpaStats};

pub(crate) type ProgramAccounts = Vec<(Pubkey, Arc<Account>)>;

// About 60 s of slots behind the lane's newest slot; longer than an RPC call or a replay runs.
const TOMBSTONE_KEEP_SLOTS: u64 = 150;
/// Mint and Clock accounts by key. `None` marks an account that does not exist.
pub(crate) type Extras = HashMap<Pubkey, Option<Account>>;

pub(crate) enum GpaCommand {
    Read {
        key: GpaKey,
        reply: oneshot::Sender<GpaReply>,
    },
    /// Merges `seeds` read from RPC at `slot`, then replies with the known values of `keys`.
    Extras {
        keys: Vec<Pubkey>,
        seeds: Extras,
        slot: u64,
        reply: oneshot::Sender<Extras>,
    },
    /// The first load of a query, which the caller made for a `GpaReply::Load`.
    Loaded {
        session: u64,
        key: GpaKey,
        accounts: ProgramAccounts,
        slot: u64,
    },
    /// The result of the re-load started at `min_slot`: the accounts and their slot.
    Seeded {
        session: u64,
        key: GpaKey,
        min_slot: u64,
        loaded: Result<(ProgramAccounts, u64), SeedFailure>,
    },
    Session(u64),
    Stream {
        session: u64,
        account: StreamAccount,
    },
    /// An update from the replay stream that a first load in `session` started.
    Replayed {
        session: u64,
        account: StreamAccount,
    },
    Refused,
}

impl From<Event> for GpaCommand {
    fn from(event: Event) -> Self {
        match event {
            Event::Session(session) => GpaCommand::Session(session),
            Event::Stream { session, account } => GpaCommand::Stream { session, account },
            Event::Refused => GpaCommand::Refused,
        }
    }
}

/// Why a seed load failed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SeedFailure {
    /// RPC had not reached the min context slot yet.
    Behind,
    Other,
}

/// How a getProgramAccounts call is served.
pub(crate) enum GpaReply {
    Hit {
        accounts: ProgramAccounts,
        slot: u64,
    },
    /// Load from RPC with [`load`], answer from it, then send `GpaCommand::Loaded` with this session.
    Load { session: u64 },
    /// Send the call to RPC and cache nothing.
    Rpc,
}

struct GpaLane {
    config: AccountSyncConfig,
    entries: HashMap<GpaKey, GpaEntry>,
    // Mints and the Clock that jsonParsed answers read, kept from this lane's stream.
    extras: Cache<Account>,
    extra_keys: HashSet<Pubkey>,
    disabled_until: Option<Instant>,
    max_slot: u64,
    session: u64,
    // True once a stream session has started. Before that, reads wait for the first one.
    connected: bool,
    waiters: Vec<oneshot::Sender<GpaReply>>,
    desired: watch::Sender<Desired>,
    // Re-loads read RPC at this commitment and report back on `commands`.
    rpc: Arc<SolanaRpcClient>,
    commitment: CommitmentConfig,
    commands: mpsc::Sender<GpaCommand>,
    // Stops re-loads still running when the lane closes.
    cancel: CancellationToken,
    stats: watch::Sender<GpaStats>,
    // Built at the first replay; every replay of the lane shares its one connection.
    replays: Option<transport::ReplayClient>,
    // The transport adds one per stream attempt that ended with an error.
    stream_errors: Arc<AtomicU64>,
    // Live cached accounts that a stream write turned into a tombstone, once per query.
    stream_tombstones: u64,
}

/// Starts the gPA lane for one commitment and its stream transport.
///
/// # Arguments
/// * `config` - the account-sync settings.
/// * `commitment` - the commitment the lane serves.
/// * `rpc` - the RPC client for re-loads.
/// * `cancel` - stops the lane, its re-loads and its transport.
///
/// # Returns
/// The lane's command sender, the receiver of its [`GpaStats`], and the lane task.
pub(super) fn spawn(
    config: AccountSyncConfig,
    commitment: CommitmentConfig,
    rpc: Arc<SolanaRpcClient>,
    cancel: CancellationToken,
) -> (
    mpsc::Sender<GpaCommand>,
    watch::Receiver<GpaStats>,
    JoinHandle<()>,
) {
    let (commands, receiver) = mpsc::channel(256);
    let (stats, stats_rx) = watch::channel(GpaStats {
        commitment,
        ..Default::default()
    });
    let (desired, desired_rx) = watch::channel(Desired::default());
    let lane = GpaLane::new(
        config,
        commitment,
        rpc,
        desired,
        commands.clone(),
        cancel.child_token(),
        stats,
    );
    let transport_task = tokio::spawn(transport::run(
        lane.config.clone(),
        commitment,
        desired_rx,
        commands.clone(),
        lane.stream_errors.clone(),
        cancel.child_token(),
    ));
    let task = tokio::spawn(transport::supervise(
        lane.run(receiver, cancel),
        transport_task,
    ));
    (commands, stats_rx, task)
}

impl GpaLane {
    // The gPA stream never watches pinned accounts, so the lane drops the pinned set.
    fn new(
        mut config: AccountSyncConfig,
        commitment: CommitmentConfig,
        rpc: Arc<SolanaRpcClient>,
        desired: watch::Sender<Desired>,
        commands: mpsc::Sender<GpaCommand>,
        cancel: CancellationToken,
        stats: watch::Sender<GpaStats>,
    ) -> Self {
        config.pinned_accounts = HashSet::new();
        Self {
            config,
            entries: HashMap::new(),
            extras: Cache::default(),
            extra_keys: HashSet::new(),
            disabled_until: None,
            max_slot: 0,
            session: 0,
            connected: false,
            waiters: Vec::new(),
            desired,
            rpc,
            commitment,
            commands,
            cancel,
            stats,
            replays: None,
            stream_errors: Arc::default(),
            stream_tombstones: 0,
        }
    }

    // The stats interval ticks at once, so the lane publishes its stats at start too.
    async fn run(mut self, mut receiver: mpsc::Receiver<GpaCommand>, cancel: CancellationToken) {
        let mut refresh = interval(self.config.subscription_refresh);
        let mut stats = interval(Duration::from_millis(self.config.cache_stats_interval_ms));
        stats.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = refresh.tick() => self.expire(),
                _ = stats.tick() => self.publish_stats(),
                command = receiver.recv() => match command {
                    Some(command) => self.handle(command),
                    None => break,
                },
            }
        }
    }

    fn handle(&mut self, command: GpaCommand) {
        match command {
            GpaCommand::Read { key, reply } => self.read(key, reply),
            GpaCommand::Extras {
                keys,
                seeds,
                slot,
                reply,
            } => self.extras(keys, seeds, slot, reply),
            GpaCommand::Loaded {
                session,
                key,
                accounts,
                slot,
            } => self.loaded(session, key, accounts, slot),
            GpaCommand::Seeded {
                session,
                key,
                min_slot,
                loaded,
            } => self.seeded(session, key, min_slot, loaded),
            GpaCommand::Session(session) => self.set_session(session),
            GpaCommand::Stream { session, account } if session != 0 && session == self.session => {
                self.stream(account);
            }
            GpaCommand::Replayed { session, account }
                if session != 0 && session == self.session =>
            {
                self.apply(account);
            }
            GpaCommand::Stream { .. } | GpaCommand::Replayed { .. } => {}
            GpaCommand::Refused => self.refused(),
        }
    }

    fn ttl(&self) -> Duration {
        self.config.gpa.clone().unwrap_or_default().ttl
    }

    // A miss subscribes the query's owner filter. Until the stream is up, calls go to RPC.
    // Every read marks the entry as read now.
    fn read(&mut self, key: GpaKey, reply: oneshot::Sender<GpaReply>) {
        let now = Instant::now();
        if self.disabled_until.is_some_and(|until| until > now) {
            let _ = reply.send(GpaReply::Rpc);
            return;
        }
        if let Some(entry) = self.entries.get_mut(&key) {
            entry.last_read = now;
            if entry.loaded {
                let accounts = entry.snapshot();
                let _ = reply.send(GpaReply::Hit {
                    accounts,
                    slot: self.max_slot,
                });
                return;
            }
        } else {
            self.entries.insert(key, GpaEntry::new());
            self.refresh_desired();
        }
        // The first connection is waited for; a lost session sends the call to RPC at once.
        let answer = match (self.session, self.connected) {
            (0, false) => return self.waiters.push(reply),
            (0, true) => GpaReply::Rpc,
            (session, _) => GpaReply::Load { session },
        };
        let _ = reply.send(answer);
    }

    // The newest slot wins, as for stream updates. Seeds no entry needs are dropped after the reply.
    fn extras(
        &mut self,
        keys: Vec<Pubkey>,
        seeds: Extras,
        slot: u64,
        reply: oneshot::Sender<Extras>,
    ) {
        let seeded = !seeds.is_empty();
        for (key, account) in seeds {
            let cached = CachedAccount {
                account,
                slot,
                version: 0,
                stream: false,
            };
            self.extras.write(key, cached);
        }
        let known = keys
            .into_iter()
            .filter_map(|key| Some((key, self.extras.get(&key)?.account.clone())))
            .collect();
        let _ = reply.send(known);
        if seeded {
            self.refresh_desired();
        }
    }

    // A first load from an older session is dropped: a reconnect cleared its entry.
    // A replay from the load's slot brings the changes the owner filter was too late for.
    fn loaded(&mut self, session: u64, key: GpaKey, accounts: ProgramAccounts, slot: u64) {
        let Some(entry) = self.entries.get_mut(&key) else {
            return;
        };
        if session != self.session {
            return;
        }
        merge_load(entry, accounts, slot);
        let keys = entry.live_keys().copied().collect();
        self.max_slot = self.max_slot.max(slot);
        self.refresh_desired();
        self.spawn_replay(key, keys, slot);
    }

    // A bad endpoint starts no replay.
    fn spawn_replay(&mut self, key: GpaKey, keys: HashSet<Pubkey>, from_slot: u64) {
        if self.replays.is_none() {
            self.replays = transport::ReplayClient::new(&self.config).ok();
        }
        let Some(client) = self.replays.clone() else {
            return;
        };
        let wanted = Desired {
            keys,
            owners: BTreeSet::from([key]),
        };
        let session = self.session;
        tokio::spawn(transport::replay(
            client,
            self.commitment,
            wanted,
            from_slot,
            move |account| GpaCommand::Replayed { session, account },
            self.commands.clone(),
            self.cancel.clone(),
        ));
    }

    // When RPC was behind, the next stream update retries; other failures wait for an owner filter
    // update. Results of older loads are dropped.
    fn seeded(
        &mut self,
        session: u64,
        key: GpaKey,
        min_slot: u64,
        loaded: Result<(ProgramAccounts, u64), SeedFailure>,
    ) {
        let Some(entry) = self.entries.get_mut(&key) else {
            return;
        };
        if session != self.session || entry.state != (GpaState::Seeding { min_slot }) {
            return;
        }
        let (accounts, slot) = match loaded {
            Ok(loaded) => loaded,
            Err(SeedFailure::Behind) => {
                entry.state = GpaState::Retry { min_slot };
                self.refresh_desired();
                return;
            }
            Err(SeedFailure::Other) => {
                entry.state = GpaState::Waiting;
                return;
            }
        };
        merge_load(entry, accounts, slot);
        entry.state = GpaState::Verified;
        self.max_slot = self.max_slot.max(slot);
        self.refresh_desired();
    }

    fn refused(&mut self) {
        self.set_session(0);
        self.disabled_until = Some(Instant::now() + self.ttl());
        self.entries.clear();
        for waiter in self.waiters.drain(..) {
            let _ = waiter.send(GpaReply::Rpc);
        }
        self.refresh_desired();
    }

    // Drops entries not read for the TTL, with the filters and watches only they needed.
    fn expire(&mut self) {
        let now = Instant::now();
        let ttl = self.ttl();
        self.entries.retain(|_, entry| entry.last_read + ttl > now);
        // Keep tombstones long enough to reject older loads and replays (RPC times out sooner).
        let cutoff = self.max_slot.saturating_sub(TOMBSTONE_KEEP_SLOTS);
        for entry in self.entries.values_mut() {
            entry.accounts.drop_tombstones_before(cutoff);
        }
        self.waiters.retain(|waiter| !waiter.is_closed());
        self.refresh_desired();
    }

    /// Counts what the lane's queries cache now. Mints and the Clock are not counted.
    ///
    /// # Returns
    /// The [`GpaStats`] of the lane. An account two queries hold counts twice.
    fn stats(&self) -> GpaStats {
        let caches = self.entries.values().map(|entry| &entry.accounts);
        GpaStats {
            commitment: self.commitment,
            queries: self.entries.len(),
            accounts: caches.clone().map(Cache::live_len).sum(),
            data_bytes: caches.map(Cache::data_bytes).sum(),
            queued_commands: 0,
            stream_errors: self.stream_errors.load(Ordering::Relaxed),
            stream_tombstones: self.stream_tombstones,
        }
    }

    fn publish_stats(&self) {
        self.stats.send_replace(self.stats());
    }

    fn stream(&mut self, update: StreamAccount) {
        self.retry_seeds(complete_slot(&update));
        self.start_seeds(&update);
        self.apply(update);
    }

    // Upserts matching accounts and marks a tracked account that no longer matches.
    fn apply(&mut self, update: StreamAccount) {
        self.max_slot = self.max_slot.max(complete_slot(&update));
        self.stream_extra(&update);
        let shared = Arc::new(update.account);
        for (key, entry) in &mut self.entries {
            let account = key.matches(&shared).then(|| shared.clone());
            let was_live = entry
                .accounts
                .get(&update.key)
                .map(|old| old.account.is_some());
            if account.is_none() && was_live.is_none() {
                continue;
            }
            let gone = account.is_none() && was_live == Some(true);
            let cached = CachedAccount {
                account,
                slot: update.slot,
                version: update.version,
                stream: true,
            };
            if entry.accounts.write(update.key, cached) && gone {
                self.stream_tombstones += 1;
            }
        }
    }

    /// Starts the re-load of the waiting query that `update` matches, if it is the only match.
    ///
    /// An update for a key this lane does not watch by pubkey, that only one query matches,
    /// came through that query's owner filter. So the filter is live from the update's slot on,
    /// and a load at that slot or later misses no change: older ones are in the load, newer ones
    /// come through the filter. When two queries match, either filter may have sent it.
    ///
    /// # Arguments
    /// * `update` - an account update from the gPA stream.
    fn start_seeds(&mut self, update: &StreamAccount) {
        if self.desired.borrow().keys.contains(&update.key) {
            return;
        }
        let min_slot = update.slot;
        let key = {
            let mut matching = self
                .entries
                .iter_mut()
                .filter(|(key, _)| key.matches(&update.account));
            let (Some((key, entry)), None) = (matching.next(), matching.next()) else {
                return;
            };
            if entry.state != GpaState::Waiting {
                return;
            }
            entry.state = GpaState::Seeding { min_slot };
            key.clone()
        };
        self.spawn_seed(key, min_slot);
    }

    // Restarts the loads RPC was behind for, once the stream has completed their slot.
    fn retry_seeds(&mut self, complete: u64) {
        let mut retries = Vec::new();
        for (key, entry) in &mut self.entries {
            if let GpaState::Retry { min_slot } = entry.state
                && complete >= min_slot
            {
                entry.state = GpaState::Seeding { min_slot };
                retries.push((key.clone(), min_slot));
            }
        }
        for (key, min_slot) in retries {
            self.spawn_seed(key, min_slot);
        }
    }

    fn spawn_seed(&self, key: GpaKey, min_slot: u64) {
        let rpc = self.rpc.clone();
        let commands = self.commands.clone();
        let (session, commitment) = (self.session, self.commitment);
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let loaded = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                loaded = load(&rpc, &key, commitment, Some(min_slot)) => loaded,
            };
            let loaded = loaded.map_err(|error| seed_failure(&error));
            let seeded = GpaCommand::Seeded {
                session,
                key,
                min_slot,
                loaded,
            };
            let _ = commands.send(seeded).await;
        });
    }

    fn stream_extra(&mut self, update: &StreamAccount) {
        if !self.extra_keys.contains(&update.key) {
            return;
        }
        let cached = CachedAccount {
            account: (update.account.lamports > 0).then(|| update.account.clone()),
            slot: update.slot,
            version: update.version,
            stream: true,
        };
        self.extras.write(update.key, cached);
    }

    // The Clock while any query is cached, so max_slot follows the chain even on quiet queries.
    // Mints of cached token accounts, for jsonParsed answers.
    fn wanted_extras(&self) -> HashSet<Pubkey> {
        let mut keys = HashSet::new();
        if !self.entries.is_empty() {
            keys.insert(gpa::CLOCK);
        }
        for (key, entry) in &self.entries {
            if gpa::is_token_program(&key.program) {
                keys.extend(entry.mints());
            }
        }
        keys
    }

    // Cached accounts are watched by key too, so closes and owner changes reach `stream`.
    fn refresh_desired(&mut self) {
        self.extra_keys = self.wanted_extras();
        let extra_keys = &self.extra_keys;
        self.extras.retain(|key| extra_keys.contains(key));
        let keys = self
            .entries
            .values()
            .flat_map(GpaEntry::live_keys)
            .chain(&self.extra_keys)
            .copied()
            .collect();
        let owners = self.entries.keys().cloned().collect();
        let desired = Desired { keys, owners };
        if *self.desired.borrow() != desired {
            self.desired.send_replace(desired);
        }
    }

    fn set_session(&mut self, session: u64) {
        // A connect failed before any session: waiting reads and later ones go to RPC.
        if session == 0 && self.session == 0 && !self.connected {
            self.connected = true;
            for waiter in self.waiters.drain(..) {
                let _ = waiter.send(GpaReply::Rpc);
            }
            return;
        }
        if session == self.session {
            return;
        }
        self.session = session;
        if session == 0 {
            // With no cached query the transport closes the stream on purpose; then reads wait again.
            self.connected = !self.entries.is_empty();
            self.entries.clear();
            self.refresh_desired();
            return;
        }
        self.connected = true;
        for waiter in self.waiters.drain(..) {
            let _ = waiter.send(GpaReply::Load { session });
        }
    }
}

/// Returns the newest slot whose account writes have all arrived once `update` has.
///
/// The validator writes the Clock when it creates bank N, before N's transactions run, and it
/// creates bank N only after bank N-1 is frozen. So Clock N proves only that N-1 is complete.
///
/// # Arguments
/// * `update` - an account update from the gPA stream.
///
/// # Returns
/// `update.slot - 1` for a Clock update, otherwise `update.slot`.
fn complete_slot(update: &StreamAccount) -> u64 {
    if update.key == gpa::CLOCK {
        update.slot.saturating_sub(1)
    } else {
        update.slot
    }
}

/// Writes an RPC load read at `slot` into an entry. The newest slot wins, the stream on a tie.
///
/// An account the entry holds at `slot` or older that the load lacks no longer matches, so it
/// gets a tombstone at `slot`. The first load makes the entry serve hits.
///
/// # Arguments
/// * `entry` - the query's entry.
/// * `accounts` - the accounts of the load.
/// * `slot` - the context slot of the load.
fn merge_load(entry: &mut GpaEntry, accounts: ProgramAccounts, slot: u64) {
    entry.loaded = true;
    let loaded: HashSet<Pubkey> = accounts.iter().map(|(pubkey, _)| *pubkey).collect();
    let gone: Vec<Pubkey> = entry
        .accounts
        .iter()
        .filter(|(pubkey, cached)| cached.slot <= slot && !loaded.contains(*pubkey))
        .map(|(pubkey, _)| *pubkey)
        .collect();
    let seeded = accounts
        .into_iter()
        .map(|(pubkey, account)| (pubkey, Some(account)));
    let tombstones = gone.into_iter().map(|pubkey| (pubkey, None));
    for (pubkey, account) in seeded.chain(tombstones) {
        let cached = CachedAccount {
            account,
            slot,
            version: 0,
            stream: false,
        };
        entry.accounts.write(pubkey, cached);
    }
}

/// Loads the full accounts of a query from RPC, with the context slot.
///
/// # Arguments
/// * `rpc` - the RPC client.
/// * `key` - the query.
/// * `commitment` - the lane's commitment.
/// * `min_slot` - the oldest context slot the answer may have, if any.
///
/// # Returns
/// The accounts and the context slot.
///
/// # Errors
/// The RPC error, or a parse error when the answer has no context or bad accounts.
pub(crate) async fn load(
    rpc: &SolanaRpcClient,
    key: &GpaKey,
    commitment: CommitmentConfig,
    min_slot: Option<u64>,
) -> ClientResult<(ProgramAccounts, u64)> {
    let config = load_config(key, commitment, min_slot);
    let params = json!([key.program.to_string(), config]);
    let response = rpc
        .send::<OptionalContext<Vec<RpcKeyedAccount>>>(RpcRequest::GetProgramAccounts, params)
        .await?;
    let parse_error = || ClientError::from(RpcError::ParseError("program accounts".into()));
    let OptionalContext::Context(response) = response else {
        return Err(parse_error());
    };
    let accounts = decode_keyed(response.value).ok_or_else(parse_error)?;
    Ok((accounts, response.context.slot))
}

fn seed_failure(error: &ClientError) -> SeedFailure {
    match error.kind() {
        ClientErrorKind::RpcError(RpcError::RpcResponseError {
            code: JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
            ..
        }) => SeedFailure::Behind,
        _ => SeedFailure::Other,
    }
}

/// Builds the RPC config of a load: full base64 data, with the context slot.
fn load_config(
    key: &GpaKey,
    commitment: CommitmentConfig,
    min_slot: Option<u64>,
) -> RpcProgramAccountsConfig {
    RpcProgramAccountsConfig {
        filters: Some(key.filters.iter().map(gpa::rpc_filter).collect()),
        account_config: RpcAccountInfoConfig {
            encoding: Some(UiAccountEncoding::Base64),
            commitment: Some(commitment),
            min_context_slot: min_slot,
            data_slice: None,
        },
        with_context: Some(true),
        sort_results: None,
    }
}

fn decode_keyed(keyed: Vec<RpcKeyedAccount>) -> Option<ProgramAccounts> {
    keyed
        .into_iter()
        .map(|keyed| {
            let account = Arc::new(keyed.account.to_account()?);
            Some((keyed.pubkey.parse().ok()?, account))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use solana_account_decoder::encode_ui_account;
    use solana_client::nonblocking::rpc_client::Mocks;
    use spl_token_2022_interface::extension::ExtensionType;

    use super::*;
    use crate::account_sync::{gpa::tests as gpa_tests, transport::tests as transport_tests};

    // Every seed load fails, and its result is dropped.
    fn lane() -> GpaLane {
        lane_with(SolanaRpcClient::new_mock("fails".into())).0
    }

    // Returns the lane and the receiver of its seed results. Replays find no server.
    fn lane_with(rpc: SolanaRpcClient) -> (GpaLane, mpsc::Receiver<GpaCommand>) {
        let config = AccountSyncConfig {
            endpoint: "http://127.0.0.1:1".into(),
            pinned_accounts: HashSet::from([Pubkey::new_unique()]),
            ..Default::default()
        };
        let (desired, _watcher) = watch::channel(Desired::default());
        let (commands, receiver) = mpsc::channel(8);
        let commitment = CommitmentConfig::confirmed();
        let cancel = CancellationToken::new();
        let (stats, _) = watch::channel(GpaStats::default());
        let rpc = Arc::new(rpc);
        let lane = GpaLane::new(config, commitment, rpc, desired, commands, cancel, stats);
        (lane, receiver)
    }

    // Hands the lane a new stats channel and returns its receiver.
    fn watch_stats(lane: &mut GpaLane) -> watch::Receiver<GpaStats> {
        let (stats, published) = watch::channel(GpaStats::default());
        lane.stats = stats;
        published
    }

    fn gpa_stats(queries: usize, accounts: usize, data_bytes: u64) -> GpaStats {
        GpaStats {
            commitment: CommitmentConfig::confirmed(),
            queries,
            accounts,
            data_bytes,
            queued_commands: 0,
            stream_errors: 0,
            stream_tombstones: 0,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stats_count_live_accounts_of_each_query() {
        let mut lane = lane();
        let published = watch_stats(&mut lane);
        let program = Pubkey::new_unique();
        let data_size = solana_rpc_client_api::filter::RpcFilterType::DataSize(2);
        let (first, second) = (
            gpa_key(program),
            GpaKey::new(program, &[data_size]).unwrap(),
        );
        let (shared, closed) = (Pubkey::new_unique(), Pubkey::new_unique());
        lane.set_session(1);
        for key in [&first, &second] {
            read(&mut lane, key);
            let accounts = [shared, closed]
                .map(|pubkey| (pubkey, Arc::new(program_account(program, 7))))
                .to_vec();
            load(&mut lane, key, accounts, 10);
        }
        let gone = Account {
            lamports: 0,
            ..program_account(program, 7)
        };
        lane.stream(update(closed, gone, 11));
        lane.stream(update(gpa::CLOCK, clock_account(0), 12));
        assert_eq!(lane.extras.live_len(), 1, "the Clock is cached as an extra");
        lane.publish_stats();
        // Both queries hold `shared`, so it counts twice. Tombstones and the Clock do not count.
        // The close of `closed` counts once per query that held it.
        let tombstones = |stats| GpaStats {
            stream_tombstones: 2,
            ..stats
        };
        assert_eq!(*published.borrow(), tombstones(gpa_stats(2, 2, 4)));

        tokio::time::advance(lane.ttl() / 2).await;
        read(&mut lane, &second);
        tokio::time::advance(lane.ttl() / 2).await;
        lane.expire();
        lane.publish_stats();
        assert_eq!(
            *published.borrow(),
            tombstones(gpa_stats(1, 1, 2)),
            "the expired query drops out"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn run_publishes_stats_at_start_and_on_each_interval() {
        let (mut lane, receiver) = lane_with(SolanaRpcClient::new_mock("fails".into()));
        lane.config.cache_stats_interval_ms = 250;
        let mut published = watch_stats(&mut lane);
        let commands = lane.commands.clone();
        let cancel = CancellationToken::new();
        let begin = Instant::now();
        let task = tokio::spawn(lane.run(receiver, cancel.clone()));
        published.changed().await.unwrap();
        assert_eq!(*published.borrow_and_update(), gpa_stats(0, 0, 0));
        assert_eq!(
            begin.elapsed(),
            Duration::ZERO,
            "the first publish is at start"
        );
        let (reply, _response) = oneshot::channel();
        let key = gpa_key(Pubkey::new_unique());
        commands
            .send(GpaCommand::Read { key, reply })
            .await
            .unwrap();
        let start = Instant::now();
        published.changed().await.unwrap();
        assert_eq!(*published.borrow(), gpa_stats(1, 0, 0));
        assert_eq!(start.elapsed(), Duration::from_millis(250));
        cancel.cancel();
        task.await.unwrap();
    }

    #[test]
    fn lane_config_holds_no_pinned_accounts() {
        assert!(lane().config.pinned_accounts.is_empty());
    }

    #[tokio::test]
    async fn spawn_publishes_stats_for_its_commitment() {
        let cancel = CancellationToken::new();
        let commitment = CommitmentConfig::processed();
        let (_commands, stats, task) = spawn(
            lane().config,
            commitment,
            Arc::new(SolanaRpcClient::new_mock("fails".into())),
            cancel.clone(),
        );
        let expected = GpaStats {
            commitment,
            ..Default::default()
        };
        assert_eq!(*stats.borrow(), expected);
        cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn closed_lane_stops_its_reloads() {
        let (lane, mut results) = lane_with(SolanaRpcClient::new_mock("fails".into()));
        lane.cancel.cancel();
        lane.spawn_seed(gpa_key(Pubkey::new_unique()), 5);
        drop(lane);
        assert!(results.recv().await.is_none(), "no result after close");
    }

    fn gpa_key(program: Pubkey) -> GpaKey {
        let filter = solana_rpc_client_api::filter::RpcFilterType::Memcmp(
            solana_rpc_client_api::filter::Memcmp::new_raw_bytes(0, vec![7]),
        );
        GpaKey::new(program, &[filter]).unwrap()
    }

    fn program_account(program: Pubkey, first: u8) -> Account {
        Account {
            lamports: 1,
            data: vec![first, 0],
            owner: program,
            ..Default::default()
        }
    }

    fn read(lane: &mut GpaLane, key: &GpaKey) -> GpaReply {
        let (reply, mut response) = oneshot::channel();
        lane.handle(GpaCommand::Read {
            key: key.clone(),
            reply,
        });
        response.try_recv().expect("reply is sent at once")
    }

    fn state(lane: &GpaLane, key: &GpaKey) -> GpaState {
        lane.entries[key].state
    }

    // Hands the lane the first load, read at `slot`, for an entry that `read` created.
    fn load(lane: &mut GpaLane, key: &GpaKey, accounts: ProgramAccounts, slot: u64) {
        lane.handle(GpaCommand::Loaded {
            session: lane.session,
            key: key.clone(),
            accounts,
            slot,
        });
    }

    // Hands the lane a successful re-load read at `slot`, as if an update at `slot` started it.
    fn verify(lane: &mut GpaLane, key: &GpaKey, accounts: ProgramAccounts, slot: u64) {
        lane.entries.get_mut(key).unwrap().state = GpaState::Seeding { min_slot: slot };
        lane.handle(GpaCommand::Seeded {
            session: lane.session,
            key: key.clone(),
            min_slot: slot,
            loaded: Ok((accounts, slot)),
        });
    }

    fn keys(accounts: &ProgramAccounts) -> HashSet<Pubkey> {
        accounts.iter().map(|(pubkey, _)| *pubkey).collect()
    }

    fn update(key: Pubkey, account: Account, slot: u64) -> StreamAccount {
        StreamAccount {
            key,
            account,
            slot,
            version: slot,
        }
    }

    #[test]
    fn clock_update_moves_the_slot_to_the_previous_one() {
        let mut lane = lane();
        let clock = Account {
            lamports: 1,
            ..Default::default()
        };
        lane.stream(update(gpa::CLOCK, clock, 100));
        assert_eq!(
            lane.max_slot, 99,
            "Clock 100 proves only slot 99 is complete"
        );
        let other = Pubkey::new_unique();
        lane.stream(update(other, program_account(other, 7), 100));
        assert_eq!(
            lane.max_slot, 100,
            "an account write of slot 100 counts as 100"
        );
    }

    #[tokio::test]
    async fn first_load_is_cached_at_once() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        assert!(matches!(
            read(&mut lane, &key),
            GpaReply::Load { session: 1 }
        ));
        assert!(lane.desired.borrow().owners.contains(&key));
        let cached = Pubkey::new_unique();
        load(
            &mut lane,
            &key,
            vec![(cached, Arc::new(program_account(program, 7)))],
            10,
        );
        let GpaReply::Hit { accounts, slot } = read(&mut lane, &key) else {
            panic!("want a cache hit right after the first load");
        };
        assert_eq!((keys(&accounts), slot), (HashSet::from([cached]), 10));
        assert_eq!(state(&lane, &key), GpaState::Waiting);
        assert!(
            lane.desired.borrow().keys.contains(&cached),
            "watched at once"
        );
        // A watched account's update may come through its key watch, so it starts no reload.
        lane.stream(update(cached, program_account(program, 7), 11));
        assert_eq!(state(&lane, &key), GpaState::Waiting);
        // A new account can only come through the owner filter.
        let added = Pubkey::new_unique();
        lane.stream(update(added, program_account(program, 7), 12));
        assert_eq!(state(&lane, &key), GpaState::Seeding { min_slot: 12 });
    }

    #[tokio::test]
    async fn first_read_waits_for_the_first_session_and_a_lost_session_goes_to_rpc() {
        let mut lane = lane();
        let key = gpa_key(Pubkey::new_unique());
        let (reply, mut waiting) = oneshot::channel();
        lane.handle(GpaCommand::Read {
            key: key.clone(),
            reply,
        });
        assert!(waiting.try_recv().is_err(), "waits for the first session");
        assert!(lane.desired.borrow().owners.contains(&key));
        lane.handle(Event::Session(1).into());
        assert!(matches!(
            waiting.try_recv(),
            Ok(GpaReply::Load { session: 1 })
        ));
        lane.handle(Event::Session(0).into());
        assert!(
            matches!(read(&mut lane, &key), GpaReply::Rpc),
            "a lost session goes to RPC at once"
        );
        assert!(lane.desired.borrow().owners.contains(&key));
    }

    // The size check panics the transport task; the lane task must stop with it.
    #[tokio::test]
    async fn oversized_subscription_panics_the_lane_task() {
        let config = AccountSyncConfig {
            endpoint: "http://127.0.0.1:1".into(),
            max_subscribe_request_bytes: 1024,
            ..Default::default()
        };
        let rpc = Arc::new(SolanaRpcClient::new_mock("fails".into()));
        let cancel = CancellationToken::new();
        let (commands, _stats, task) = spawn(config, CommitmentConfig::confirmed(), rpc, cancel);
        for _ in 0..100 {
            let (reply, _) = oneshot::channel();
            let key = gpa_key(Pubkey::new_unique());
            let _ = commands.send(GpaCommand::Read { key, reply }).await;
        }
        let joined = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the lane task kept running after the transport panicked");
        assert!(joined.is_err_and(|err| err.is_panic()));
    }

    // The transport sends Session(0) after a connect that failed (transport.rs `run`).
    #[tokio::test]
    async fn failed_first_connect_sends_waiting_and_later_reads_to_rpc() {
        let mut lane = lane();
        let key = gpa_key(Pubkey::new_unique());
        let (reply, mut waiting) = oneshot::channel();
        lane.handle(GpaCommand::Read {
            key: key.clone(),
            reply,
        });
        lane.handle(Event::Session(0).into());
        assert!(
            matches!(waiting.try_recv(), Ok(GpaReply::Rpc)),
            "a failed connect releases the waiting read to RPC"
        );
        assert!(
            matches!(read(&mut lane, &key), GpaReply::Rpc),
            "later reads go to RPC without waiting"
        );
        assert!(
            lane.desired.borrow().owners.contains(&key),
            "the query stays subscribed, so the transport retries"
        );
        lane.handle(Event::Session(2).into());
        assert!(matches!(
            read(&mut lane, &key),
            GpaReply::Load { session: 2 }
        ));
    }

    #[tokio::test]
    async fn idle_stream_close_makes_the_next_read_wait_for_a_session() {
        let mut lane = lane();
        lane.set_session(1);
        lane.handle(Event::Session(0).into());
        let key = gpa_key(Pubkey::new_unique());
        let (reply, mut waiting) = oneshot::channel();
        lane.handle(GpaCommand::Read {
            key: key.clone(),
            reply,
        });
        assert!(
            waiting.try_recv().is_err(),
            "a close with nothing cached is not a lost session"
        );
        lane.handle(Event::Session(2).into());
        assert!(matches!(
            waiting.try_recv(),
            Ok(GpaReply::Load { session: 2 })
        ));
    }

    #[tokio::test]
    async fn owner_filter_update_starts_one_reload_at_its_slot() {
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        let (first, streamed, snapshot) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let account = encode_ui_account(
            &snapshot,
            &program_account(program, 7),
            UiAccountEncoding::Base64,
            None,
            None,
        );
        let keyed = RpcKeyedAccount {
            pubkey: snapshot.to_string(),
            account,
        };
        let value = json!({ "context": { "slot": 21 }, "value": [keyed] });
        let mocks = Mocks::from([(RpcRequest::GetProgramAccounts, value)]);
        let rpc = SolanaRpcClient::new_mock_with_mocks("succeeds".into(), mocks);
        let (mut lane, mut results) = lane_with(rpc);
        lane.set_session(1);
        read(&mut lane, &key);
        load(
            &mut lane,
            &key,
            vec![(first, Arc::new(program_account(program, 7)))],
            10,
        );

        lane.stream(update(streamed, program_account(program, 7), 20));
        assert_eq!(state(&lane, &key), GpaState::Seeding { min_slot: 20 });
        assert!(matches!(read(&mut lane, &key), GpaReply::Hit { .. }));
        let config = load_config(&key, lane.commitment, Some(20));
        assert_eq!(config.account_config.min_context_slot, Some(20));
        assert_eq!(
            GpaKey::new(program, &config.filters.unwrap()),
            Ok(key.clone())
        );

        let seeded = results.recv().await.unwrap();
        assert!(matches!(
            seeded,
            GpaCommand::Seeded {
                min_slot: 20,
                loaded: Ok(_),
                ..
            }
        ));
        lane.handle(seeded);
        assert_eq!(state(&lane, &key), GpaState::Verified);
        let GpaReply::Hit { accounts, slot } = read(&mut lane, &key) else {
            panic!("want a cache hit after the re-load");
        };
        // The re-load at slot 21 lacks the accounts of slots 10 and 20, so they are gone.
        assert_eq!((keys(&accounts), slot), (HashSet::from([snapshot]), 21));
        lane.stream(update(
            Pubkey::new_unique(),
            program_account(program, 7),
            22,
        ));
        assert_eq!(
            state(&lane, &key),
            GpaState::Verified,
            "one re-load while the entry stays cached"
        );
    }

    #[tokio::test]
    async fn update_for_a_watched_pubkey_does_not_start_a_reload() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let cached_key = gpa_key(program);
        let new_key = GpaKey::new(
            program,
            &[solana_rpc_client_api::filter::RpcFilterType::DataSize(2)],
        )
        .unwrap();
        lane.set_session(1);
        read(&mut lane, &cached_key);
        let cached = Pubkey::new_unique();
        let loaded = vec![(cached, Arc::new(program_account(program, 7)))];
        load(&mut lane, &cached_key, loaded.clone(), 10);
        verify(&mut lane, &cached_key, loaded, 10);
        assert!(lane.desired.borrow().keys.contains(&cached));
        read(&mut lane, &new_key);
        // Data [9, 0] matches only the new query, but the pubkey watch may have sent it.
        lane.stream(update(cached, program_account(program, 9), 11));
        assert_eq!(state(&lane, &new_key), GpaState::Waiting);
        let fresh = Pubkey::new_unique();
        lane.stream(update(fresh, program_account(program, 9), 12));
        assert_eq!(state(&lane, &new_key), GpaState::Seeding { min_slot: 12 });
    }

    #[tokio::test]
    async fn update_that_another_query_matches_does_not_start_a_reload() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let cached_key = gpa_key(program);
        let new_key = GpaKey::new(
            program,
            &[solana_rpc_client_api::filter::RpcFilterType::DataSize(2)],
        )
        .unwrap();
        lane.set_session(1);
        read(&mut lane, &cached_key);
        load(&mut lane, &cached_key, Vec::new(), 10);
        read(&mut lane, &new_key);
        // Data [7, 0] matches both queries, so the older query's filter may have sent it.
        lane.stream(update(
            Pubkey::new_unique(),
            program_account(program, 7),
            11,
        ));
        assert_eq!(state(&lane, &new_key), GpaState::Waiting);
        lane.stream(update(
            Pubkey::new_unique(),
            program_account(program, 9),
            12,
        ));
        assert_eq!(state(&lane, &new_key), GpaState::Seeding { min_slot: 12 });
    }

    #[tokio::test]
    async fn reload_removes_older_accounts_it_does_not_hold() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        read(&mut lane, &key);
        let (left, late, kept) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        lane.stream(update(left, program_account(program, 7), 11));
        lane.stream(update(late, program_account(program, 7), 13));
        lane.handle(GpaCommand::Seeded {
            session: 1,
            key: key.clone(),
            min_slot: 11,
            loaded: Ok((vec![(kept, Arc::new(program_account(program, 7)))], 12)),
        });
        let GpaReply::Hit { accounts, .. } = read(&mut lane, &key) else {
            panic!("want a cache hit");
        };
        let keys: HashSet<_> = accounts.iter().map(|(pubkey, _)| *pubkey).collect();
        assert_eq!(
            keys,
            HashSet::from([kept, late]),
            "slot 11 account is gone at 12"
        );
    }

    #[tokio::test]
    async fn failed_reload_waits_for_the_next_owner_filter_update() {
        let (mut lane, mut results) = lane_with(SolanaRpcClient::new_mock("fails".into()));
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        read(&mut lane, &key);
        lane.stream(update(
            Pubkey::new_unique(),
            program_account(program, 7),
            20,
        ));
        let failed = results.recv().await.unwrap();
        assert!(matches!(
            failed,
            GpaCommand::Seeded {
                min_slot: 20,
                loaded: Err(SeedFailure::Other),
                ..
            }
        ));
        lane.handle(failed);
        assert_eq!(state(&lane, &key), GpaState::Waiting);
        lane.stream(update(gpa::CLOCK, clock_account(0), 22));
        assert_eq!(
            state(&lane, &key),
            GpaState::Waiting,
            "a Clock update is no owner filter update"
        );
        lane.stream(update(
            Pubkey::new_unique(),
            program_account(program, 7),
            25,
        ));
        assert_eq!(state(&lane, &key), GpaState::Seeding { min_slot: 25 });
        // A late result of the load at slot 20 does not finish the load at slot 25.
        lane.handle(GpaCommand::Seeded {
            session: 1,
            key: key.clone(),
            min_slot: 20,
            loaded: Ok((Vec::new(), 30)),
        });
        assert_eq!(state(&lane, &key), GpaState::Seeding { min_slot: 25 });
    }

    #[tokio::test]
    async fn reload_retries_after_rpc_was_behind_on_any_update_that_completes_its_slot() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        read(&mut lane, &key);
        lane.stream(update(
            Pubkey::new_unique(),
            program_account(program, 7),
            20,
        ));
        lane.handle(GpaCommand::Seeded {
            session: 1,
            key: key.clone(),
            min_slot: 20,
            loaded: Err(SeedFailure::Behind),
        });
        assert_eq!(state(&lane, &key), GpaState::Retry { min_slot: 20 });
        lane.stream(update(gpa::CLOCK, clock_account(0), 20));
        assert_eq!(
            state(&lane, &key),
            GpaState::Retry { min_slot: 20 },
            "Clock 20 completes only 19"
        );
        lane.stream(update(gpa::CLOCK, clock_account(0), 21));
        assert_eq!(state(&lane, &key), GpaState::Seeding { min_slot: 20 });
        lane.handle(GpaCommand::Seeded {
            session: 1,
            key: key.clone(),
            min_slot: 20,
            loaded: Ok((Vec::new(), 21)),
        });
        assert_eq!(state(&lane, &key), GpaState::Verified);
    }

    #[tokio::test]
    async fn quiet_non_token_query_watches_the_clock_and_its_slot_follows_it() {
        let mut lane = lane();
        assert!(
            !lane.desired.borrow().keys.contains(&gpa::CLOCK),
            "no Clock without cached queries"
        );
        let key = gpa_key(Pubkey::new_unique());
        lane.set_session(1);
        read(&mut lane, &key);
        assert!(
            lane.desired.borrow().keys.contains(&gpa::CLOCK),
            "a non-token query watches the Clock"
        );
        lane.stream(update(gpa::CLOCK, clock_account(0), 1_050));
        assert_eq!(lane.max_slot, 1_049, "Clock 1050 completes slot 1049");
        lane.entries.clear();
        lane.refresh_desired();
        assert!(
            !lane.desired.borrow().keys.contains(&gpa::CLOCK),
            "Clock dropped when no query is cached"
        );
    }

    #[test]
    fn min_context_slot_error_is_a_behind_failure() {
        let error = |code| {
            ClientError::from(ClientErrorKind::RpcError(RpcError::RpcResponseError {
                code,
                message: String::new(),
                data: solana_rpc_client_api::request::RpcResponseErrorData::Empty,
            }))
        };
        let behind = error(JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED);
        assert_eq!(seed_failure(&behind), SeedFailure::Behind);
        assert_eq!(seed_failure(&error(-32000)), SeedFailure::Other);
    }

    #[tokio::test]
    async fn loaded_entry_takes_stream_upserts_and_tombstones() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        read(&mut lane, &key);
        let (kept, changed, added) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        lane.stream(update(added, program_account(program, 7), 11));
        let loaded = vec![
            (kept, Arc::new(program_account(program, 7))),
            (changed, Arc::new(program_account(program, 7))),
        ];
        load(&mut lane, &key, loaded, 11);
        lane.stream(update(changed, program_account(program, 8), 12));
        lane.stream(update(
            Pubkey::new_unique(),
            program_account(program, 8),
            12,
        ));
        let GpaReply::Hit { accounts, slot } = read(&mut lane, &key) else {
            panic!("want a cache hit");
        };
        assert_eq!(slot, 12);
        let mut keys: Vec<_> = accounts.iter().map(|(pubkey, _)| *pubkey).collect();
        keys.sort();
        let mut want = vec![kept, added];
        want.sort();
        assert_eq!(keys, want);
    }

    #[tokio::test]
    async fn expire_drops_tombstones_older_than_the_keep_window() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        read(&mut lane, &key);
        let (kept, left) = (Pubkey::new_unique(), Pubkey::new_unique());
        let loaded = vec![
            (kept, Arc::new(program_account(program, 7))),
            (left, Arc::new(program_account(program, 7))),
        ];
        load(&mut lane, &key, loaded, 11);
        lane.stream(update(left, program_account(program, 8), 12));
        let tombstone = |lane: &GpaLane| lane.entries[&key].accounts.get(&left).is_some();
        lane.max_slot = 12 + TOMBSTONE_KEEP_SLOTS;
        lane.expire();
        assert!(tombstone(&lane), "a tombstone inside the window is kept");
        lane.max_slot += 1;
        lane.expire();
        assert!(!tombstone(&lane), "an older tombstone is dropped");
        assert!(
            lane.entries[&key].accounts.get(&kept).is_some(),
            "live account kept"
        );
    }

    fn extras(lane: &mut GpaLane, keys: &[Pubkey], seeds: Extras, slot: u64) -> Extras {
        let (reply, mut response) = oneshot::channel();
        lane.handle(GpaCommand::Extras {
            keys: keys.to_vec(),
            seeds,
            slot,
            reply,
        });
        response.try_recv().expect("reply is sent at once")
    }

    fn clock_account(unix_timestamp: i64) -> Account {
        let mut data = vec![0; 40];
        data[32..].copy_from_slice(&unix_timestamp.to_le_bytes());
        Account {
            lamports: 1,
            data,
            ..Default::default()
        }
    }

    // The parsed `tokenAmount` of a 1500-unit account of `mint`, with the lane's mint and Clock.
    fn lane_amount(lane: &mut GpaLane, mint: Pubkey) -> serde_json::Value {
        let found = extras(lane, &[mint, gpa::CLOCK], Extras::new(), 0);
        let data = gpa::token_data(found).expect("mint and Clock are known");
        gpa_tests::parsed_amount(gpa_tests::token_account(mint, 1_500), &data)
    }

    #[tokio::test]
    async fn token_queries_keep_mints_and_clock_from_their_own_stream() {
        let mut lane = lane();
        let mint = Pubkey::new_unique();
        let token_2022 = gpa_tests::token_account(mint, 1).owner;
        let filter = solana_rpc_client_api::filter::RpcFilterType::Memcmp(
            solana_rpc_client_api::filter::Memcmp::new_raw_bytes(0, mint.to_bytes().to_vec()),
        );
        let key = GpaKey::new(token_2022, &[filter]).unwrap();
        lane.set_session(1);
        read(&mut lane, &key);
        let holder = Pubkey::new_unique();
        let loaded = vec![(holder, Arc::new(gpa_tests::token_account(mint, 1_500)))];
        load(&mut lane, &key, loaded.clone(), 10);
        let watched = HashSet::from([holder, mint, gpa::CLOCK]);
        assert_eq!(
            lane.desired.borrow().keys,
            watched,
            "holders watched at once"
        );
        verify(&mut lane, &key, loaded, 10);
        assert_eq!(lane.desired.borrow().keys, watched);
        assert!(extras(&mut lane, &[mint, gpa::CLOCK], Extras::new(), 0).is_empty());

        let interest = gpa_tests::extended_mint(3, ExtensionType::InterestBearingConfig);
        lane.stream(update(mint, gpa_tests::mint_account(interest), 11));
        lane.stream(update(gpa::CLOCK, clock_account(0), 11));
        assert_eq!(lane_amount(&mut lane, mint)["uiAmountString"], "1.5");
        lane.stream(update(gpa::CLOCK, clock_account(31_556_736), 12));
        assert_ne!(lane_amount(&mut lane, mint)["uiAmountString"], "1.5");
        let plain = gpa_tests::extended_mint(6, ExtensionType::MintCloseAuthority);
        lane.stream(update(mint, gpa_tests::mint_account(plain), 13));
        assert_eq!(lane_amount(&mut lane, mint)["decimals"], 6);

        // An older RPC seed loses; a seed no query needs is returned, then dropped.
        let other = Pubkey::new_unique();
        let seeds = Extras::from([(mint, None), (other, None)]);
        let merged = extras(&mut lane, &[mint, other], seeds, 5);
        assert!(merged[&mint].is_some());
        assert_eq!(merged[&other], None);
        assert!(lane.extras.get(&other).is_none());
        lane.entries.clear();
        lane.refresh_desired();
        assert!(lane.extras.get(&mint).is_none());
    }

    #[tokio::test]
    async fn cached_accounts_are_watched_and_key_updates_remove_them() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        read(&mut lane, &key);
        let (closed, moved, kept) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let loaded = [closed, moved, kept]
            .map(|pubkey| (pubkey, Arc::new(program_account(program, 7))))
            .to_vec();
        load(&mut lane, &key, loaded.clone(), 10);
        let watched = HashSet::from([closed, moved, kept, gpa::CLOCK]);
        assert_eq!(lane.desired.borrow().keys, watched, "watched at once");
        verify(&mut lane, &key, loaded, 10);
        assert_eq!(lane.desired.borrow().keys, watched);
        let closed_account = Account {
            lamports: 0,
            ..program_account(program, 7)
        };
        lane.stream(update(closed, closed_account, 11));
        lane.stream(update(moved, program_account(Pubkey::new_unique(), 7), 11));
        let GpaReply::Hit { accounts, .. } = read(&mut lane, &key) else {
            panic!("want a cache hit");
        };
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0].0, kept);
        lane.expire();
        assert_eq!(
            lane.desired.borrow().keys,
            HashSet::from([kept, gpa::CLOCK])
        );
    }

    #[tokio::test]
    async fn reconnect_drops_entries_and_old_session_results() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        read(&mut lane, &key);
        load(&mut lane, &key, Vec::new(), 5);
        lane.handle(Event::Session(0).into());
        assert!(lane.entries.is_empty());
        assert!(lane.desired.borrow().owners.is_empty());
        lane.set_session(2);
        assert!(matches!(
            read(&mut lane, &key),
            GpaReply::Load { session: 2 }
        ));
        // The loads and the stream update below carry the old session 1.
        lane.handle(GpaCommand::Loaded {
            session: 1,
            key: key.clone(),
            accounts: Vec::new(),
            slot: 5,
        });
        lane.entries.get_mut(&key).unwrap().state = GpaState::Seeding { min_slot: 5 };
        lane.handle(GpaCommand::Seeded {
            session: 1,
            key: key.clone(),
            min_slot: 5,
            loaded: Ok((Vec::new(), 5)),
        });
        let stale = Pubkey::new_unique();
        lane.handle(GpaCommand::Stream {
            session: 1,
            account: update(stale, program_account(program, 7), 6),
        });
        assert!(lane.entries[&key].accounts.get(&stale).is_none());
        assert!(matches!(read(&mut lane, &key), GpaReply::Load { .. }));
    }

    #[tokio::test]
    async fn refusal_sends_reads_to_rpc_and_ttl_expires_entries() {
        let mut lane = lane();
        let key = gpa_key(Pubkey::new_unique());
        lane.set_session(1);
        read(&mut lane, &key);
        lane.handle(Event::Refused.into());
        assert!(lane.entries.is_empty());
        lane.disabled_until = None;
        lane.set_session(1);
        read(&mut lane, &key);
        load(&mut lane, &key, Vec::new(), 10);
        assert!(matches!(read(&mut lane, &key), GpaReply::Hit { .. }));
        lane.handle(Event::Refused.into());
        assert!(lane.desired.borrow().is_empty());
        assert!(
            matches!(read(&mut lane, &key), GpaReply::Rpc),
            "a refusal drops the loaded cache"
        );
        assert!(lane.entries.is_empty(), "no subscription while refused");
        lane.disabled_until = Some(Instant::now());
        lane.set_session(1);
        read(&mut lane, &key);
        assert!(lane.desired.borrow().owners.contains(&key));
        lane.handle(Event::Refused.into());
        assert_eq!(lane.session, 0);
        lane.disabled_until = None;
        lane.set_session(1);
        read(&mut lane, &key);
        lane.entries.get_mut(&key).unwrap().last_read =
            Instant::now() - lane.ttl() - Duration::from_secs(1);
        lane.expire();
        assert!(lane.entries.is_empty());
        assert!(lane.desired.borrow().owners.is_empty());
    }

    // Returns a lane with one loaded query that holds `cached`.
    fn loaded_lane(cached: Pubkey) -> (GpaLane, GpaKey) {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        read(&mut lane, &key);
        let accounts = vec![(cached, Arc::new(program_account(program, 7)))];
        load(&mut lane, &key, accounts, 10);
        (lane, key)
    }

    #[tokio::test(start_paused = true)]
    async fn query_read_more_often_than_the_ttl_stays_cached() {
        let (mut lane, key) = loaded_lane(Pubkey::new_unique());
        for _ in 0..5 {
            tokio::time::advance(lane.ttl() / 2).await;
            lane.expire();
            assert!(
                matches!(read(&mut lane, &key), GpaReply::Hit { .. }),
                "a query in use is never loaded again"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn query_not_read_for_the_ttl_is_removed() {
        let cached = Pubkey::new_unique();
        let (mut lane, key) = loaded_lane(cached);
        tokio::time::advance(lane.ttl() - Duration::from_millis(1)).await;
        lane.expire();
        assert!(lane.desired.borrow().keys.contains(&cached));
        tokio::time::advance(Duration::from_millis(1)).await;
        lane.expire();
        assert!(lane.entries.is_empty());
        assert!(lane.desired.borrow().is_empty(), "no filter or watch left");
        assert!(matches!(
            read(&mut lane, &key),
            GpaReply::Load { session: 1 }
        ));
    }

    fn replayed(session: u64, account: StreamAccount) -> GpaCommand {
        GpaCommand::Replayed { session, account }
    }

    #[tokio::test]
    async fn first_load_starts_one_replay_and_a_reload_starts_none() {
        let mut server = transport_tests::ReplayServer::start(Ok(Vec::new())).await;
        let mut lane = lane();
        lane.config.endpoint = server.endpoint.clone();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        let cached = Pubkey::new_unique();
        let loaded = vec![(cached, Arc::new(program_account(program, 7)))];
        lane.set_session(1);
        read(&mut lane, &key);
        load(&mut lane, &key, loaded.clone(), 10);
        let request = tokio::time::timeout(Duration::from_secs(5), server.received.recv())
            .await
            .expect("a replay request")
            .unwrap()
            .unwrap();
        assert_eq!(request.from_slot, Some(10));
        assert_eq!(request.accounts["accounts"].account, [cached.to_string()]);
        assert_eq!(request.accounts["gpa_0"].owner, [program.to_string()]);
        verify(&mut lane, &key, loaded, 12);
        let next = tokio::time::timeout(Duration::from_millis(300), server.received.recv()).await;
        assert!(next.is_err(), "a re-load starts no replay");
        lane.cancel.cancel();
        server.stop().await;
    }

    #[tokio::test]
    async fn replays_of_one_lane_share_one_connection() {
        let mut server = transport_tests::ReplayServer::start(Ok(Vec::new())).await;
        let mut lane = lane();
        lane.config.endpoint = server.endpoint.clone();
        lane.set_session(1);
        for slot in [10, 11] {
            let key = gpa_key(Pubkey::new_unique());
            read(&mut lane, &key);
            load(&mut lane, &key, Vec::new(), slot);
            let request = tokio::time::timeout(Duration::from_secs(5), server.received.recv())
                .await
                .expect("a replay request")
                .unwrap()
                .unwrap();
            assert_eq!(request.from_slot, Some(slot));
        }
        assert_eq!(server.accepted.load(std::sync::atomic::Ordering::SeqCst), 1);
        lane.cancel.cancel();
        server.stop().await;
    }

    #[tokio::test]
    async fn replayed_update_is_cached_but_starts_no_reload() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let (key, retry) = (gpa_key(program), gpa_key(Pubkey::new_unique()));
        lane.set_session(1);
        read(&mut lane, &key);
        read(&mut lane, &retry);
        load(&mut lane, &key, Vec::new(), 10);
        lane.entries.get_mut(&retry).unwrap().state = GpaState::Retry { min_slot: 5 };
        let added = Pubkey::new_unique();
        lane.handle(replayed(1, update(added, program_account(program, 7), 12)));
        assert_eq!(state(&lane, &key), GpaState::Waiting, "no re-load");
        assert_eq!(
            state(&lane, &retry),
            GpaState::Retry { min_slot: 5 },
            "no retry"
        );
        let GpaReply::Hit { accounts, slot } = read(&mut lane, &key) else {
            panic!("want a cache hit");
        };
        assert_eq!((keys(&accounts), slot), (HashSet::from([added]), 12));
    }

    #[tokio::test]
    async fn replayed_update_from_an_old_session_is_dropped() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        lane.set_session(2);
        read(&mut lane, &key);
        load(&mut lane, &key, Vec::new(), 10);
        let stale = Pubkey::new_unique();
        lane.handle(replayed(1, update(stale, program_account(program, 7), 12)));
        assert!(lane.entries[&key].accounts.get(&stale).is_none());
    }

    #[tokio::test]
    async fn old_replayed_update_does_not_overwrite_a_newer_stream_value() {
        let changed = Pubkey::new_unique();
        let (mut lane, key) = loaded_lane(changed);
        let program = key.program;
        lane.stream(update(changed, program_account(program, 7), 12));
        let mut old = update(changed, program_account(program, 7), 11);
        old.account.lamports = 5;
        lane.handle(replayed(1, old));
        let GpaReply::Hit { accounts, .. } = read(&mut lane, &key) else {
            panic!("want a cache hit");
        };
        assert_eq!(accounts[0].1.lamports, 1, "slot 12 stays");
    }

    fn is_tombstone(lane: &GpaLane, key: &GpaKey, pubkey: &Pubkey) -> bool {
        matches!(lane.entries[key].accounts.get(pubkey), Some(cached) if cached.account.is_none())
    }

    fn system_closed() -> Account {
        Account {
            lamports: 0,
            owner: Pubkey::default(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn flipped_memcmp_byte_tombstones_a_cached_key() {
        let cached = Pubkey::new_unique();
        let (mut lane, key) = loaded_lane(cached);
        lane.stream(update(cached, program_account(key.program, 8), 11));
        assert!(is_tombstone(&lane, &key, &cached));
        lane.stream(update(cached, system_closed(), 12));
        assert_eq!(lane.stats().stream_tombstones, 1, "a tombstone counts once");
    }

    #[tokio::test]
    async fn close_to_the_system_program_tombstones_a_cached_key() {
        let cached = Pubkey::new_unique();
        let (mut lane, key) = loaded_lane(cached);
        lane.stream(update(cached, system_closed(), 11));
        assert!(is_tombstone(&lane, &key, &cached));
    }

    #[tokio::test]
    async fn zero_lamports_under_the_program_tombstones_a_cached_key() {
        let cached = Pubkey::new_unique();
        let (mut lane, key) = loaded_lane(cached);
        let emptied = Account {
            lamports: 0,
            ..program_account(key.program, 7)
        };
        lane.stream(update(cached, emptied, 11));
        assert!(is_tombstone(&lane, &key, &cached));
    }

    #[tokio::test]
    async fn create_then_close_in_one_slot_leaves_a_tombstone() {
        let (mut lane, key) = loaded_lane(Pubkey::new_unique());
        let created = Pubkey::new_unique();
        let mut create = update(created, program_account(key.program, 7), 11);
        create.version = 1;
        lane.stream(create);
        let mut close = update(created, system_closed(), 11);
        close.version = 2;
        lane.stream(close);
        assert!(is_tombstone(&lane, &key, &created));
    }

    #[tokio::test]
    async fn non_matching_write_for_an_unknown_key_is_skipped() {
        let (mut lane, key) = loaded_lane(Pubkey::new_unique());
        let unknown = Pubkey::new_unique();
        lane.stream(update(unknown, system_closed(), 11));
        assert!(lane.entries[&key].accounts.get(&unknown).is_none());
        assert_eq!(lane.stats().stream_tombstones, 0);
    }

    #[tokio::test]
    async fn key_that_leaves_one_query_and_matches_another_moves_between_them() {
        let cached = Pubkey::new_unique();
        let (mut lane, first) = loaded_lane(cached);
        let filter = solana_rpc_client_api::filter::RpcFilterType::Memcmp(
            solana_rpc_client_api::filter::Memcmp::new_raw_bytes(0, vec![8]),
        );
        let second = GpaKey::new(first.program, &[filter]).unwrap();
        read(&mut lane, &second);
        load(&mut lane, &second, Vec::new(), 10);
        lane.stream(update(cached, program_account(first.program, 8), 11));
        assert!(is_tombstone(&lane, &first, &cached));
        let GpaReply::Hit { accounts, .. } = read(&mut lane, &second) else {
            panic!("want a cache hit");
        };
        assert_eq!(keys(&accounts), HashSet::from([cached]));
    }
}
