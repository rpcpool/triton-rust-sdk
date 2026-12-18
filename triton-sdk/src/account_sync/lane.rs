use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use solana_account::Account;
use solana_client::nonblocking::rpc_client::RpcClient as SolanaRpcClient;
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Duration, Instant, MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;

use super::{
    cache::{Cache, CachedAccount},
    transport::{self, Desired, Event, StreamAccount},
};
use crate::{config::AccountSyncConfig, stats::AccountStats};

pub(crate) enum Command {
    Read {
        keys: Vec<Pubkey>,
        ready: oneshot::Sender<()>,
        result: oneshot::Sender<Vec<CachedAccount>>,
    },
    /// The accounts of one RPC answer, all read at `slot`.
    Rpc {
        accounts: Vec<(Pubkey, Option<Account>)>,
        slot: u64,
    },
    Snapshot {
        key: Pubkey,
        entry: Option<CachedAccount>,
    },
    Session(u64),
    Stream {
        session: u64,
        account: StreamAccount,
    },
    Pinned(HashSet<Pubkey>),
}

// A refusal ends the session like any other stream end.
impl From<Event> for Command {
    fn from(event: Event) -> Self {
        match event {
            Event::Session(session) => Command::Session(session),
            Event::Stream { session, account } => Command::Stream { session, account },
            Event::Refused => Command::Session(0),
        }
    }
}

struct Waiter {
    keys: Vec<Pubkey>,
    result: oneshot::Sender<Vec<CachedAccount>>,
}

struct Lane {
    config: AccountSyncConfig,
    commitment: CommitmentConfig,
    inner: Arc<SolanaRpcClient>,
    commands: mpsc::Sender<Command>,
    cache: Cache,
    pinned: HashSet<Pubkey>,
    dynamic: HashMap<Pubkey, Instant>,
    snapshots: HashSet<Pubkey>,
    waiters: Vec<Waiter>,
    desired: watch::Sender<Desired>,
    stats: watch::Sender<AccountStats>,
    session: u64,
    cancel: CancellationToken,
    // The transport adds one per stream attempt that ended with an error.
    stream_errors: Arc<AtomicU64>,
}

/// Starts the account lane for one commitment and its stream transport.
///
/// # Arguments
/// * `config` - the account-sync settings.
/// * `commitment` - the commitment the lane serves.
/// * `inner` - the RPC client for cache misses.
/// * `cancel` - stops the lane and its transport.
///
/// # Returns
/// The lane's command sender, the receiver of its [`AccountStats`], and the lane task.
pub(super) fn spawn(
    config: AccountSyncConfig,
    commitment: CommitmentConfig,
    inner: Arc<SolanaRpcClient>,
    cancel: CancellationToken,
) -> (
    mpsc::Sender<Command>,
    watch::Receiver<AccountStats>,
    JoinHandle<()>,
) {
    let (commands, receiver) = mpsc::channel(256);
    let (desired, desired_rx) = watch::channel(Desired::default());
    let lane = Lane::new(
        config,
        commitment,
        inner,
        commands.clone(),
        desired,
        cancel.clone(),
    );
    let stats_rx = lane.stats.subscribe();
    let transport_cancel = cancel.child_token();
    let transport_commands = commands.clone();
    let transport_task = tokio::spawn(transport::run(
        lane.config.clone(),
        commitment,
        desired_rx,
        transport_commands,
        lane.stream_errors.clone(),
        transport_cancel,
    ));
    let task = tokio::spawn(transport::supervise(
        lane.run(receiver, cancel),
        transport_task,
    ));
    (commands, stats_rx, task)
}

impl Lane {
    // The pinned set moves out of the stored config into `pinned`, so the lane holds one copy.
    fn new(
        mut config: AccountSyncConfig,
        commitment: CommitmentConfig,
        inner: Arc<SolanaRpcClient>,
        commands: mpsc::Sender<Command>,
        desired: watch::Sender<Desired>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            pinned: std::mem::take(&mut config.pinned_accounts),
            config,
            commitment,
            inner,
            commands,
            cache: Cache::default(),
            dynamic: HashMap::new(),
            snapshots: HashSet::new(),
            waiters: Vec::new(),
            desired,
            stats: watch::Sender::new(AccountStats {
                commitment,
                ..Default::default()
            }),
            session: 0,
            cancel,
            stream_errors: Arc::default(),
        }
    }

    // The stats interval's first tick fires at once, so the lane publishes when it starts.
    async fn run(mut self, mut receiver: mpsc::Receiver<Command>, cancel: CancellationToken) {
        self.refresh_desired();
        let mut refresh = interval(self.config.subscription_refresh);
        let mut stats = interval(Duration::from_millis(self.config.cache_stats_interval_ms));
        stats.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = refresh.tick() => self.expire_dynamic(),
                _ = stats.tick() => self.publish_stats(),
                command = receiver.recv() => match command {
                    Some(command) => self.handle(command),
                    None => break,
                },
            }
        }
    }

    // The runtime fills `queued_commands` from the sender it holds.
    fn publish_stats(&self) {
        self.stats.send_replace(AccountStats {
            commitment: self.commitment,
            pinned: self.pinned.len(),
            dynamic: self.dynamic.len(),
            cached: self.cache.live_len(),
            data_bytes: self.cache.data_bytes(),
            queued_commands: 0,
            stream_errors: self.stream_errors.load(Ordering::Relaxed),
        });
    }

    fn handle(&mut self, command: Command) {
        match command {
            Command::Read {
                keys,
                ready,
                result,
            } => self.read(keys, ready, result),
            Command::Rpc { accounts, slot } => self.write_rpc_batch(accounts, slot),
            Command::Snapshot { key, entry } => {
                self.snapshots.remove(&key);
                if let Some(entry) = entry {
                    self.write(key, entry);
                }
            }
            Command::Session(session) => self.set_session(session),
            Command::Stream { session, account } if session != 0 && session == self.session => {
                self.stream(account);
            }
            Command::Stream { .. } => {}
            Command::Pinned(keys) => self.set_pinned(keys),
        }
    }

    fn read(
        &mut self,
        keys: Vec<Pubkey>,
        ready: oneshot::Sender<()>,
        result: oneshot::Sender<Vec<CachedAccount>>,
    ) {
        let mut changed = false;
        for key in &keys {
            if self.config.automatic_subscriptions && !self.pinned.contains(key) {
                let expiry = Instant::now() + self.config.dynamic_subscription_lifetime;
                changed |= self.dynamic.insert(*key, expiry).is_none();
            }
        }
        if changed {
            self.refresh_desired();
        }
        if self.session != 0 {
            for key in &keys {
                if self.wanted(key) {
                    self.start_snapshot(*key);
                }
            }
        }
        if let Some(accounts) = self.complete(&keys) {
            let _ = result.send(accounts);
        } else {
            self.waiters.push(Waiter { keys, result });
        }
        let _ = ready.send(());
    }

    fn start_snapshot(&mut self, key: Pubkey) {
        if self.session == 0 {
            return;
        }
        if self.cache.get(&key).is_some() || !self.snapshots.insert(key) {
            return;
        }
        let inner = self.inner.clone();
        let commands = self.commands.clone();
        let commitment = self.commitment;
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let response = tokio::select! {
                _ = cancel.cancelled() => return,
                response = inner.get_account_with_commitment(&key, commitment) => response,
            };
            let entry = response.ok().map(|response| CachedAccount {
                account: response.value,
                slot: response.context.slot,
                version: 0,
                stream: false,
            });
            let _ = commands.send(Command::Snapshot { key, entry }).await;
        });
    }

    fn stream(&mut self, update: StreamAccount) {
        let key = update.key;
        let entry = CachedAccount {
            account: (update.account.lamports > 0).then_some(update.account),
            slot: update.slot,
            version: update.version,
            stream: true,
        };
        self.write(key, entry);
    }

    fn write_rpc_batch(&mut self, accounts: Vec<(Pubkey, Option<Account>)>, slot: u64) {
        for (key, account) in accounts {
            self.write_rpc(key, account, slot);
        }
    }

    fn write_rpc(&mut self, key: Pubkey, account: Option<Account>, slot: u64) {
        let entry = CachedAccount {
            account,
            slot,
            version: 0,
            stream: false,
        };
        self.write(key, entry);
    }

    // Without a live stream nothing keeps an entry fresh, so nothing is cached.
    fn write(&mut self, key: Pubkey, entry: CachedAccount) {
        if self.session == 0 || !self.wanted(&key) || !self.cache.write(key, entry) {
            return;
        }
        let waiters = std::mem::take(&mut self.waiters);
        for waiter in waiters {
            if waiter.result.is_closed() {
                continue;
            }
            if let Some(values) = self.complete(&waiter.keys) {
                let _ = waiter.result.send(values);
            } else {
                self.waiters.push(waiter);
            }
        }
    }

    fn complete(&self, keys: &[Pubkey]) -> Option<Vec<CachedAccount>> {
        if !keys.iter().all(|key| self.cache.get(key).is_some()) {
            return None;
        }
        keys.iter()
            .map(|key| self.cache.get(key).cloned())
            .collect()
    }

    fn wanted(&self, key: &Pubkey) -> bool {
        self.pinned.contains(key)
            || self
                .dynamic
                .get(key)
                .is_some_and(|expiry| *expiry > Instant::now())
    }

    fn set_pinned(&mut self, keys: HashSet<Pubkey>) {
        self.pinned = keys;
        self.discard_unwanted();
        self.refresh_desired();
    }

    fn expire_dynamic(&mut self) {
        let now = Instant::now();
        self.waiters.retain(|waiter| !waiter.result.is_closed());
        self.dynamic.retain(|_, expiry| *expiry > now);
        self.discard_unwanted();
        let wanted: Vec<_> = self
            .pinned
            .iter()
            .chain(self.dynamic.keys())
            .copied()
            .collect();
        if self.session != 0 {
            for key in wanted {
                self.start_snapshot(key);
            }
        }
        self.refresh_desired();
    }

    fn discard_unwanted(&mut self) {
        let stale: Vec<_> = self
            .cache
            .keys()
            .filter(|key| !self.wanted(key))
            .copied()
            .collect();
        for key in stale {
            self.cache.remove(&key);
        }
    }

    fn refresh_desired(&mut self) {
        let keys = self
            .pinned
            .iter()
            .chain(self.dynamic.keys())
            .copied()
            .collect();
        let desired = Desired {
            keys,
            ..Default::default()
        };
        if *self.desired.borrow() != desired {
            self.desired.send_replace(desired);
        }
    }

    fn set_session(&mut self, session: u64) {
        if session == self.session {
            return;
        }
        self.session = session;
        self.cache.clear_entries();
        if session == 0 {
            return;
        }
        let wanted: Vec<_> = self
            .pinned
            .iter()
            .chain(self.dynamic.keys())
            .copied()
            .collect();
        for key in wanted {
            self.start_snapshot(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lane() -> Lane {
        let config = AccountSyncConfig {
            endpoint: "http://localhost:10000".into(),
            ..Default::default()
        };
        let (commands, _receiver) = mpsc::channel(256);
        let (desired, _watcher) = watch::channel(Desired::default());
        Lane::new(
            config,
            CommitmentConfig::finalized(),
            Arc::new(SolanaRpcClient::new_mock("succeeds".into())),
            commands,
            desired,
            CancellationToken::new(),
        )
    }

    #[tokio::test]
    async fn spawn_publishes_stats_for_its_commitment() {
        let cancel = CancellationToken::new();
        let commitment = CommitmentConfig::confirmed();
        let (_commands, stats, task) = spawn(
            lane().config,
            commitment,
            Arc::new(SolanaRpcClient::new_mock("succeeds".into())),
            cancel.clone(),
        );
        let expected = AccountStats {
            commitment,
            ..Default::default()
        };
        assert_eq!(*stats.borrow(), expected);
        cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stats_publish_live_totals_on_the_interval_only() {
        let mut lane = lane();
        lane.config.cache_stats_interval_ms = 250;
        let (live, closed) = (Pubkey::new_unique(), Pubkey::new_unique());
        lane.set_pinned(HashSet::from([live, closed]));
        lane.set_session(1);
        let mut stats = lane.stats.subscribe();
        let (commands, receiver) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let begin = Instant::now();
        let task = tokio::spawn(lane.run(receiver, cancel.clone()));
        stats.changed().await.unwrap();
        assert_eq!(stats.borrow_and_update().pinned, 2);
        assert_eq!(
            begin.elapsed(),
            Duration::ZERO,
            "the first publish is at start"
        );
        let account = Account {
            lamports: 1,
            data: vec![0; 5],
            ..Default::default()
        };
        let accounts = vec![(live, Some(account)), (closed, None)];
        commands
            .send(Command::Rpc { accounts, slot: 3 })
            .await
            .unwrap();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!stats.has_changed().unwrap());
        stats.changed().await.unwrap();
        assert_eq!(begin.elapsed(), Duration::from_millis(250));
        let expected = AccountStats {
            commitment: CommitmentConfig::finalized(),
            pinned: 2,
            cached: 1,
            data_bytes: 5,
            ..Default::default()
        };
        assert_eq!(*stats.borrow(), expected);
        cancel.cancel();
        task.await.unwrap();
    }

    #[test]
    fn new_moves_the_pinned_set_out_of_the_config() {
        let key = Pubkey::new_unique();
        let config = AccountSyncConfig {
            pinned_accounts: HashSet::from([key]),
            ..lane().config
        };
        let (commands, _receiver) = mpsc::channel(1);
        let (desired, _watcher) = watch::channel(Desired::default());
        let inner = Arc::new(SolanaRpcClient::new_mock("succeeds".into()));
        let lane = Lane::new(
            config,
            CommitmentConfig::finalized(),
            inner,
            commands,
            desired,
            CancellationToken::new(),
        );
        assert_eq!(lane.pinned, HashSet::from([key]));
        assert!(lane.config.pinned_accounts.is_empty());
    }

    #[tokio::test]
    async fn rpc_results_are_not_cached_without_a_stream_session() {
        let mut lane = lane();
        let key = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([key]));
        lane.write_rpc(key, None, 1);
        assert!(lane.cache.get(&key).is_none());
        lane.set_session(1);
        lane.write_rpc(key, None, 1);
        assert!(lane.cache.get(&key).is_some());
    }

    #[tokio::test]
    async fn closed_stream_account_is_cached_as_missing() {
        let mut lane = lane();
        let key = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([key]));
        lane.set_session(1);
        lane.stream(StreamAccount {
            key,
            account: Account::default(),
            slot: 5,
            version: 1,
        });
        assert!(lane.cache.get(&key).unwrap().account.is_none());
    }

    #[tokio::test]
    async fn desired_has_only_pinned_and_dynamic_keys() {
        let mut lane = lane();
        let (pinned, read) = (Pubkey::new_unique(), Pubkey::new_unique());
        lane.set_pinned(HashSet::from([pinned]));
        let (ready, _) = oneshot::channel();
        let (result, _) = oneshot::channel();
        lane.read(vec![read], ready, result);
        lane.set_session(1);
        lane.handle(Event::Refused.into());
        let desired = lane.desired.borrow();
        assert_eq!(desired.keys, HashSet::from([pinned, read]));
        assert!(desired.owners.is_empty());
        assert_eq!(lane.session, 0);
    }

    #[tokio::test]
    async fn duplicates_renew_one_dynamic_subscription() {
        let mut lane = lane();
        lane.set_session(1);
        let key = Pubkey::new_unique();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (result_tx, _result_rx) = oneshot::channel();
        lane.read(vec![key, key], ready_tx, result_tx);
        ready_rx.await.unwrap();
        assert_eq!(lane.desired.borrow().keys.len(), 1);
        lane.write_rpc(key, None, 1);
        assert!(lane.cache.get(&key).is_some());
        lane.dynamic
            .insert(key, Instant::now() - std::time::Duration::from_secs(1));
        lane.expire_dynamic();
        assert!(lane.desired.borrow().is_empty());
        assert!(lane.cache.get(&key).is_none());
        lane.write_rpc(key, None, 2);
        assert!(lane.cache.get(&key).is_none());
    }

    #[tokio::test]
    async fn pinned_account_survives_dynamic_expiry_and_removal_drops_cache() {
        let mut lane = lane();
        let key = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([key]));
        lane.set_session(1);
        lane.write_rpc(key, None, 1);
        lane.dynamic
            .insert(key, Instant::now() - std::time::Duration::from_secs(1));
        lane.expire_dynamic();
        assert!(lane.desired.borrow().keys.contains(&key));
        assert!(lane.cache.get(&key).is_some());
        lane.set_pinned(HashSet::new());
        assert!(lane.desired.borrow().is_empty());
        assert!(lane.cache.get(&key).is_none());
        lane.write_rpc(key, None, 2);
        assert!(lane.cache.get(&key).is_none());
        lane.set_pinned(HashSet::from([key]));
        lane.write_rpc(key, None, 2);
        assert_eq!(lane.cache.get(&key).unwrap().slot, 2);
    }

    #[tokio::test]
    async fn stream_is_available_before_snapshot_and_rejects_old_session() {
        let mut lane = lane();
        let key = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([key]));
        lane.set_session(1);
        let account = Account {
            lamports: 10,
            ..Default::default()
        };
        lane.handle(Command::Stream {
            session: 1,
            account: StreamAccount {
                key,
                account: account.clone(),
                slot: 12,
                version: 2,
            },
        });
        assert_eq!(lane.cache.get(&key).unwrap().slot, 12);
        assert!(lane.snapshots.contains(&key));
        lane.handle(Command::Snapshot {
            key,
            entry: Some(CachedAccount {
                account: None,
                slot: 11,
                version: 0,
                stream: false,
            }),
        });
        assert!(!lane.snapshots.contains(&key));
        assert_eq!(lane.cache.get(&key).map(|entry| entry.slot), Some(12));
        assert_eq!(
            lane.cache
                .get(&key)
                .and_then(|entry| entry.account.as_ref())
                .map(|account| account.lamports),
            Some(10)
        );

        lane.set_pinned(HashSet::new());
        lane.set_pinned(HashSet::from([key]));
        lane.set_session(2);
        lane.handle(Command::Stream {
            session: 1,
            account: StreamAccount {
                key,
                account,
                slot: 20,
                version: 1,
            },
        });
        assert!(lane.cache.get(&key).is_none());
        assert!(lane.snapshots.contains(&key));
    }

    #[tokio::test]
    async fn list_change_keeps_session_and_kept_cache_and_snapshots_new_key() {
        let mut lane = lane();
        let kept = Pubkey::new_unique();
        let added = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([kept]));
        lane.set_session(1);
        lane.write_rpc(kept, None, 1);
        let (ready, _) = oneshot::channel();
        let (result, _) = oneshot::channel();
        lane.read(vec![added], ready, result);
        assert_eq!(lane.session, 1);
        assert!(lane.cache.get(&kept).is_some());
        assert_eq!(lane.desired.borrow().keys, HashSet::from([kept, added]));
        assert!(lane.snapshots.contains(&added));
    }

    #[tokio::test]
    async fn rpc_observation_is_available_before_snapshot() {
        let mut lane = lane();
        let key = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([key]));
        lane.set_session(1);
        let account = Account {
            lamports: 11,
            ..Default::default()
        };
        lane.handle(Command::Rpc {
            accounts: vec![(key, Some(account))],
            slot: 12,
        });
        assert_eq!(lane.cache.get(&key).unwrap().slot, 12);
        lane.handle(Command::Snapshot {
            key,
            entry: Some(CachedAccount {
                account: None,
                slot: 11,
                version: 0,
                stream: false,
            }),
        });
        assert_eq!(
            lane.cache
                .get(&key)
                .and_then(|entry| entry.account.as_ref())
                .map(|account| account.lamports),
            Some(11)
        );
    }

    #[tokio::test]
    async fn snapshots_retry_after_failure_without_duplicate_calls() {
        let mut lane = lane();
        let (commands, mut receiver) = mpsc::channel(256);
        lane.commands = commands;
        lane.inner = Arc::new(SolanaRpcClient::new_mock("fails".into()));
        let key = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([key]));
        lane.set_session(1);
        lane.expire_dynamic();
        lane.start_snapshot(key);
        let failed = receiver.recv().await.unwrap();
        assert!(matches!(&failed, Command::Snapshot { entry: None, .. }));
        assert!(receiver.try_recv().is_err());
        assert!(lane.snapshots.contains(&key));
        lane.handle(failed);
        assert!(!lane.snapshots.contains(&key));
        lane.inner = Arc::new(SolanaRpcClient::new_mock("succeeds".into()));
        lane.expire_dynamic();
        assert!(lane.snapshots.contains(&key));
        lane.handle(receiver.recv().await.unwrap());
        assert!(!lane.snapshots.contains(&key));
        assert!(lane.cache.get(&key).unwrap().account.is_none());
    }

    #[tokio::test]
    async fn multiple_read_waits_for_every_key_and_preserves_duplicates() {
        let mut lane = lane();
        let first = Pubkey::new_unique();
        let second = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([first, second]));
        lane.set_session(1);
        let account = Account {
            lamports: 42,
            ..Default::default()
        };
        lane.write_rpc(first, Some(account.clone()), 12);
        let (ready, _) = oneshot::channel();
        let (result, mut response) = oneshot::channel();
        lane.read(vec![first, second, first], ready, result);
        assert!(matches!(
            response.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        lane.write_rpc(second, None, 7);
        let values = response.await.unwrap();
        assert_eq!(values.len(), 3);
        assert_eq!(values[0].account, Some(account.clone()));
        assert!(values[1].account.is_none());
        assert_eq!(values[2].account, Some(account));
        let (ready, _) = oneshot::channel();
        let (result, mut response) = oneshot::channel();
        lane.read(vec![second], ready, result);
        assert!(response.try_recv().unwrap()[0].account.is_none());
    }

    #[tokio::test]
    async fn removing_pinned_keeps_active_temporary_subscription() {
        let mut lane = lane();
        let key = Pubkey::new_unique();
        lane.set_pinned(HashSet::from([key]));
        lane.dynamic
            .insert(key, Instant::now() + std::time::Duration::from_secs(60));
        lane.set_session(1);
        lane.write_rpc(key, None, 1);
        lane.set_pinned(HashSet::new());
        assert!(lane.cache.get(&key).is_some());
        assert!(lane.desired.borrow().keys.contains(&key));
    }

    #[test]
    fn expired_or_unsubscribed_accounts_reject_all_writes() {
        let mut lane = lane();
        let key = Pubkey::new_unique();
        lane.dynamic
            .insert(key, Instant::now() - std::time::Duration::from_secs(1));
        lane.write_rpc(key, None, 1);
        lane.stream(StreamAccount {
            key,
            account: Account::default(),
            slot: 2,
            version: 1,
        });
        lane.snapshots.insert(key);
        lane.handle(Command::Snapshot {
            key,
            entry: Some(CachedAccount {
                account: None,
                slot: 3,
                version: 0,
                stream: false,
            }),
        });
        assert!(lane.cache.get(&key).is_none());
        assert!(!lane.snapshots.contains(&key));
    }
}
