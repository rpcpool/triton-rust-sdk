use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex as ConfigMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use solana_client::nonblocking::rpc_client::RpcClient as SolanaRpcClient;
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use super::{
    cache::CachedAccount,
    gpa::GpaKey,
    gpa_lane::{self, Extras, GpaCommand, GpaReply},
    lane::{self, Command},
};
use crate::{
    config::AccountSyncConfig,
    error::AccountSyncError,
    stats::{AccountStats, CacheStats, GpaStats},
};

/// A started lane: its command sender, its latest published stats `S`, and its task.
struct LaneHandle<C, S> {
    commands: mpsc::Sender<C>,
    stats: watch::Receiver<S>,
    task: JoinHandle<()>,
}

/// What a lane's `spawn` returns.
type Spawned<C, S> = (mpsc::Sender<C>, watch::Receiver<S>, JoinHandle<()>);

type Lanes<C, S> = Mutex<HashMap<CommitmentConfig, LaneHandle<C, S>>>;

pub(crate) struct AccountSyncRuntime {
    config: ConfigMutex<AccountSyncConfig>,
    inner: Arc<SolanaRpcClient>,
    lanes: Lanes<Command, AccountStats>,
    gpa_lanes: Lanes<GpaCommand, GpaStats>,
    cancel: CancellationToken,
    closed: AtomicBool,
}

pub(crate) struct PreparedRead {
    pub buffered: oneshot::Receiver<Vec<CachedAccount>>,
    pub commands: mpsc::Sender<Command>,
}

impl AccountSyncRuntime {
    pub fn new(config: AccountSyncConfig, inner: Arc<SolanaRpcClient>) -> Self {
        Self {
            config: ConfigMutex::new(config),
            inner,
            lanes: Mutex::new(HashMap::new()),
            gpa_lanes: Mutex::new(HashMap::new()),
            cancel: CancellationToken::new(),
            closed: AtomicBool::new(false),
        }
    }

    pub fn config(&self) -> AccountSyncConfig {
        self.config
            .lock()
            .expect("account-sync config poisoned")
            .clone()
    }

    pub fn cache_miss_wait(&self) -> Duration {
        self.config
            .lock()
            .expect("account-sync config poisoned")
            .cache_miss_wait
    }

    pub async fn prepare(
        &self,
        commitment: CommitmentConfig,
        keys: Vec<Pubkey>,
    ) -> Result<PreparedRead, AccountSyncError> {
        let commands = self.lane(commitment).await?;
        let (ready_tx, ready_rx) = oneshot::channel();
        let (result_tx, result_rx) = oneshot::channel();
        tokio::select! {
            _ = self.cancel.cancelled() => return Err(AccountSyncError::Closed),
            result = commands.send(Command::Read { keys, ready: ready_tx, result: result_tx }) => result.map_err(|_| AccountSyncError::ChannelClosed)?,
        }
        ready_rx
            .await
            .map_err(|_| AccountSyncError::ChannelClosed)?;
        Ok(PreparedRead {
            buffered: result_rx,
            commands,
        })
    }

    pub fn gpa_enabled(&self) -> bool {
        self.config
            .lock()
            .expect("account-sync config poisoned")
            .gpa
            .is_some()
    }

    /// Asks the gPA lane how to serve a program query. Before the lane's first stream session,
    /// waits up to `cache_miss_wait` for it.
    ///
    /// # Arguments
    /// * `commitment` - selects the gPA lane, which starts on first use.
    /// * `key` - the program query.
    ///
    /// # Returns
    /// The lane's reply and its command sender, for `GpaCommand::Loaded`.
    ///
    /// # Errors
    /// When the runtime is closed or the lane stopped.
    pub async fn gpa_read(
        &self,
        commitment: CommitmentConfig,
        key: GpaKey,
    ) -> Result<(GpaReply, mpsc::Sender<GpaCommand>), AccountSyncError> {
        let commands = self.gpa_lane(commitment).await?;
        let (reply, reply_rx) = oneshot::channel();
        tokio::select! {
            _ = self.cancel.cancelled() => return Err(AccountSyncError::Closed),
            result = commands.send(GpaCommand::Read { key, reply }) => result.map_err(|_| AccountSyncError::ChannelClosed)?,
        }
        let reply = tokio::time::timeout(self.cache_miss_wait(), reply_rx)
            .await
            .map_err(|_| AccountSyncError::ChannelClosed)?
            .map_err(|_| AccountSyncError::ChannelClosed)?;
        Ok((reply, commands))
    }

    /// Merges RPC-read mints or Clock into the gPA lane and returns the lane's values.
    ///
    /// # Arguments
    /// * `commitment` - selects the gPA lane.
    /// * `keys` - the mints and Clock to return.
    /// * `seeds` - accounts read from RPC at `slot`. Empty for a plain lookup.
    /// * `slot` - the context slot of `seeds`.
    ///
    /// # Returns
    /// The values the lane holds for `keys`. Keys it does not hold are left out.
    ///
    /// # Errors
    /// When the runtime is closed or the lane stopped.
    pub async fn gpa_extras(
        &self,
        commitment: CommitmentConfig,
        keys: Vec<Pubkey>,
        seeds: Extras,
        slot: u64,
    ) -> Result<Extras, AccountSyncError> {
        let commands = self.gpa_lane(commitment).await?;
        let (reply, reply_rx) = oneshot::channel();
        let command = GpaCommand::Extras {
            keys,
            seeds,
            slot,
            reply,
        };
        tokio::select! {
            _ = self.cancel.cancelled() => return Err(AccountSyncError::Closed),
            result = commands.send(command) => result.map_err(|_| AccountSyncError::ChannelClosed)?,
        }
        reply_rx.await.map_err(|_| AccountSyncError::ChannelClosed)
    }

    async fn gpa_lane(
        &self,
        commitment: CommitmentConfig,
    ) -> Result<mpsc::Sender<GpaCommand>, AccountSyncError> {
        self.get_or_spawn(&self.gpa_lanes, commitment, |config, cancel| {
            gpa_lane::spawn(config, commitment, self.inner.clone(), cancel)
        })
        .await
    }

    async fn lane(
        &self,
        commitment: CommitmentConfig,
    ) -> Result<mpsc::Sender<Command>, AccountSyncError> {
        self.get_or_spawn(&self.lanes, commitment, |config, cancel| {
            lane::spawn(config, commitment, self.inner.clone(), cancel)
        })
        .await
    }

    async fn get_or_spawn<C, S>(
        &self,
        lanes: &Lanes<C, S>,
        commitment: CommitmentConfig,
        spawn: impl FnOnce(AccountSyncConfig, CancellationToken) -> Spawned<C, S>,
    ) -> Result<mpsc::Sender<C>, AccountSyncError> {
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(AccountSyncError::NoRuntime);
        }
        let mut lanes = lanes.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Err(AccountSyncError::Closed);
        }
        if let Some(lane) = lanes.get(&commitment) {
            return Ok(lane.commands.clone());
        }
        let (commands, stats, task) = spawn(self.config(), self.cancel.child_token());
        lanes.insert(
            commitment,
            LaneHandle {
                commands: commands.clone(),
                stats,
                task,
            },
        );
        Ok(commands)
    }

    pub async fn add_accounts(
        &self,
        keys: impl IntoIterator<Item = Pubkey>,
    ) -> Result<(), AccountSyncError> {
        self.change_pinned(|pinned| pinned.extend(keys)).await
    }

    pub async fn remove_accounts(
        &self,
        keys: impl IntoIterator<Item = Pubkey>,
    ) -> Result<(), AccountSyncError> {
        self.change_pinned(|pinned| {
            for key in keys {
                pinned.remove(&key);
            }
        })
        .await
    }

    pub async fn replace_accounts(
        &self,
        keys: impl IntoIterator<Item = Pubkey>,
    ) -> Result<(), AccountSyncError> {
        self.change_pinned(|pinned| *pinned = keys.into_iter().collect())
            .await
    }

    async fn change_pinned(
        &self,
        change: impl FnOnce(&mut HashSet<Pubkey>),
    ) -> Result<(), AccountSyncError> {
        let lanes = self.lanes.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Err(AccountSyncError::Closed);
        }
        let keys = {
            let mut config = self.config.lock().expect("account-sync config poisoned");
            change(&mut config.pinned_accounts);
            config.pinned_accounts.clone()
        };
        for lane in lanes.values() {
            tokio::select! {
                _ = self.cancel.cancelled() => return Err(AccountSyncError::Closed),
                result = lane.commands.send(Command::Pinned(keys.clone())) => result.map_err(|_| AccountSyncError::ChannelClosed)?,
            }
        }
        Ok(())
    }

    /// Copies the latest stats each started lane published. Sends no command to a lane.
    ///
    /// # Returns
    /// One entry per started lane and kind, ordered by commitment level.
    ///
    /// # Errors
    /// [`AccountSyncError::Closed`] after [`Self::close`].
    pub async fn cache_stats(&self) -> Result<CacheStats, AccountSyncError> {
        let mut accounts = latest_stats(&self.lanes, |stats: &mut AccountStats, queued| {
            stats.queued_commands = queued;
        })
        .await;
        let mut gpa = latest_stats(&self.gpa_lanes, |stats: &mut GpaStats, queued| {
            stats.queued_commands = queued;
        })
        .await;
        if self.closed.load(Ordering::Acquire) {
            return Err(AccountSyncError::Closed);
        }
        accounts.sort_by_key(|stats| level(stats.commitment));
        gpa.sort_by_key(|stats| level(stats.commitment));
        Ok(CacheStats { accounts, gpa })
    }

    pub async fn close(&self) -> Result<(), AccountSyncError> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.cancel.cancel();
        let mut tasks: Vec<_> = self
            .lanes
            .lock()
            .await
            .drain()
            .map(|(_, lane)| lane.task)
            .collect();
        let mut gpa_lanes = self.gpa_lanes.lock().await;
        tasks.extend(gpa_lanes.drain().map(|(_, lane)| lane.task));
        drop(gpa_lanes);
        let timeout = self.config().close_timeout;
        tokio::time::timeout(timeout, join_tasks(tasks))
            .await
            .map_err(|_| AccountSyncError::CloseTimeout)?
    }
}

/// Waits for every lane task to end.
///
/// # Arguments
/// * `tasks` - the lane tasks, already cancelled.
///
/// # Returns
/// `Ok(())` when every task ended normally.
///
/// # Errors
/// [`AccountSyncError::TaskJoin`] for the first task that panicked.
async fn join_tasks(tasks: Vec<JoinHandle<()>>) -> Result<(), AccountSyncError> {
    let mut result = Ok(());
    for task in tasks {
        let joined = task.await.map_err(AccountSyncError::from);
        result = result.and(joined);
    }
    result
}

/// Copies each lane's latest stats and sets its queue depth from the lane's command sender.
///
/// # Arguments
/// * `lanes` - the started lanes of one kind. The lock is held only while copying.
/// * `set_queued` - stores the number of commands waiting in a lane's channel.
///
/// # Returns
/// One stats value per lane, in no fixed order.
async fn latest_stats<C, S: Clone>(lanes: &Lanes<C, S>, set_queued: fn(&mut S, usize)) -> Vec<S> {
    let lanes = lanes.lock().await;
    lanes
        .values()
        .map(|lane| {
            let mut stats = lane.stats.borrow().clone();
            set_queued(
                &mut stats,
                lane.commands.max_capacity() - lane.commands.capacity(),
            );
            stats
        })
        .collect()
}

/// Ranks a commitment from processed (lowest) to finalized (highest).
///
/// # Arguments
/// * `commitment` - the commitment to rank.
///
/// # Returns
/// The position of the commitment level in that order.
fn level(commitment: CommitmentConfig) -> u8 {
    commitment.commitment as u8
}

impl Drop for AccountSyncRuntime {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use tokio_stream::{Stream, StreamExt, wrappers::TcpListenerStream};
    use yellowstone_account_sync_proto::{
        account_sync::yellowstone_account_sync_grpc_service_server::{
            YellowstoneAccountSyncGrpcService, YellowstoneAccountSyncGrpcServiceServer,
        },
        geyser::{self, subscribe_update::UpdateOneof},
    };

    use super::*;

    type Updates =
        Pin<Box<dyn Stream<Item = Result<geyser::SubscribeUpdate, tonic::Status>> + Send>>;

    // Refuses any request with an owner entry. Sends one update per key request, then stays open.
    struct RefusingService {
        requests: mpsc::UnboundedSender<geyser::SubscribeRequest>,
    }

    #[tonic::async_trait]
    impl YellowstoneAccountSyncGrpcService for RefusingService {
        type SubscribeStream = Updates;

        async fn subscribe(
            &self,
            request: tonic::Request<tonic::Streaming<geyser::SubscribeRequest>>,
        ) -> Result<tonic::Response<Updates>, tonic::Status> {
            let mut inbound = request.into_inner();
            let first = inbound.message().await?.unwrap();
            let _ = self.requests.send(first.clone());
            if first.accounts.values().any(|entry| !entry.owner.is_empty()) {
                return Err(tonic::Status::invalid_argument("owner filters refused"));
            }
            tokio::spawn(async move { while let Ok(Some(_)) = inbound.message().await {} });
            let key = first.accounts["accounts"].account[0]
                .parse::<Pubkey>()
                .unwrap();
            let update = geyser::SubscribeUpdate {
                update_oneof: Some(UpdateOneof::Account(geyser::SubscribeUpdateAccount {
                    account: Some(geyser::SubscribeUpdateAccountInfo {
                        pubkey: key.to_bytes().to_vec(),
                        owner: Pubkey::default().to_bytes().to_vec(),
                        lamports: 5,
                        ..Default::default()
                    }),
                    slot: 50,
                    ..Default::default()
                })),
                ..Default::default()
            };
            let updates = tokio_stream::iter([Ok(update)]).chain(tokio_stream::pending());
            Ok(tonic::Response::new(Box::pin(updates)))
        }
    }

    #[tokio::test]
    async fn gpa_refusal_leaves_account_lane_and_cache_alone() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (requests_tx, mut requests) = mpsc::unbounded_channel();
        let service = RefusingService {
            requests: requests_tx,
        };
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(YellowstoneAccountSyncGrpcServiceServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let key = Pubkey::new_unique();
        let config = AccountSyncConfig {
            endpoint: format!("{address}"),
            pinned_accounts: HashSet::from([key]),
            gpa: Some(Default::default()),
            ..Default::default()
        };
        let inner = Arc::new(SolanaRpcClient::new_mock("succeeds".into()));
        let runtime = AccountSyncRuntime::new(config, inner);
        let commitment = CommitmentConfig::confirmed();
        let first = runtime.prepare(commitment, vec![key]).await.unwrap();
        first.buffered.await.unwrap();
        let account_request = requests.recv().await.unwrap();
        assert_eq!(account_request.accounts.len(), 1);
        assert!(account_request.accounts["accounts"].owner.is_empty());

        let gpa_key = GpaKey::new(Pubkey::new_unique(), &[]).unwrap();
        let (reply, _) = runtime.gpa_read(commitment, gpa_key).await.unwrap();
        assert!(matches!(reply, GpaReply::Rpc));
        // The gPA stream carries only the owner filter, never the pinned account.
        let gpa_request = requests.recv().await.unwrap();
        assert!(gpa_request.accounts.contains_key("gpa_0"));
        let gpa_keys = gpa_request
            .accounts
            .get("accounts")
            .map(|entry| entry.account.clone())
            .unwrap_or_default();
        assert!(!gpa_keys.contains(&key.to_string()));

        let mut again = runtime.prepare(commitment, vec![key]).await.unwrap();
        assert!(again.buffered.try_recv().is_ok());
        assert!(requests.try_recv().is_err());
        runtime.close().await.unwrap();
        server.abort();
    }

    // A local port with nothing listening: every connect is refused at once.
    fn refused_endpoint() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{address}")
    }

    fn gpa_runtime(config: AccountSyncConfig) -> AccountSyncRuntime {
        let config = AccountSyncConfig {
            gpa: Some(Default::default()),
            ..config
        };
        AccountSyncRuntime::new(
            config,
            Arc::new(SolanaRpcClient::new_mock("succeeds".into())),
        )
    }

    // The first read may wait for one connect attempt; the read after it must not wait at all.
    async fn assert_reads_go_to_rpc_without_waiting(runtime: &AccountSyncRuntime) {
        let commitment = CommitmentConfig::confirmed();
        let first = runtime.gpa_read(commitment, GpaKey::new(Pubkey::new_unique(), &[]).unwrap());
        let (reply, _) = tokio::time::timeout(Duration::from_secs(2), first)
            .await
            .expect("first read waited for a connect that had already failed")
            .unwrap();
        assert!(matches!(reply, GpaReply::Rpc), "first read goes to RPC");
        let started = std::time::Instant::now();
        let key = GpaKey::new(Pubkey::new_unique(), &[]).unwrap();
        let (reply, _) = runtime.gpa_read(commitment, key).await.unwrap();
        assert!(matches!(reply, GpaReply::Rpc), "later reads go to RPC");
        assert!(started.elapsed() < Duration::from_millis(200));
    }

    #[tokio::test]
    async fn refused_connect_sends_gpa_reads_to_rpc_without_waiting() {
        let runtime = gpa_runtime(AccountSyncConfig {
            endpoint: refused_endpoint(),
            ..Default::default()
        });
        assert_reads_go_to_rpc_without_waiting(&runtime).await;
        runtime.close().await.unwrap();
    }

    // The listener is kept open and never accepts, so the TCP connect succeeds and gRPC never answers.
    #[tokio::test]
    async fn silent_server_sends_gpa_reads_to_rpc_after_the_connect_timeout() {
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let runtime = gpa_runtime(AccountSyncConfig {
            endpoint: format!("http://{}", silent.local_addr().unwrap()),
            connect_timeout: Duration::from_millis(200),
            ..Default::default()
        });
        assert_reads_go_to_rpc_without_waiting(&runtime).await;
        runtime.close().await.unwrap();
        drop(silent);
    }

    // A panicked lane must not stop close from waiting for the lanes after it.
    #[tokio::test]
    async fn join_tasks_waits_for_every_task_after_a_panic() {
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = finished.clone();
        let tasks = vec![
            tokio::spawn(async { panic!("lane panicked") }),
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                flag.store(true, Ordering::Release);
            }),
        ];
        let result = join_tasks(tasks).await;
        assert!(matches!(result, Err(AccountSyncError::TaskJoin(_))));
        assert!(
            finished.load(Ordering::Acquire),
            "close returned before every lane ended"
        );
    }

    #[tokio::test]
    async fn failed_connects_are_counted_in_cache_stats() {
        let commitment = CommitmentConfig::confirmed();
        let runtime = gpa_runtime(AccountSyncConfig {
            endpoint: refused_endpoint(),
            pinned_accounts: HashSet::from([Pubkey::new_unique()]),
            cache_stats_interval_ms: 10,
            cache_miss_wait: Duration::from_millis(100),
            ..Default::default()
        });
        runtime.lane(commitment).await.unwrap();
        let key = GpaKey::new(Pubkey::new_unique(), &[]).unwrap();
        let _ = runtime.gpa_read(commitment, key).await;
        let counted = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = runtime.cache_stats().await.unwrap();
                if stats.accounts[0].stream_errors >= 1 && stats.gpa[0].stream_errors >= 1 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        let stats = runtime.cache_stats().await.unwrap();
        runtime.close().await.unwrap();
        counted.unwrap_or_else(|_| panic!("failed connects not counted: {stats:?}"));
    }

    #[tokio::test]
    async fn cache_stats_lists_started_lanes_by_commitment_until_close() {
        let config = AccountSyncConfig {
            endpoint: "http://127.0.0.1:1".into(),
            gpa: Some(Default::default()),
            ..Default::default()
        };
        let inner = Arc::new(SolanaRpcClient::new_mock("succeeds".into()));
        let runtime = AccountSyncRuntime::new(config, inner);
        assert_eq!(runtime.cache_stats().await.unwrap(), CacheStats::default());

        let (finalized, processed) = (CommitmentConfig::finalized(), CommitmentConfig::processed());
        let all = [processed, CommitmentConfig::confirmed(), finalized];
        // Start in reverse order, so a missing sort fails in most runs.
        for commitment in all.iter().rev() {
            runtime.lane(*commitment).await.unwrap();
        }
        runtime.gpa_lane(finalized).await.unwrap();
        let stats = runtime.cache_stats().await.unwrap();
        let commitments: Vec<_> = stats.accounts.iter().map(|lane| lane.commitment).collect();
        assert_eq!(commitments, all);
        assert_eq!(stats.gpa.len(), 1);
        assert_eq!(stats.gpa[0].commitment, finalized);

        runtime.close().await.unwrap();
        assert!(matches!(
            runtime.cache_stats().await,
            Err(AccountSyncError::Closed)
        ));
    }

    #[tokio::test]
    async fn latest_stats_counts_commands_waiting_in_the_channel() {
        let (commands, _receiver) = mpsc::channel(8);
        commands.send(()).await.unwrap();
        commands.send(()).await.unwrap();
        let lane = LaneHandle {
            commands,
            stats: watch::channel(GpaStats::default()).1,
            task: tokio::spawn(async {}),
        };
        let lanes: Lanes<(), GpaStats> =
            Mutex::new(HashMap::from([(CommitmentConfig::confirmed(), lane)]));
        let stats = latest_stats(&lanes, |stats, queued| stats.queued_commands = queued).await;
        assert_eq!(stats[0].queued_commands, 2);
    }

    #[tokio::test]
    async fn close_before_start_is_idempotent() {
        let config = AccountSyncConfig {
            endpoint: "http://localhost:10000".into(),
            ..Default::default()
        };
        let inner = Arc::new(SolanaRpcClient::new_mock("succeeds".into()));
        let runtime = AccountSyncRuntime::new(config, inner);
        assert!(runtime.close().await.is_ok());
        assert!(runtime.close().await.is_ok());
        assert!(matches!(
            runtime.add_accounts([Pubkey::new_unique()]).await,
            Err(AccountSyncError::Closed)
        ));
    }
}
