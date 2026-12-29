use std::{
    collections::{BTreeSet, HashSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use prost::Message;

use solana_account::Account;
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use solana_pubkey::Pubkey;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, interval_at, sleep},
};
use tokio_util::sync::CancellationToken;
use tonic::{
    metadata::{Ascii, MetadataValue},
    transport::Channel,
};
use yellowstone_account_sync_proto::{
    account_sync::yellowstone_account_sync_grpc_service_client::YellowstoneAccountSyncGrpcServiceClient,
    geyser::{
        self, subscribe_request_filter_accounts_filter::Filter,
        subscribe_request_filter_accounts_filter_memcmp::Data, subscribe_update::UpdateOneof,
    },
};

use super::{
    endpoint::GrpcEndpoint,
    gpa::{GpaFilter, GpaKey},
};
use crate::{config::AccountSyncConfig, error::AccountSyncError};

/// How long a replay stream stays open after a first load.
const REPLAY_WINDOW: Duration = Duration::from_secs(3);

pub(crate) struct StreamAccount {
    pub key: Pubkey,
    pub account: Account,
    pub slot: u64,
    pub version: u64,
}

/// What the stream tells its lane. Session 0 means the stream ended.
pub(crate) enum Event {
    Session(u64),
    Stream {
        session: u64,
        account: StreamAccount,
    },
    /// The stream ended because the server refused the request.
    Refused,
}

/// What the stream subscribes to: account keys and program queries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Desired {
    pub keys: HashSet<Pubkey>,
    pub owners: BTreeSet<GpaKey>,
}

impl Desired {
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.owners.is_empty()
    }
}

/// Keeps one subscribe stream open while `desired` is not empty, and reconnects with backoff.
///
/// # Arguments
/// * `config` - the account-sync settings.
/// * `commitment` - the lane's commitment.
/// * `desired` - what the stream subscribes to.
/// * `commands` - the lane's command sender.
/// * `errors` - counts stream attempts that ended with an error.
/// * `cancel` - stops the transport.
///
/// # Panics
/// When a subscribe request encodes above `config.max_subscribe_request_bytes`.
pub(super) async fn run<C: From<Event>>(
    config: AccountSyncConfig,
    commitment: CommitmentConfig,
    mut desired: watch::Receiver<Desired>,
    commands: mpsc::Sender<C>,
    errors: Arc<AtomicU64>,
    cancel: CancellationToken,
) {
    let mut delay = config.reconnect_min_delay;
    let mut session = 0;
    loop {
        if cancel.is_cancelled() {
            return;
        }
        if desired.borrow().is_empty() {
            tokio::select! {
                _ = cancel.cancelled() => return,
                result = desired.changed() => if result.is_err() { return; },
            }
            continue;
        }
        session += 1;
        let started = tokio::time::Instant::now();
        let result = tokio::select! {
            _ = cancel.cancelled() => return,
            result = stream_once(&config, commitment, session, &mut desired, &commands, &cancel) => result,
        };
        if let Err(err) = &result {
            errors.fetch_add(1, Ordering::Relaxed);
            // Debug, as Display leaves out the cause. The token never reaches the endpoint URI.
            log::warn!(
                "account-sync {:?} stream failed: {err:?}",
                commitment.commitment
            );
        }
        let ended = if is_refused(&result) {
            Event::Refused
        } else {
            Event::Session(0)
        };
        if commands.send(ended.into()).await.is_err() {
            return;
        }
        if started.elapsed() >= config.reconnect_max_delay {
            delay = config.reconnect_min_delay;
        }
        if result.is_ok() {
            delay = config.reconnect_min_delay;
            continue;
        }
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = sleep(delay) => {},
        }
        delay = delay.saturating_mul(2).min(config.reconnect_max_delay);
    }
}

/// Runs a lane until it ends, then stops its transport task.
///
/// # Arguments
/// * `lane` - the lane's run future.
/// * `transport` - the task that runs [`run`] for the lane.
///
/// # Panics
/// When the transport task panics, so a lane never serves a stream that stopped for good.
pub(super) async fn supervise(lane: impl Future<Output = ()>, mut transport: JoinHandle<()>) {
    tokio::pin!(lane);
    tokio::select! {
        _ = &mut lane => {}
        joined = &mut transport => {
            if let Err(err) = joined && err.is_panic() {
                std::panic::resume_unwind(err.into_panic());
            }
            return lane.await;
        }
    }
    transport.abort();
    let _ = transport.await;
}

/// Streams the account updates of one query from `from_slot` on, for [`REPLAY_WINDOW`].
///
/// The stream sends one request, with `from_slot`, and nothing more. It ignores every error,
/// so it never ends the lane's main session or turns caching off.
///
/// # Arguments
/// * `client` - the lane's [`ReplayClient`], whose one connection carries every replay.
/// * `commitment` - the lane's commitment.
/// * `wanted` - the query's owner filter and the keys its load returned.
/// * `from_slot` - the slot the server replays from.
/// * `wrap` - turns each account update into a lane command.
/// * `commands` - the lane's command sender.
/// * `cancel` - stops the replay.
///
/// # Panics
/// When the request encodes above the client's `max_subscribe_request_bytes`.
pub(super) async fn replay<C>(
    client: ReplayClient,
    commitment: CommitmentConfig,
    wanted: Desired,
    from_slot: u64,
    wrap: impl Fn(StreamAccount) -> C,
    commands: mpsc::Sender<C>,
    cancel: CancellationToken,
) {
    let mut request = make_request(&wanted, commitment);
    request.from_slot = Some(from_slot);
    check_request_size(&request, client.max_request_bytes);
    let window = tokio::time::timeout(
        REPLAY_WINDOW,
        forward_replay(client, request, &wrap, &commands),
    );
    tokio::select! {
        _ = cancel.cancelled() => {}
        _ = window => {}
    }
}

// The request sender stays open until the replay ends, so the server keeps the stream.
async fn forward_replay<C>(
    client: ReplayClient,
    request: geyser::SubscribeRequest,
    wrap: &impl Fn(StreamAccount) -> C,
    commands: &mpsc::Sender<C>,
) -> Result<(), AccountSyncError> {
    let (_requests, mut stream) = subscribe(client.client, client.token, request).await?;
    while let Some(update) = stream.message().await? {
        if let Some(account) = decode_account(update) {
            send(commands, wrap(account)).await?;
        }
    }
    Ok(())
}

async fn stream_once<C: From<Event>>(
    config: &AccountSyncConfig,
    commitment: CommitmentConfig,
    session: u64,
    desired: &mut watch::Receiver<Desired>,
    commands: &mpsc::Sender<C>,
    cancel: &CancellationToken,
) -> Result<(), AccountSyncError> {
    let request = make_request(&desired.borrow_and_update(), commitment);
    check_request_size(&request, config.max_subscribe_request_bytes);
    let opening = tokio::time::timeout(config.connect_timeout, open(config, request));
    let (requests, stream) = tokio::select! {
        _ = cancel.cancelled() => return Ok(()),
        result = opening => result.map_err(|_| tonic::Status::deadline_exceeded("account-sync connect timed out"))??,
    };
    commands
        .send(Event::Session(session).into())
        .await
        .map_err(|_| AccountSyncError::ChannelClosed)?;
    tokio::select! {
        _ = cancel.cancelled() => Ok(()),
        result = drive_stream(config, commitment, session, desired, commands, &requests, stream) => result,
    }
}

type Client = YellowstoneAccountSyncGrpcServiceClient<Channel>;
type Token = Option<MetadataValue<Ascii>>;
type Opened = (
    mpsc::Sender<geyser::SubscribeRequest>,
    tonic::Streaming<geyser::SubscribeUpdate>,
);

/// One lane's client for replays. Its channel connects on first use, and every clone shares it.
#[derive(Clone)]
pub(crate) struct ReplayClient {
    client: Client,
    token: Token,
    max_request_bytes: usize,
}

impl ReplayClient {
    /// Builds the client without connecting.
    ///
    /// # Arguments
    /// * `config` - the account-sync settings.
    ///
    /// # Errors
    /// A bad endpoint.
    pub(super) fn new(config: &AccountSyncConfig) -> Result<Self, AccountSyncError> {
        let parsed = configured_endpoint(config)?;
        Ok(Self {
            client: make_client(parsed.endpoint.connect_lazy(), config),
            token: parsed.token,
            max_request_bytes: config.max_subscribe_request_bytes,
        })
    }
}

// Parses the endpoint and applies the connection settings.
fn configured_endpoint(config: &AccountSyncConfig) -> Result<GrpcEndpoint, AccountSyncError> {
    let mut parsed = GrpcEndpoint::parse(&config.endpoint)?;
    parsed.endpoint = parsed
        .endpoint
        .connect_timeout(config.connect_timeout)
        .initial_connection_window_size(config.http2_window_size)
        .initial_stream_window_size(config.http2_window_size)
        .http2_keep_alive_interval(config.keepalive_interval)
        .keep_alive_timeout(config.keepalive_timeout)
        .keep_alive_while_idle(config.keepalive_while_idle);
    Ok(parsed)
}

fn make_client(channel: Channel, config: &AccountSyncConfig) -> Client {
    YellowstoneAccountSyncGrpcServiceClient::new(channel)
        .max_decoding_message_size(config.max_decoded_message_size)
        .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
        .accept_compressed(tonic::codec::CompressionEncoding::Zstd)
}

/// Connects and opens a subscribe stream whose first request is `first`.
///
/// # Arguments
/// * `config` - the account-sync settings.
/// * `first` - the first request of the stream.
///
/// # Returns
/// The sender of later requests, and the stream of updates.
///
/// # Errors
/// A bad endpoint, a failed connection, or the server's refusal of the stream.
async fn open(
    config: &AccountSyncConfig,
    first: geyser::SubscribeRequest,
) -> Result<Opened, AccountSyncError> {
    let parsed = configured_endpoint(config)?;
    let channel = parsed.endpoint.connect().await?;
    subscribe(make_client(channel, config), parsed.token, first).await
}

/// Opens a subscribe stream on `client` whose first request is `first`.
///
/// # Arguments
/// * `client` - the client whose channel carries the stream.
/// * `token` - the `x-token` to send, if any.
/// * `first` - the first request of the stream.
///
/// # Returns
/// The sender of later requests, and the stream of updates.
///
/// # Errors
/// A failed connection, or the server's refusal of the stream.
async fn subscribe(
    mut client: Client,
    token: Token,
    first: geyser::SubscribeRequest,
) -> Result<Opened, AccountSyncError> {
    let (requests, request_rx) = mpsc::channel(8);
    send(&requests, first).await?;
    let mut request = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(request_rx));
    if let Some(token) = token {
        request.metadata_mut().insert("x-token", token);
    }
    let response = client.subscribe(request).await?;
    Ok((requests, response.into_inner()))
}

async fn drive_stream<C: From<Event>>(
    config: &AccountSyncConfig,
    commitment: CommitmentConfig,
    session: u64,
    desired: &mut watch::Receiver<Desired>,
    commands: &mpsc::Sender<C>,
    requests: &mpsc::Sender<geyser::SubscribeRequest>,
    mut stream: tonic::Streaming<geyser::SubscribeUpdate>,
) -> Result<(), AccountSyncError> {
    let period = config.keepalive_interval;
    let mut ping = interval_at(Instant::now() + period, period);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut ping_id: i32 = 0;
    loop {
        tokio::select! {
            changed = desired.changed() => {
                if changed.is_err() || !send_desired(desired, commitment, config.max_subscribe_request_bytes, requests).await? {
                    return Ok(());
                }
            }
            _ = ping.tick() => {
                ping_id = ping_id.wrapping_add(1);
                send(requests, make_ping(ping_id)).await?;
            }
            update = stream.message() => {
                let Some(update) = update? else { return Err(tonic::Status::unavailable("account-sync stream ended").into()); };
                if let Some(account) = decode_account(update) {
                    commands.send(Event::Stream { session, account }.into()).await.map_err(|_| AccountSyncError::ChannelClosed)?;
                }
            }
        }
    }
}

// Sends the full key set on the open stream. Returns false when the set is empty.
async fn send_desired(
    desired: &mut watch::Receiver<Desired>,
    commitment: CommitmentConfig,
    max_request_bytes: usize,
    requests: &mpsc::Sender<geyser::SubscribeRequest>,
) -> Result<bool, AccountSyncError> {
    let request = {
        let wanted = desired.borrow_and_update();
        if wanted.is_empty() {
            return Ok(false);
        }
        make_request(&wanted, commitment)
    };
    check_request_size(&request, max_request_bytes);
    send(requests, request).await?;
    Ok(true)
}

// The server refuses a larger request and ends the stream, so the SDK stops before sending it.
fn check_request_size(request: &geyser::SubscribeRequest, limit: usize) {
    let size = request.encoded_len();
    assert!(
        size <= limit,
        "account-sync subscribe request is {size} bytes, above max_subscribe_request_bytes ({limit}); subscribe to fewer keys or owners"
    );
}

async fn send<T>(sender: &mpsc::Sender<T>, value: T) -> Result<(), AccountSyncError> {
    sender
        .send(value)
        .await
        .map_err(|_| AccountSyncError::ChannelClosed)
}

fn make_ping(id: i32) -> geyser::SubscribeRequest {
    geyser::SubscribeRequest {
        ping: Some(geyser::SubscribeRequestPing { id }),
        ..Default::default()
    }
}

// An entry with no account and no owner matches every account, so empty key sets are left out.
fn make_request(desired: &Desired, commitment: CommitmentConfig) -> geyser::SubscribeRequest {
    let mut request = geyser::SubscribeRequest::default();
    if !desired.keys.is_empty() {
        let accounts = geyser::SubscribeRequestFilterAccounts {
            account: desired.keys.iter().map(ToString::to_string).collect(),
            ..Default::default()
        };
        request.accounts.insert("accounts".into(), accounts);
    }
    for (index, owner) in desired.owners.iter().enumerate() {
        request
            .accounts
            .insert(format!("gpa_{index}"), owner_entry(owner));
    }
    request.commitment = Some(match commitment.commitment {
        CommitmentLevel::Processed => geyser::CommitmentLevel::Processed as i32,
        CommitmentLevel::Confirmed => geyser::CommitmentLevel::Confirmed as i32,
        CommitmentLevel::Finalized => geyser::CommitmentLevel::Finalized as i32,
    });
    request
}

// The server sends the writes that make an account leave the query, so filters go as asked.
fn owner_entry(key: &GpaKey) -> geyser::SubscribeRequestFilterAccounts {
    geyser::SubscribeRequestFilterAccounts {
        owner: vec![key.program.to_string()],
        filters: key.filters.iter().map(owner_filter).collect(),
        ..Default::default()
    }
}

fn owner_filter(filter: &GpaFilter) -> geyser::SubscribeRequestFilterAccountsFilter {
    let filter = match filter {
        GpaFilter::DataSize(size) => Filter::Datasize(*size),
        GpaFilter::TokenAccountState => Filter::TokenAccountState(true),
        GpaFilter::Memcmp { offset, bytes } => {
            Filter::Memcmp(geyser::SubscribeRequestFilterAccountsFilterMemcmp {
                offset: *offset as u64,
                data: Some(Data::Bytes(bytes.clone())),
            })
        }
    };
    geyser::SubscribeRequestFilterAccountsFilter {
        filter: Some(filter),
    }
}

fn is_refused(result: &Result<(), AccountSyncError>) -> bool {
    matches!(result, Err(AccountSyncError::Stream(status)) if status.code() == tonic::Code::InvalidArgument)
}

fn decode_account(update: geyser::SubscribeUpdate) -> Option<StreamAccount> {
    let UpdateOneof::Account(update) = update.update_oneof? else {
        return None;
    };
    let info = update.account?;
    let key = Pubkey::try_from(info.pubkey.as_slice()).ok()?;
    let owner = Pubkey::try_from(info.owner.as_slice()).ok()?;
    Some(StreamAccount {
        key,
        account: Account {
            lamports: info.lamports,
            data: info.data,
            owner,
            executable: info.executable,
            rent_epoch: info.rent_epoch,
        },
        slot: update.slot,
        version: info.write_version,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use tokio_stream::wrappers::TcpListenerStream;
    use yellowstone_account_sync_proto::account_sync::yellowstone_account_sync_grpc_service_server::{
        YellowstoneAccountSyncGrpcService, YellowstoneAccountSyncGrpcServiceServer,
    };

    use super::*;

    fn only(keys: HashSet<Pubkey>) -> Desired {
        Desired {
            keys,
            ..Default::default()
        }
    }

    struct TestService {
        received: mpsc::Sender<(tonic::metadata::MetadataMap, geyser::SubscribeRequest)>,
    }

    #[tonic::async_trait]
    impl YellowstoneAccountSyncGrpcService for TestService {
        type SubscribeStream = tokio_stream::Empty<Result<geyser::SubscribeUpdate, tonic::Status>>;

        async fn subscribe(
            &self,
            request: tonic::Request<tonic::Streaming<geyser::SubscribeRequest>>,
        ) -> Result<tonic::Response<Self::SubscribeStream>, tonic::Status> {
            let metadata = request.metadata().clone();
            let first = request.into_inner().message().await?.unwrap();
            self.received.send((metadata, first)).await.unwrap();
            // An empty response stream forces the client to reconnect.
            Ok(tonic::Response::new(tokio_stream::empty()))
        }
    }

    async fn check_subscription_metadata(path: &str, token: Option<&str>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (received_tx, mut received) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(YellowstoneAccountSyncGrpcServiceServer::new(TestService {
                    received: received_tx,
                }))
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    cancel.clone().cancelled_owned(),
                ),
        );
        let config = AccountSyncConfig {
            endpoint: format!("{address}{path}"),
            reconnect_min_delay: Duration::from_millis(1),
            ..Default::default()
        };
        config.validate().unwrap();
        let key = Pubkey::new_from_array([1; 32]);
        let (_desired_tx, desired) = watch::channel(only(HashSet::from([key])));
        let (commands, mut command_rx) = mpsc::channel(8);
        let client = tokio::spawn(run(
            config,
            CommitmentConfig::confirmed(),
            desired,
            commands,
            Arc::default(),
            cancel.clone(),
        ));
        let outcome = tokio::time::timeout(Duration::from_secs(5), async {
            for session in 1..=2 {
                let (metadata, request) = received.recv().await.unwrap();
                assert_eq!(
                    metadata.get("x-token").map(|value| value.to_str().unwrap()),
                    token
                );
                assert_eq!(request.accounts["accounts"].account, [key.to_string()]);
                assert_eq!(request.from_slot, None, "the main stream never replays");
                assert_eq!(
                    request.commitment,
                    Some(geyser::CommitmentLevel::Confirmed as i32)
                );
                assert!(
                    matches!(command_rx.recv().await, Some(Event::Session(id)) if id == session)
                );
                assert!(matches!(command_rx.recv().await, Some(Event::Session(0))));
            }
        })
        .await;
        cancel.cancel();
        client.await.unwrap();
        server.await.unwrap().unwrap();
        outcome.expect("subscription or reconnect timed out");
    }

    #[tokio::test]
    async fn sends_path_token_on_initial_subscription_and_reconnect() {
        check_subscription_metadata(
            "//test%2Ftoken///?ignored=yes#fragment",
            Some("test%2Ftoken"),
        )
        .await;
    }

    #[tokio::test]
    async fn omits_token_on_initial_subscription_and_reconnect_without_path() {
        check_subscription_metadata("/?token=ignored#fragment", None).await;
    }

    type Received = (usize, Option<geyser::SubscribeRequest>);

    // Keeps every stream open and records each request with its stream number.
    // `None` marks the end of a request stream.
    struct OpenService {
        calls: Arc<AtomicUsize>,
        received: mpsc::UnboundedSender<Received>,
    }

    #[tonic::async_trait]
    impl YellowstoneAccountSyncGrpcService for OpenService {
        type SubscribeStream =
            tokio_stream::Pending<Result<geyser::SubscribeUpdate, tonic::Status>>;

        async fn subscribe(
            &self,
            request: tonic::Request<tonic::Streaming<geyser::SubscribeRequest>>,
        ) -> Result<tonic::Response<Self::SubscribeStream>, tonic::Status> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let mut inbound = request.into_inner();
            let received = self.received.clone();
            tokio::spawn(async move {
                while let Ok(Some(message)) = inbound.message().await {
                    let _ = received.send((call, Some(message)));
                }
                let _ = received.send((call, None));
            });
            Ok(tonic::Response::new(tokio_stream::pending()))
        }
    }

    struct Open {
        desired: watch::Sender<Desired>,
        received: mpsc::UnboundedReceiver<Received>,
        commands: mpsc::Receiver<Event>,
        calls: Arc<AtomicUsize>,
        cancel: CancellationToken,
        client: tokio::task::JoinHandle<()>,
        server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    }

    impl Open {
        async fn start(keepalive_interval: Duration, keys: HashSet<Pubkey>) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (received_tx, received) = mpsc::unbounded_channel();
            let calls = Arc::new(AtomicUsize::new(0));
            let cancel = CancellationToken::new();
            let service = OpenService {
                calls: calls.clone(),
                received: received_tx,
            };
            let server = tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(YellowstoneAccountSyncGrpcServiceServer::new(service))
                    .serve_with_incoming_shutdown(
                        TcpListenerStream::new(listener),
                        cancel.clone().cancelled_owned(),
                    ),
            );
            let config = AccountSyncConfig {
                endpoint: format!("{address}"),
                keepalive_interval,
                ..Default::default()
            };
            let (desired, desired_rx) = watch::channel(only(keys));
            let (commands_tx, commands) = mpsc::channel(8);
            let client = tokio::spawn(run(
                config,
                CommitmentConfig::confirmed(),
                desired_rx,
                commands_tx,
                Arc::default(),
                cancel.clone(),
            ));
            Self {
                desired,
                received,
                commands,
                calls,
                cancel,
                client,
                server,
            }
        }

        async fn next(&mut self) -> Received {
            self.received.recv().await.unwrap()
        }

        async fn stop(self) {
            self.cancel.cancel();
            self.client.await.unwrap();
            self.server.await.unwrap().unwrap();
        }
    }

    fn accounts(request: &geyser::SubscribeRequest) -> HashSet<String> {
        request
            .accounts
            .values()
            .flat_map(|filter| filter.account.iter().cloned())
            .collect()
    }

    #[tokio::test]
    async fn account_list_change_reuses_open_stream() {
        let key = Pubkey::new_from_array([1; 32]);
        let other = Pubkey::new_from_array([2; 32]);
        let mut open = Open::start(Duration::from_secs(60), HashSet::from([key])).await;
        let outcome = tokio::time::timeout(Duration::from_secs(5), async {
            let (call, first) = open.next().await;
            assert_eq!(call, 1);
            assert_eq!(accounts(&first.unwrap()), HashSet::from([key.to_string()]));
            assert!(matches!(
                open.commands.recv().await,
                Some(Event::Session(1))
            ));
            open.desired.send_replace(only(HashSet::from([key, other])));
            let (call, next) = open.next().await;
            assert_eq!(call, 1);
            let next = next.unwrap();
            assert_eq!(next.from_slot, None, "a list change never replays");
            assert_eq!(
                accounts(&next),
                HashSet::from([key.to_string(), other.to_string()])
            );
            assert_eq!(open.calls.load(Ordering::SeqCst), 1);
            assert!(open.commands.try_recv().is_err());
        })
        .await;
        open.stop().await;
        outcome.expect("list change timed out");
    }

    #[tokio::test]
    async fn empty_set_closes_stream_without_empty_request() {
        let key = Pubkey::new_from_array([1; 32]);
        let mut open = Open::start(Duration::from_secs(60), HashSet::from([key])).await;
        let outcome = tokio::time::timeout(Duration::from_secs(5), async {
            assert!(open.next().await.1.is_some());
            assert!(matches!(
                open.commands.recv().await,
                Some(Event::Session(1))
            ));
            open.desired.send_replace(Desired::default());
            assert!(matches!(open.next().await, (1, None)));
            assert!(matches!(
                open.commands.recv().await,
                Some(Event::Session(0))
            ));
            assert_eq!(open.calls.load(Ordering::SeqCst), 1);
        })
        .await;
        open.stop().await;
        outcome.expect("stream close timed out");
    }

    #[tokio::test]
    async fn ping_on_quiet_stream_keeps_account_list() {
        let key = Pubkey::new_from_array([1; 32]);
        let mut open = Open::start(Duration::from_millis(50), HashSet::from([key])).await;
        let outcome = tokio::time::timeout(Duration::from_secs(5), async {
            let first = open.next().await.1.unwrap();
            assert_eq!(accounts(&first), HashSet::from([key.to_string()]));
            let (call, ping) = open.next().await;
            let ping = ping.unwrap();
            assert_eq!(call, 1);
            // A ping-only request leaves the server's account list as is.
            assert!(ping.ping.is_some());
            assert!(ping.accounts.is_empty());
            assert_eq!(ping.commitment, None);
            assert_eq!(open.calls.load(Ordering::SeqCst), 1);
        })
        .await;
        open.stop().await;
        outcome.expect("ping timed out");
    }

    // Records each request, `None` at the end of a request stream, and answers with `reply`.
    struct ReplayService {
        received: mpsc::UnboundedSender<Option<geyser::SubscribeRequest>>,
        reply: Result<Vec<geyser::SubscribeUpdate>, tonic::Status>,
    }

    type Updates = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<geyser::SubscribeUpdate, tonic::Status>> + Send>,
    >;

    #[tonic::async_trait]
    impl YellowstoneAccountSyncGrpcService for ReplayService {
        type SubscribeStream = Updates;

        async fn subscribe(
            &self,
            request: tonic::Request<tonic::Streaming<geyser::SubscribeRequest>>,
        ) -> Result<tonic::Response<Self::SubscribeStream>, tonic::Status> {
            let mut inbound = request.into_inner();
            let received = self.received.clone();
            tokio::spawn(async move {
                while let Ok(Some(message)) = inbound.message().await {
                    let _ = received.send(Some(message));
                }
                let _ = received.send(None);
            });
            let updates = self.reply.clone()?.into_iter().map(Ok);
            let stream = tokio_stream::StreamExt::chain(
                tokio_stream::iter(updates),
                tokio_stream::pending(),
            );
            Ok(tonic::Response::new(Box::pin(stream)))
        }
    }

    /// A fake account-sync server that records requests and answers each stream with `reply`.
    pub(crate) struct ReplayServer {
        pub endpoint: String,
        pub received: mpsc::UnboundedReceiver<Option<geyser::SubscribeRequest>>,
        /// The number of TCP connections the server accepted.
        pub accepted: Arc<AtomicUsize>,
        cancel: CancellationToken,
        server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    }

    impl ReplayServer {
        pub(crate) async fn start(
            reply: Result<Vec<geyser::SubscribeUpdate>, tonic::Status>,
        ) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let (received_tx, received) = mpsc::unbounded_channel();
            let cancel = CancellationToken::new();
            let service = ReplayService {
                received: received_tx,
                reply,
            };
            let accepted = Arc::new(AtomicUsize::new(0));
            let counter = accepted.clone();
            let incoming =
                tokio_stream::StreamExt::map(TcpListenerStream::new(listener), move |io| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    io
                });
            let server = tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(YellowstoneAccountSyncGrpcServiceServer::new(service))
                    .serve_with_incoming_shutdown(incoming, cancel.clone().cancelled_owned()),
            );
            Self {
                endpoint,
                received,
                accepted,
                cancel,
                server,
            }
        }

        pub(crate) async fn stop(self) {
            self.cancel.cancel();
            let _ = self.server.await;
        }
    }

    fn account_update(key: Pubkey, slot: u64) -> geyser::SubscribeUpdate {
        geyser::SubscribeUpdate {
            update_oneof: Some(UpdateOneof::Account(geyser::SubscribeUpdateAccount {
                account: Some(geyser::SubscribeUpdateAccountInfo {
                    pubkey: key.to_bytes().to_vec(),
                    owner: key.to_bytes().to_vec(),
                    ..Default::default()
                }),
                slot,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn replay_target(endpoint: &str) -> (ReplayClient, Desired) {
        let config = AccountSyncConfig {
            endpoint: endpoint.into(),
            ..Default::default()
        };
        let owner = GpaKey::new(Pubkey::new_from_array([5; 32]), &[]).unwrap();
        let wanted = Desired {
            keys: HashSet::from([Pubkey::new_from_array([1; 32])]),
            owners: BTreeSet::from([owner]),
        };
        (ReplayClient::new(&config).unwrap(), wanted)
    }

    #[tokio::test]
    async fn replay_sends_one_request_from_the_slot_and_ends_after_its_window() {
        let key = Pubkey::new_from_array([3; 32]);
        let mut server = ReplayServer::start(Ok(vec![account_update(key, 41)])).await;
        let (client, wanted) = replay_target(&server.endpoint);
        let (commands, mut forwarded) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let started = Instant::now();
        let outcome = tokio::time::timeout(REPLAY_WINDOW + Duration::from_secs(5), async {
            let identity = |account| account;
            replay(
                client,
                CommitmentConfig::confirmed(),
                wanted,
                40,
                identity,
                commands,
                cancel,
            )
            .await;
            let account: StreamAccount = forwarded.recv().await.unwrap();
            assert_eq!((account.key, account.slot), (key, 41));
            let request = server.received.recv().await.unwrap().unwrap();
            assert_eq!(request.from_slot, Some(40));
            assert_eq!(
                request.accounts["accounts"].account,
                [Pubkey::new_from_array([1; 32]).to_string()]
            );
            let owner = Pubkey::new_from_array([5; 32]).to_string();
            assert_eq!(request.accounts["gpa_0"].owner, [owner]);
            assert_eq!(
                request.commitment,
                Some(geyser::CommitmentLevel::Confirmed as i32)
            );
            assert!(
                server.received.recv().await.unwrap().is_none(),
                "one request only"
            );
        })
        .await;
        server.stop().await;
        outcome.expect("replay did not end after its window");
        assert!(started.elapsed() >= REPLAY_WINDOW);
    }

    #[tokio::test]
    async fn replay_error_sends_no_command() {
        let server = ReplayServer::start(Err(tonic::Status::invalid_argument("no"))).await;
        let (client, wanted) = replay_target(&server.endpoint);
        let (commands, mut forwarded) = mpsc::channel(8);
        let outcome = tokio::time::timeout(Duration::from_secs(5), async {
            replay(
                client,
                CommitmentConfig::confirmed(),
                wanted,
                40,
                |account| Event::Stream {
                    session: 1,
                    account,
                },
                commands,
                CancellationToken::new(),
            )
            .await;
            assert!(
                forwarded.recv().await.is_none(),
                "no Refused and no Session"
            );
        })
        .await;
        server.stop().await;
        outcome.expect("replay did not end on the refusal");
    }

    const SMALL_LIMIT: usize = 1024;

    fn limited_config(endpoint: &str) -> AccountSyncConfig {
        AccountSyncConfig {
            endpoint: endpoint.into(),
            max_subscribe_request_bytes: SMALL_LIMIT,
            ..Default::default()
        }
    }

    // About 60 bytes per owner entry, so 100 owners encode far above `SMALL_LIMIT`.
    fn oversized() -> Desired {
        let owners = (0..100)
            .map(|_| GpaKey::new(Pubkey::new_unique(), &[]).unwrap())
            .collect();
        Desired {
            owners,
            ..Default::default()
        }
    }

    // Waits for `task` to panic and returns the panic message.
    async fn panic_message(task: tokio::task::JoinHandle<()>) -> String {
        let error = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("no panic: the oversized request was not rejected")
            .expect_err("the task ended without a panic");
        let payload = error.into_panic();
        let text = payload.downcast_ref::<&str>().map(ToString::to_string);
        text.or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default()
    }

    fn assert_names_the_limit(message: &str) {
        assert!(
            message.contains("max_subscribe_request_bytes") && message.contains("1024"),
            "unclear panic message: {message}"
        );
    }

    // Fails if a request arrives; the end of a request stream is fine.
    async fn assert_no_more_requests(server: &mut ReplayServer) {
        loop {
            match tokio::time::timeout(Duration::from_millis(300), server.received.recv()).await {
                Ok(Some(Some(_))) => panic!("the oversized request reached the server"),
                Ok(Some(None)) => {}
                _ => return,
            }
        }
    }

    #[tokio::test]
    async fn oversized_first_request_panics_before_it_is_sent() {
        let mut server = ReplayServer::start(Ok(Vec::new())).await;
        let (_desired, desired_rx) = watch::channel(oversized());
        let (commands, _command_rx) = mpsc::channel::<Event>(8);
        let task = tokio::spawn(run(
            limited_config(&server.endpoint),
            CommitmentConfig::confirmed(),
            desired_rx,
            commands,
            Arc::default(),
            CancellationToken::new(),
        ));
        assert_names_the_limit(&panic_message(task).await);
        assert_no_more_requests(&mut server).await;
        server.stop().await;
    }

    #[tokio::test]
    async fn oversized_request_update_panics_before_it_is_sent() {
        let mut server = ReplayServer::start(Ok(Vec::new())).await;
        let small = only(HashSet::from([Pubkey::new_unique()]));
        let (desired, desired_rx) = watch::channel(small);
        let (commands, _command_rx) = mpsc::channel::<Event>(8);
        let task = tokio::spawn(run(
            limited_config(&server.endpoint),
            CommitmentConfig::confirmed(),
            desired_rx,
            commands,
            Arc::default(),
            CancellationToken::new(),
        ));
        let first = tokio::time::timeout(Duration::from_secs(5), server.received.recv()).await;
        assert!(
            matches!(first, Ok(Some(Some(_)))),
            "the small request is sent"
        );
        desired.send_replace(oversized());
        assert_names_the_limit(&panic_message(task).await);
        assert_no_more_requests(&mut server).await;
        server.stop().await;
    }

    #[tokio::test]
    async fn oversized_replay_request_panics_before_it_is_sent() {
        let mut server = ReplayServer::start(Ok(Vec::new())).await;
        let client = ReplayClient::new(&limited_config(&server.endpoint)).unwrap();
        let wanted = Desired {
            keys: (0..100).map(|_| Pubkey::new_unique()).collect(),
            owners: BTreeSet::from([GpaKey::new(Pubkey::new_unique(), &[]).unwrap()]),
        };
        let (commands, _forwarded) = mpsc::channel::<StreamAccount>(8);
        let task = tokio::spawn(replay(
            client,
            CommitmentConfig::confirmed(),
            wanted,
            40,
            |account| account,
            commands,
            CancellationToken::new(),
        ));
        assert_names_the_limit(&panic_message(task).await);
        assert_no_more_requests(&mut server).await;
        server.stop().await;
    }

    #[test]
    fn request_uses_full_account_set_and_commitment() {
        let keys = HashSet::from([
            Pubkey::new_from_array([1; 32]),
            Pubkey::new_from_array([2; 32]),
        ]);
        let request = make_request(&only(keys.clone()), CommitmentConfig::confirmed());
        assert_eq!(
            request.commitment,
            Some(geyser::CommitmentLevel::Confirmed as i32)
        );
        let accounts = &request.accounts["accounts"].account;
        assert_eq!(accounts.len(), 2);
        assert!(keys.iter().all(|key| accounts.contains(&key.to_string())));
    }

    fn memcmp_key(program: Pubkey, offset: usize, bytes: Vec<u8>) -> GpaKey {
        let filter = solana_rpc_client_api::filter::RpcFilterType::Memcmp(
            solana_rpc_client_api::filter::Memcmp::new_raw_bytes(offset, bytes),
        );
        GpaKey::new(program, &[filter]).unwrap()
    }

    fn gpa_request(owners: impl IntoIterator<Item = GpaKey>) -> geyser::SubscribeRequest {
        let desired = Desired {
            owners: owners.into_iter().collect(),
            ..Default::default()
        };
        make_request(&desired, CommitmentConfig::processed())
    }

    // The entries whose owner list is exactly `program`.
    fn program_entries<'a>(
        request: &'a geyser::SubscribeRequest,
        program: &Pubkey,
    ) -> Vec<&'a geyser::SubscribeRequestFilterAccounts> {
        let owner = [program.to_string()];
        request
            .accounts
            .values()
            .filter(|entry| entry.owner == owner)
            .collect()
    }

    fn memcmp_parts(filter: &geyser::SubscribeRequestFilterAccountsFilter) -> (u64, Vec<u8>) {
        let Some(Filter::Memcmp(memcmp)) = &filter.filter else {
            panic!("want a memcmp filter");
        };
        let Some(Data::Bytes(bytes)) = &memcmp.data else {
            panic!("want memcmp bytes");
        };
        (memcmp.offset, bytes.clone())
    }

    #[test]
    fn every_query_sends_its_owner_and_filters() {
        let program = Pubkey::new_from_array([5; 32]);
        let token = Pubkey::from_str_const("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
        let filters = [
            solana_rpc_client_api::filter::RpcFilterType::DataSize(3),
            solana_rpc_client_api::filter::RpcFilterType::Memcmp(
                solana_rpc_client_api::filter::Memcmp::new_base58_encoded(8, &[1, 2]),
            ),
        ];
        let request = gpa_request([
            GpaKey::new(program, &filters).unwrap(),
            memcmp_key(token, 32, vec![9; 32]),
        ]);
        assert_eq!(
            request.accounts.len(),
            2,
            "one entry per query, nothing else"
        );

        let [entry] = program_entries(&request, &program)[..] else {
            panic!("want one entry for the program");
        };
        assert!(entry.account.is_empty());
        assert_eq!(entry.filters.len(), 2);
        assert_eq!(entry.filters[0].filter, Some(Filter::Datasize(3)));
        assert_eq!(memcmp_parts(&entry.filters[1]), (8, vec![1, 2]));

        let [token_entry] = program_entries(&request, &token)[..] else {
            panic!("want one entry for the token program");
        };
        let [filter] = token_entry.filters.as_slice() else {
            panic!("want the one memcmp filter");
        };
        assert_eq!(memcmp_parts(filter), (32, vec![9; 32]));
    }

    #[test]
    fn two_queries_on_one_program_send_two_entries() {
        let program = Pubkey::new_from_array([5; 32]);
        let request = gpa_request([
            memcmp_key(program, 0, vec![7]),
            memcmp_key(program, 0, vec![8]),
        ]);
        assert_eq!(request.accounts.len(), 2);
        let sent = program_entries(&request, &program)
            .into_iter()
            .map(|entry| {
                let [filter] = entry.filters.as_slice() else {
                    panic!("want the one memcmp filter");
                };
                memcmp_parts(filter)
            })
            .collect::<HashSet<_>>();
        assert_eq!(sent, HashSet::from([(0, vec![7]), (0, vec![8])]));
    }

    fn assert_no_gpa_closed(request: &geyser::SubscribeRequest, queries: usize) {
        assert!(!request.accounts.contains_key("gpa_closed"));
        let system = [Pubkey::default().to_string()];
        assert!(request.accounts.values().all(|entry| entry.owner != system));
        assert_eq!(
            request.accounts.len(),
            queries + 1,
            "accounts plus one entry per query"
        );
    }

    #[tokio::test]
    async fn requests_and_replays_have_no_gpa_closed() {
        let wanted = Desired {
            keys: HashSet::from([Pubkey::new_from_array([1; 32])]),
            owners: BTreeSet::from([memcmp_key(Pubkey::new_from_array([5; 32]), 0, vec![7])]),
        };
        assert_no_gpa_closed(&make_request(&wanted, CommitmentConfig::confirmed()), 1);

        let mut server = ReplayServer::start(Ok(Vec::new())).await;
        let config = AccountSyncConfig {
            endpoint: server.endpoint.clone(),
            ..Default::default()
        };
        let client = ReplayClient::new(&config).unwrap();
        let (commands, _forwarded) = mpsc::channel::<StreamAccount>(8);
        let cancel = CancellationToken::new();
        let task = tokio::spawn(replay(
            client,
            CommitmentConfig::confirmed(),
            wanted,
            40,
            |account| account,
            commands,
            cancel.clone(),
        ));
        let request = tokio::time::timeout(Duration::from_secs(5), server.received.recv())
            .await
            .expect("replay request timed out")
            .unwrap()
            .unwrap();
        cancel.cancel();
        task.await.unwrap();
        server.stop().await;
        assert_eq!(request.from_slot, Some(40));
        assert_no_gpa_closed(&request, 1);
        assert_eq!(request.accounts["gpa_0"].filters.len(), 1);
    }

    #[test]
    fn invalid_argument_is_a_refusal() {
        let refused = Err(tonic::Status::invalid_argument("bad filter").into());
        let other = Err(tonic::Status::unavailable("down").into());
        assert!(is_refused(&refused));
        assert!(!is_refused(&other));
        assert!(!is_refused(&Ok(())));
        let timed_out = Err(tonic::Status::deadline_exceeded("connect timed out").into());
        assert!(!is_refused(&timed_out));
    }

    #[test]
    fn request_size_limit_counts_the_exact_encoded_length() {
        let request = make_request(&oversized(), CommitmentConfig::confirmed());
        let size = request.encoded_len();
        check_request_size(&request, size);
        let below = std::panic::catch_unwind(|| check_request_size(&request, size - 1));
        assert!(below.is_err(), "one byte over the limit must panic");
    }

    #[tokio::test]
    async fn failed_connect_error_text_leaves_out_the_token() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let config = AccountSyncConfig {
            endpoint: format!("http://{address}/secret-token-value"),
            ..Default::default()
        };
        let request = make_request(&oversized(), CommitmentConfig::confirmed());
        let Err(err) = open(&config, request).await else {
            panic!("connect to a closed port succeeded");
        };
        let text = format!("{err:?}");
        assert!(text.contains("Transport"), "{text}");
        assert!(!text.contains("secret-token-value"), "{text}");
    }

    #[test]
    fn account_update_maps_fields_without_policy_checks() {
        let key = Pubkey::new_from_array([3; 32]);
        let owner = Pubkey::new_from_array([4; 32]);
        let update = geyser::SubscribeUpdate {
            update_oneof: Some(UpdateOneof::Account(geyser::SubscribeUpdateAccount {
                account: Some(geyser::SubscribeUpdateAccountInfo {
                    pubkey: key.to_bytes().to_vec(),
                    owner: owner.to_bytes().to_vec(),
                    lamports: 0,
                    data: vec![5],
                    executable: true,
                    rent_epoch: 6,
                    write_version: 7,
                    txn_signature: None,
                }),
                slot: 8,
                is_startup: false,
                bank_id: Some(9),
            })),
            ..Default::default()
        };
        let account = decode_account(update).unwrap();
        assert_eq!(account.key, key);
        assert_eq!(account.slot, 8);
        assert_eq!(account.version, 7);
        assert_eq!(account.account.lamports, 0);
        assert_eq!(account.account.owner, owner);
        assert_eq!(account.account.data, vec![5]);
    }
}
