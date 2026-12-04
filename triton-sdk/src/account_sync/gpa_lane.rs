//! getProgramAccounts cache for one commitment, fed by its own account-sync stream.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use solana_account::Account;
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, interval},
};
use tokio_util::sync::CancellationToken;

use super::{
    cache::{Cache, CachedAccount},
    gpa::{self, GpaEntry, GpaKey},
    transport::{self, Desired, Event, StreamAccount},
};
use crate::config::AccountSyncConfig;

pub(crate) type ProgramAccounts = Vec<(Pubkey, Arc<Account>)>;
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
    Loaded {
        session: u64,
        key: GpaKey,
        accounts: ProgramAccounts,
        slot: u64,
    },
    Session(u64),
    Stream {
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

/// How a getProgramAccounts call is served.
pub(crate) enum GpaReply {
    Hit {
        accounts: ProgramAccounts,
        slot: u64,
    },
    /// Load from RPC, then send `GpaCommand::Loaded` with this session.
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
    waiters: Vec<oneshot::Sender<GpaReply>>,
    disabled_until: Option<Instant>,
    max_slot: u64,
    session: u64,
    desired: watch::Sender<Desired>,
}

pub(super) fn spawn(
    config: AccountSyncConfig,
    commitment: CommitmentConfig,
    cancel: CancellationToken,
) -> (mpsc::Sender<GpaCommand>, JoinHandle<()>) {
    let (commands, receiver) = mpsc::channel(256);
    let (desired, desired_rx) = watch::channel(Desired::default());
    let lane = GpaLane::new(config.clone(), desired);
    let transport_task = tokio::spawn(transport::run(
        config,
        commitment,
        desired_rx,
        commands.clone(),
        cancel.child_token(),
    ));
    let task = tokio::spawn(async move {
        lane.run(receiver, cancel).await;
        transport_task.abort();
        let _ = transport_task.await;
    });
    (commands, task)
}

impl GpaLane {
    fn new(config: AccountSyncConfig, desired: watch::Sender<Desired>) -> Self {
        Self {
            config,
            entries: HashMap::new(),
            extras: Cache::default(),
            extra_keys: HashSet::new(),
            waiters: Vec::new(),
            disabled_until: None,
            max_slot: 0,
            session: 0,
            desired,
        }
    }

    async fn run(mut self, mut receiver: mpsc::Receiver<GpaCommand>, cancel: CancellationToken) {
        let mut refresh = interval(self.config.subscription_refresh);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = refresh.tick() => self.expire(),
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
            GpaCommand::Session(session) => self.set_session(session),
            GpaCommand::Stream { session, account } if session != 0 && session == self.session => {
                self.stream(account);
            }
            GpaCommand::Stream { .. } => {}
            GpaCommand::Refused => self.refused(),
        }
    }

    fn ttl(&self) -> Duration {
        self.config.gpa.clone().unwrap_or_default().ttl
    }

    fn read(&mut self, key: GpaKey, reply: oneshot::Sender<GpaReply>) {
        let now = Instant::now();
        if self.disabled_until.is_some_and(|until| until > now) {
            let _ = reply.send(GpaReply::Rpc);
            return;
        }
        let ttl = self.ttl();
        if let Some(entry) = self.entries.get(&key)
            && entry.loaded
            && entry.created + ttl > now
        {
            let accounts = entry.snapshot();
            let _ = reply.send(GpaReply::Hit {
                accounts,
                slot: self.max_slot,
            });
            return;
        }
        self.start_load(key, reply);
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

    // A fresh entry starts empty, so stream updates that arrive during the RPC load are kept.
    fn start_load(&mut self, key: GpaKey, reply: oneshot::Sender<GpaReply>) {
        if self.entries.get(&key).is_none_or(|entry| entry.loaded) {
            self.entries.insert(key, GpaEntry::new());
            self.refresh_desired();
        }
        if self.session == 0 {
            self.waiters.push(reply);
        } else {
            let _ = reply.send(GpaReply::Load {
                session: self.session,
            });
        }
    }

    fn loaded(&mut self, session: u64, key: GpaKey, accounts: ProgramAccounts, slot: u64) {
        if session != self.session {
            return;
        }
        let Some(entry) = self.entries.get_mut(&key) else {
            return;
        };
        for (pubkey, account) in accounts {
            let cached = CachedAccount {
                account: Some(account),
                slot,
                version: 0,
                stream: false,
            };
            entry.accounts.write(pubkey, cached);
        }
        entry.loaded = true;
        entry.created = Instant::now();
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

    fn expire(&mut self) {
        let now = Instant::now();
        let ttl = self.ttl();
        self.entries.retain(|_, entry| entry.created + ttl > now);
        self.waiters.retain(|waiter| !waiter.is_closed());
        self.refresh_desired();
    }

    // Upserts matching accounts and marks a tracked account that no longer matches.
    fn stream(&mut self, update: StreamAccount) {
        self.max_slot = self.max_slot.max(update.slot);
        self.stream_extra(&update);
        let shared = Arc::new(update.account);
        for (key, entry) in &mut self.entries {
            let account = key.matches(&shared).then(|| shared.clone());
            if account.is_none() && entry.accounts.get(&update.key).is_none() {
                continue;
            }
            let cached = CachedAccount {
                account,
                slot: update.slot,
                version: update.version,
                stream: true,
            };
            entry.accounts.write(update.key, cached);
        }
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

    // Mints of cached token accounts, plus the Clock while any token query is cached.
    fn wanted_extras(&self) -> HashSet<Pubkey> {
        let token_entries = self
            .entries
            .iter()
            .filter(|(key, _)| gpa::is_token_program(&key.program));
        let mut keys = HashSet::new();
        for (_, entry) in token_entries {
            keys.insert(gpa::CLOCK);
            keys.extend(entry.mints());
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
        if session == self.session {
            return;
        }
        self.session = session;
        if session == 0 {
            self.entries.clear();
            self.refresh_desired();
            return;
        }
        for waiter in self.waiters.drain(..) {
            let _ = waiter.send(GpaReply::Load { session });
        }
    }
}

#[cfg(test)]
mod tests {
    use spl_token_2022_interface::extension::ExtensionType;

    use super::*;
    use crate::account_sync::gpa::tests as gpa_tests;

    fn lane() -> GpaLane {
        let config = AccountSyncConfig {
            endpoint: "http://localhost:10000".into(),
            ..Default::default()
        };
        let (desired, _watcher) = watch::channel(Desired::default());
        GpaLane::new(config, desired)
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

    fn load(lane: &mut GpaLane, key: &GpaKey, accounts: ProgramAccounts, slot: u64) {
        lane.handle(GpaCommand::Loaded {
            session: 1,
            key: key.clone(),
            accounts,
            slot,
        });
    }

    fn update(key: Pubkey, account: Account, slot: u64) -> StreamAccount {
        StreamAccount {
            key,
            account,
            slot,
            version: slot,
        }
    }

    #[tokio::test]
    async fn load_then_hit_with_stream_upserts_and_tombstones() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        lane.set_session(1);
        assert!(matches!(
            read(&mut lane, &key),
            GpaReply::Load { session: 1 }
        ));
        assert!(lane.desired.borrow().owners.contains(&key));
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
        load(&mut lane, &key, loaded, 10);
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
        load(&mut lane, &key, loaded, 10);
        let watched = HashSet::from([holder, mint, gpa::CLOCK]);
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
        load(&mut lane, &key, loaded, 10);
        assert_eq!(
            lane.desired.borrow().keys,
            HashSet::from([closed, moved, kept])
        );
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
        assert_eq!(lane.desired.borrow().keys, HashSet::from([kept]));
    }

    #[tokio::test]
    async fn waits_for_session_and_reconnect_drops_entries() {
        let mut lane = lane();
        let program = Pubkey::new_unique();
        let key = gpa_key(program);
        let (reply, mut response) = oneshot::channel();
        lane.handle(GpaCommand::Read {
            key: key.clone(),
            reply,
        });
        assert!(response.try_recv().is_err());
        lane.handle(Event::Session(1).into());
        assert!(matches!(
            response.try_recv(),
            Ok(GpaReply::Load { session: 1 })
        ));
        lane.handle(Event::Session(0).into());
        assert!(lane.entries.is_empty());
        assert!(lane.desired.borrow().owners.is_empty());
        lane.set_session(2);
        assert!(matches!(
            read(&mut lane, &key),
            GpaReply::Load { session: 2 }
        ));
        // `load` and the stream update below carry the old session 1.
        load(&mut lane, &key, Vec::new(), 5);
        let stale = Pubkey::new_unique();
        lane.handle(GpaCommand::Stream {
            session: 1,
            account: update(stale, program_account(program, 7), 6),
        });
        assert!(lane.entries[&key].accounts.get(&stale).is_none());
        assert!(matches!(
            read(&mut lane, &key),
            GpaReply::Load { session: 2 }
        ));
    }

    #[tokio::test]
    async fn refusal_sends_reads_to_rpc_and_ttl_expires_entries() {
        let mut lane = lane();
        let key = gpa_key(Pubkey::new_unique());
        let (reply, mut waiting) = oneshot::channel();
        lane.handle(GpaCommand::Read {
            key: key.clone(),
            reply,
        });
        lane.handle(Event::Refused.into());
        assert!(matches!(waiting.try_recv(), Ok(GpaReply::Rpc)));
        assert!(lane.desired.borrow().is_empty());
        assert!(matches!(read(&mut lane, &key), GpaReply::Rpc));
        lane.disabled_until = Some(Instant::now());
        lane.set_session(1);
        assert!(matches!(read(&mut lane, &key), GpaReply::Load { .. }));
        lane.handle(Event::Refused.into());
        assert_eq!(lane.session, 0);
        lane.disabled_until = None;
        lane.set_session(1);
        read(&mut lane, &key);
        lane.entries.get_mut(&key).unwrap().created =
            Instant::now() - lane.ttl() - Duration::from_secs(1);
        lane.expire();
        assert!(lane.entries.is_empty());
        assert!(lane.desired.borrow().owners.is_empty());
    }
}
