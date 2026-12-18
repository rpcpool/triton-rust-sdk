use std::{borrow::Borrow, collections::HashMap};

use solana_account::Account;
use solana_pubkey::Pubkey;

/// One cached value. The getProgramAccounts cache stores `Arc<Account>` so reads share data.
#[derive(Clone, Debug)]
pub(crate) struct CachedAccount<A = Account> {
    pub account: Option<A>,
    pub slot: u64,
    pub version: u64,
    pub stream: bool,
}

/// Accounts by key, with running totals of the live (not `None`) entries.
pub(super) struct Cache<A = Account> {
    entries: HashMap<Pubkey, CachedAccount<A>>,
    totals: Totals,
}

impl<A> Default for Cache<A> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            totals: Totals::default(),
        }
    }
}

/// Count and data bytes of live entries, updated on every change.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Totals {
    live: usize,
    data_bytes: u64,
}

impl Totals {
    /// Adds `entry` to the totals when it holds an account.
    ///
    /// # Arguments
    /// * `entry` - the entry that enters the cache.
    fn add<A: Borrow<Account>>(&mut self, entry: &CachedAccount<A>) {
        if let Some(account) = &entry.account {
            self.live += 1;
            self.data_bytes += account.borrow().data.len() as u64;
        }
    }

    /// Takes `entry` out of the totals when it holds an account.
    ///
    /// # Arguments
    /// * `entry` - the entry that leaves the cache.
    fn sub<A: Borrow<Account>>(&mut self, entry: &CachedAccount<A>) {
        if let Some(account) = &entry.account {
            self.live -= 1;
            self.data_bytes -= account.borrow().data.len() as u64;
        }
    }
}

impl<A: Borrow<Account>> Cache<A> {
    pub fn remove(&mut self, key: &Pubkey) {
        if let Some(old) = self.entries.remove(key) {
            self.totals.sub(&old);
        }
    }

    /// Counts the entries that hold an account. Tombstones (`None`) are not counted.
    ///
    /// # Returns
    /// The number of live entries.
    pub fn live_len(&self) -> usize {
        self.totals.live
    }

    /// Sums the data length of the entries that hold an account.
    ///
    /// # Returns
    /// The total data bytes of live entries.
    pub fn data_bytes(&self) -> u64 {
        self.totals.data_bytes
    }

    pub fn get(&self, key: &Pubkey) -> Option<&CachedAccount<A>> {
        self.entries.get(key)
    }

    pub fn keys(&self) -> impl Iterator<Item = &Pubkey> {
        self.entries.keys()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Pubkey, &CachedAccount<A>)> {
        self.entries.iter()
    }

    pub fn retain(&mut self, keep: impl Fn(&Pubkey) -> bool) {
        let totals = &mut self.totals;
        self.entries.retain(|key, entry| {
            let kept = keep(key);
            if !kept {
                totals.sub(entry);
            }
            kept
        });
    }

    /// Removes tombstones (entries without an account) written before `slot`.
    ///
    /// # Arguments
    /// * `slot` - tombstones with a lower slot are removed. Live entries are kept.
    pub fn drop_tombstones_before(&mut self, slot: u64) {
        self.entries
            .retain(|_, entry| entry.account.is_some() || entry.slot >= slot);
    }

    pub fn clear_entries(&mut self) {
        self.entries.clear();
        self.totals = Totals::default();
    }

    pub fn write(&mut self, key: Pubkey, entry: CachedAccount<A>) -> bool {
        if self
            .entries
            .get(&key)
            .is_some_and(|old| !is_newer(&entry, old))
        {
            return false;
        }
        self.totals.add(&entry);
        if let Some(old) = self.entries.insert(key, entry) {
            self.totals.sub(&old);
        }
        true
    }
}

fn is_newer<A>(new: &CachedAccount<A>, old: &CachedAccount<A>) -> bool {
    if new.slot != old.slot {
        return new.slot > old.slot;
    }
    if new.stream && old.stream {
        return new.version > old.version;
    }
    new.stream && !old.stream
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn entry(slot: u64, version: u64, stream: bool) -> CachedAccount {
        CachedAccount {
            account: None,
            slot,
            version,
            stream,
        }
    }

    #[test]
    fn orders_by_slot_then_stream_source_then_write_version() {
        let mut cache = Cache::default();
        let key = Pubkey::new_unique();
        assert!(cache.write(key, entry(10, 0, false)));
        assert!(!cache.write(key, entry(10, 0, false)));
        assert!(cache.write(key, entry(10, 2, true)));
        assert!(!cache.write(key, entry(10, 1, true)));
        assert!(!cache.write(key, entry(9, 4, true)));
        assert!(!cache.write(key, entry(10, 2, true)));
        assert!(!cache.write(key, entry(10, 0, false)));
        assert!(cache.write(key, entry(10, 3, true)));
        assert!(cache.write(key, entry(11, 0, false)));
    }

    fn live<A>(slot: u64, len: usize, wrap: fn(Account) -> A) -> CachedAccount<A> {
        let account = Account {
            data: vec![0; len],
            ..Default::default()
        };
        CachedAccount {
            account: Some(wrap(account)),
            slot,
            version: 0,
            stream: false,
        }
    }

    fn tombstone<A>(slot: u64) -> CachedAccount<A> {
        CachedAccount {
            account: None,
            slot,
            version: 0,
            stream: false,
        }
    }

    fn totals<A: Borrow<Account>>(cache: &Cache<A>) -> (usize, u64) {
        (cache.live_len(), cache.data_bytes())
    }

    // Runs every change that moves the totals, for one stored account type.
    fn check_totals<A: Borrow<Account>>(wrap: fn(Account) -> A) {
        let mut cache = Cache::<A>::default();
        let [a, b, c] = [(); 3].map(|_| Pubkey::new_unique());
        assert!(cache.write(a, live(1, 10, wrap)));
        assert!(cache.write(b, live(1, 5, wrap)));
        assert_eq!(totals(&cache), (2, 15));
        assert!(cache.write(a, live(2, 3, wrap)));
        assert_eq!(totals(&cache), (2, 8));
        assert!(!cache.write(a, live(1, 100, wrap)));
        assert_eq!(totals(&cache), (2, 8));
        assert!(cache.write(a, tombstone(3)));
        assert_eq!(totals(&cache), (1, 5));
        assert!(cache.write(c, tombstone(3)));
        assert!(cache.write(a, live(4, 7, wrap)));
        assert_eq!(totals(&cache), (2, 12));
        cache.remove(&b);
        cache.remove(&b);
        assert_eq!(totals(&cache), (1, 7));
        cache.remove(&c);
        assert_eq!(totals(&cache), (1, 7));
        assert!(cache.write(b, live(5, 4, wrap)));
        assert!(cache.write(c, live(5, 2, wrap)));
        cache.retain(|key| *key != a);
        assert_eq!(totals(&cache), (2, 6));
        cache.clear_entries();
        assert_eq!(totals(&cache), (0, 0));
        assert!(cache.write(a, live(6, 1, wrap)));
        assert_eq!(totals(&cache), (1, 1));
    }

    #[test]
    fn totals_follow_every_change_for_owned_accounts() {
        check_totals(|account| account);
    }

    #[test]
    fn totals_follow_every_change_for_shared_accounts() {
        check_totals(Arc::new);
    }

    #[test]
    fn drop_tombstones_before_keeps_live_and_newer_tombstones() {
        let mut cache = Cache::default();
        let (old, new, live) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        cache.write(old, entry(5, 0, true));
        cache.write(new, entry(10, 0, true));
        let account = Account {
            data: vec![1, 2, 3],
            ..Default::default()
        };
        cache.write(
            live,
            CachedAccount {
                account: Some(account),
                ..entry(1, 0, true)
            },
        );
        cache.drop_tombstones_before(10);
        assert!(cache.get(&old).is_none(), "old tombstone dropped");
        assert!(cache.get(&new).is_some(), "tombstone at the cutoff kept");
        assert!(
            cache.get(&live).is_some(),
            "live entry kept whatever its slot"
        );
        assert_eq!((cache.live_len(), cache.data_bytes()), (1, 3));
    }

    #[test]
    fn missing_account_is_a_hit_until_removed() {
        let mut cache = Cache::default();
        let key = Pubkey::new_unique();
        assert!(cache.get(&key).is_none());
        assert!(cache.write(key, entry(11, 0, false)));
        assert!(cache.get(&key).is_some_and(|entry| entry.account.is_none()));
        cache.remove(&key);
        assert!(cache.get(&key).is_none());
        assert_eq!(cache.keys().count(), 0);
    }
}
