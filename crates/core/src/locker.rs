//! The per-key locks `get_or_set` loads under.

use std::{
    any::Any,
    collections::BTreeMap,
    sync::{
        Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{cache::KeyPrefix, failure_log::FailureLog};

/// A value a lock holder loaded but couldn't store, kept for the callers waiting behind it, and
/// when it was loaded.
struct Shared {
    value: Box<dyn Any + Send + Sync>,
    loaded: Instant,
}

// Shows when the value was loaded, never the value.
impl std::fmt::Debug for Shared {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Shared")
            .field("loaded", &self.loaded)
            .finish_non_exhaustive()
    }
}

/// One key's mutex, which holds what its last holder shared.
type KeyMutex = Mutex<Option<Shared>>;

/// What the map keeps for one key while anyone claims it.
#[derive(Clone, Debug, Default)]
struct KeyLock {
    mutex: Arc<KeyMutex>,
    /// How many times the key changed since it was first claimed.
    changes: Arc<AtomicU64>,
}

/// A share of one key's mutex. The last share to go removes the mutex from the map.
struct Claim<'a> {
    locker: &'a Locker,
    key: String,
    /// `None` once dropped.
    mutex: Option<Arc<KeyMutex>>,
}

// Gives up the share, and removes the key's mutex if it was the last one.
impl Drop for Claim<'_> {
    fn drop(&mut self) {
        // A caller takes its first share under this lock and gives up its claim, its last share,
        // under it too, so a count of two, the map's and this one, means nobody else holds or
        // waits on the mutex. This share goes before the lock is released: given up after it,
        // two last claims dropped at once could each count the other's share and both leave the
        // mutex in the map. It is the map's own `Arc`, so the count needs no second lookup.
        let mut locks = self.locker.lock_registry();
        let mutex = self.mutex.take();
        let removed = if mutex.is_some_and(|mutex| Arc::strong_count(&mutex) == 2) {
            let removed = locks.remove(&self.key);

            self.locker.claimed.store(locks.len(), Ordering::SeqCst);
            removed
        } else {
            None
        };

        // A shared value goes with the mutex, and is freed once the map is unlocked.
        drop(locks);
        drop(removed);
    }
}

/// How a store reports the end of a write to the key's watchers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completion {
    /// Older store versions count only the start, whatever the outcome.
    Legacy,
    /// The store knows the write did nothing.
    Rejected,
    /// The write landed or might have landed.
    Counted,
}

/// Tells whether one key changed since [`Locker::watch`].
#[must_use]
pub struct Watch<'a> {
    /// Keeps the key in the map, where its changes are counted.
    claim: Claim<'a>,
    changes: Arc<AtomicU64>,
    seen: u64,
}

impl Watch<'_> {
    /// Whether the key changed since the watch began, apart from the writes it expects.
    pub fn changed(&self) -> bool {
        self.changes.load(Ordering::SeqCst) != self.seen
    }

    /// Ignore one notification from the watcher's own write.
    pub fn expect_write(&mut self) {
        self.seen += 1;
    }
}

// Shows the key watched, as the guard does.
impl std::fmt::Debug for Watch<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Watch")
            .field("key", &self.claim.key)
            .finish_non_exhaustive()
    }
}

/// Holds the lock for one key until dropped.
#[must_use]
pub struct KeyGuard<'a> {
    // Fields drop in order: release the mutex, then give up the claim on it.
    guard: OwnedMutexGuard<Option<Shared>>,
    claim: Claim<'a>,
}

impl KeyGuard<'_> {
    /// The value an earlier holder of this lock loaded at or after `since` and shared, if it is a
    /// `CV`. A caller passes the time its call started, so it takes only a value loaded while it
    /// was already waiting, never one older than its call.
    pub fn shared<CV: Clone + 'static>(&self, since: Instant) -> Option<CV> {
        let shared = self
            .guard
            .as_ref()
            .filter(|shared| shared.loaded >= since)?;

        shared.value.downcast_ref::<CV>().cloned()
    }

    /// Leaves `value`, loaded at `loaded`, for the callers waiting on this lock, as when the store
    /// couldn't keep it. It goes once nobody holds or waits on the lock.
    pub fn share<CV: Send + Sync + 'static>(&mut self, value: CV, loaded: Instant) {
        *self.guard = Some(Shared {
            value: Box::new(value),
            loaded,
        });
    }
}

// Shows the key held; the mutex guard has nothing to show.
impl std::fmt::Debug for KeyGuard<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KeyGuard")
            .field("key", &self.claim.key)
            .finish()
    }
}

/// One async mutex per key, created on first use and removed once nobody holds or waits on it.
///
/// `lock` calls for one key wait on each other; calls for different keys never do. `try_lock`
/// never waits.
///
/// A holder can leave what it loaded for the callers waiting behind it, through
/// [`KeyGuard::share`], so they don't load it again when the store couldn't keep it.
///
/// It also keeps which of the store's failed reads and writes inside `get_or_set` to log.
///
/// And it counts the changes to each key somebody claims (a write, a removal, or another node's
/// invalidation), so `get_or_set` can tell through [`Watch`] that its key changed while it loaded
/// and not store what it loaded over the change. A change to a key nobody claims counts nowhere,
/// so while nothing loads it costs one atomic read.
#[derive(Debug, Default)]
pub struct Locker {
    // Prefix changes walk live keys under this mutex. A hash table would also scan
    // empty buckets retained after a large burst of claims.
    locks: StdMutex<BTreeMap<String, KeyLock>>,
    /// How many keys `locks` holds, so a change can tell without locking it that nobody loads.
    claimed: AtomicUsize,
    pub(crate) failed_reads: FailureLog,
    pub(crate) failed_writes: FailureLog,
}

impl Locker {
    /// An empty locker, the same as `Locker::default()`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Watches `key` for changes until the returned watch is dropped.
    pub fn watch(&self, key: &str) -> Watch<'_> {
        let (claim, KeyLock { changes, .. }) = self.claim(key);
        let seen = changes.load(Ordering::SeqCst);

        Watch {
            claim,
            changes,
            seen,
        }
    }

    /// Counts a change to `key`. Stores count the start and completion of each write
    /// or removal unless definitely rejected. A received invalidation counts once.
    pub fn changed(&self, key: &str) {
        if self.unused() {
            return;
        }
        if let Some(lock) = self.lock_registry().get(key) {
            lock.changes.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Counts a change to every key under `prefix`.
    pub fn changed_prefix(&self, prefix: &KeyPrefix) {
        self.changed_where(|key| prefix.matches(key));
    }

    /// Counts a change to every key, for a clear or a lost invalidation.
    pub fn changed_all(&self) {
        self.changed_where(|_| true);
    }

    fn changed_where(&self, covers: impl Fn(&str) -> bool) {
        if self.unused() {
            return;
        }
        for (key, lock) in self.lock_registry().iter() {
            if covers(key) {
                lock.changes.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    /// Whether no key is claimed, so a change to any has nobody to tell. A change that misses a
    /// claim made at the same moment came before the load that claim is for.
    fn unused(&self) -> bool {
        self.claimed.load(Ordering::SeqCst) == 0
    }

    /// Waits for, then holds, the lock for `key` until the guard is dropped.
    pub async fn lock(&self, key: &str) -> KeyGuard<'_> {
        let (claim, KeyLock { mutex, .. }) = self.claim(key);
        let guard = mutex.lock_owned().await;

        KeyGuard { guard, claim }
    }

    /// Takes the lock for `key` only if it is free right now.
    pub fn try_lock(&self, key: &str) -> Option<KeyGuard<'_>> {
        let (claim, KeyLock { mutex, .. }) = self.claim(key);
        let guard = mutex.try_lock_owned().ok()?;

        Some(KeyGuard { guard, claim })
    }

    /// A share of `key`'s mutex, and what the map keeps for the key.
    fn claim(&self, key: &str) -> (Claim<'_>, KeyLock) {
        let lock = {
            let mut locks = self.lock_registry();
            let lock = locks.entry(key.to_owned()).or_default().clone();

            self.claimed.store(locks.len(), Ordering::SeqCst);
            lock
        };
        let claim = Claim {
            locker: self,
            key: key.to_owned(),
            mutex: Some(Arc::clone(&lock.mutex)),
        };

        (claim, lock)
    }

    fn lock_registry(&self) -> StdMutexGuard<'_, BTreeMap<String, KeyLock>> {
        self.locks.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, time::Duration};

    use super::*;

    #[tokio::test]
    async fn a_key_is_held_by_one_caller_at_a_time() {
        let locker = Locker::new();
        let held = locker.lock("a").await;

        assert!(locker.try_lock("a").is_none());
        assert!(locker.try_lock("b").is_some(), "other keys stay free");

        drop(held);

        assert!(locker.try_lock("a").is_some());
    }

    #[tokio::test]
    async fn a_waiting_caller_gets_the_lock_once_it_is_released() {
        let locker = Locker::new();
        let held = locker.lock("a").await;
        let mut waiting = Box::pin(locker.lock("a"));

        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut waiting)
                .await
                .is_err()
        );

        drop(held);

        let _now_held = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("the lock was released");
    }

    #[tokio::test]
    async fn a_lock_nobody_holds_is_removed() {
        let locker = Locker::new();

        drop(locker.lock("a").await);
        drop(locker.try_lock("b"));
        // A caller that stops waiting gives up its claim too.
        let held = locker.lock("c").await;
        assert!(
            tokio::time::timeout(Duration::from_millis(10), locker.lock("c"))
                .await
                .is_err()
        );
        drop(held);

        assert!(locker.lock_registry().is_empty());
    }

    #[tokio::test]
    async fn a_shared_value_reaches_the_callers_waiting_since_before_it_was_loaded() {
        let locker = Locker::new();
        let called = Instant::now();
        let mut held = locker.lock("a").await;
        let mut waiting = Box::pin(locker.lock("a"));

        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut waiting)
                .await
                .is_err()
        );
        held.share("ada".to_owned(), Instant::now());
        drop(held);

        let guard = waiting.await;

        assert_eq!(guard.shared::<String>(called).as_deref(), Some("ada"));
        assert_eq!(guard.shared::<u64>(called), None, "another type");
        assert_eq!(
            guard.shared::<String>(Instant::now()),
            None,
            "a call that came after the load"
        );
    }

    #[tokio::test]
    async fn a_shared_value_goes_with_the_lock() {
        let locker = Locker::new();
        let called = Instant::now();
        let mut held = locker.lock("a").await;

        held.share("ada".to_owned(), Instant::now());
        drop(held);

        assert_eq!(locker.lock("a").await.shared::<String>(called), None);
    }

    #[tokio::test]
    async fn a_watch_sees_changes_to_its_own_key_only() {
        let locker = Locker::new();
        let prefix = |name: &str| KeyPrefix::new(name).unwrap();

        for change in ["key", "prefix", "all"] {
            let watch = locker.watch("user:42");

            for id in 0..1_000 {
                locker.changed(&format!("order:{id}"));
            }
            locker.changed_prefix(&prefix("order"));
            locker.changed_prefix(&prefix("user:42"));
            assert!(!watch.changed(), "{change}: other keys changed");

            match change {
                "key" => locker.changed("user:42"),
                "prefix" => locker.changed_prefix(&prefix("user")),
                _ => locker.changed_all(),
            }
            assert!(watch.changed(), "{change}");
            assert!(!locker.watch("user:42").changed(), "{change}: a later one");
        }

        assert!(locker.lock_registry().is_empty());
        assert!(locker.unused());
    }

    #[test]
    fn a_prefix_change_reaches_the_watch_left_after_a_burst() {
        let locker = Locker::new();
        let held = locker.watch("user:42");
        let burst: Vec<_> = (0..10_000)
            .map(|id| locker.watch(&id.to_string()))
            .collect();

        drop(burst);
        assert_eq!(locker.lock_registry().len(), 1);
        locker.changed_prefix(&KeyPrefix::new("other").unwrap());
        assert!(!held.changed());
        locker.changed_prefix(&KeyPrefix::new("user").unwrap());
        assert!(held.changed());
    }

    #[tokio::test]
    async fn a_watch_expects_its_own_write_and_no_other() {
        let locker = Locker::new();
        let mut watch = locker.watch("a");

        watch.expect_write();
        locker.changed("a");
        assert!(!watch.changed());

        locker.changed("a");
        assert!(watch.changed());
    }

    #[test]
    fn the_last_two_claims_given_up_at_once_remove_the_lock() {
        let locker = Locker::new();
        let keys: Vec<String> = (0..10_000).map(|id| id.to_string()).collect();
        let claim_all = || {
            keys.iter()
                .map(|key| locker.claim(key).0)
                .collect::<Vec<_>>()
        };
        let (first, second) = (claim_all(), claim_all());
        let together = Barrier::new(2);

        // Each key's two claims go at the same moment, on two threads.
        std::thread::scope(|scope| {
            for claims in [first, second] {
                scope.spawn(|| {
                    for claim in claims {
                        together.wait();
                        drop(claim);
                    }
                });
            }
        });

        assert_eq!(locker.lock_registry().len(), 0, "locks left in the map");
    }
}
