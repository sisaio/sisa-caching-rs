//! The per-key locks `get_or_set` loads under.

use std::{
    any::Any,
    collections::HashMap,
    sync::{
        Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

use tokio::sync::{Mutex, OwnedMutexGuard};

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
            locks.remove(&self.key)
        } else {
            None
        };

        // A shared value goes with the mutex, and is freed once the map is unlocked.
        drop(locks);
        drop(removed);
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
/// It also keeps whether the store's last read and last write inside `get_or_set` failed, so a
/// run of failures logs once.
///
/// And it counts the changes to each slot of keys (a `set`, a removal, or another node's
/// invalidation), so `get_or_set` can tell that a key changed while it loaded and not store what
/// it loaded over the change. Keys share 64 slots, so a change to one key also stops a load of
/// another now and then, which only costs that load its write.
#[derive(Debug)]
pub struct Locker {
    locks: StdMutex<HashMap<String, Arc<KeyMutex>>>,
    pub(crate) reads_failing: AtomicBool,
    pub(crate) writes_failing: AtomicBool,
    changes: [AtomicU64; CHANGE_SLOTS],
}

/// How many counters [`Locker::changes`] spreads the keys over.
const CHANGE_SLOTS: usize = 64;

// Arrays of over 32 items have no `Default`.
impl Default for Locker {
    fn default() -> Self {
        Self {
            locks: StdMutex::default(),
            reads_failing: AtomicBool::default(),
            writes_failing: AtomicBool::default(),
            changes: std::array::from_fn(|_| AtomicU64::default()),
        }
    }
}

impl Locker {
    /// An empty locker, the same as `Locker::default()`.
    pub fn new() -> Self {
        Self::default()
    }

    /// How many times `key`'s slot has changed: read before a load and again after it.
    pub fn changes(&self, key: &str) -> u64 {
        self.slot(key).load(Ordering::SeqCst)
    }

    /// Counts a change to `key`. A store calls it before it writes or removes the key, so a load
    /// that checks after its own write either sees the change or is overwritten by it.
    pub fn changed(&self, key: &str) {
        self.slot(key).fetch_add(1, Ordering::SeqCst);
    }

    /// Counts a change to every key, for a removal by prefix, a clear, or a lost invalidation.
    pub fn changed_all(&self) {
        for slot in &self.changes {
            slot.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// FxHash's step, as in rustc-hash 1, and as the memory store picks its maps: a keyed hash
    /// costs every `set` and removal about 9 ns more, and a key chosen to share a slot only
    /// costs a load its write.
    fn slot(&self, key: &str) -> &AtomicU64 {
        let hash = key.as_bytes().chunks(8).fold(0_u64, |hash, chunk| {
            let mut word = [0; 8];

            word[..chunk.len()].copy_from_slice(chunk);
            (hash.rotate_left(5) ^ u64::from_le_bytes(word)).wrapping_mul(0x517c_c1b7_2722_0a95)
        });

        // The multiply mixes the high bits best, so they pick the slot.
        &self.changes[((u128::from(hash) * CHANGE_SLOTS as u128) >> 64) as usize]
    }

    /// Waits for, then holds, the lock for `key` until the guard is dropped.
    pub async fn lock(&self, key: &str) -> KeyGuard<'_> {
        let (claim, mutex) = self.claim(key);
        let guard = mutex.lock_owned().await;

        KeyGuard { guard, claim }
    }

    /// Takes the lock for `key` only if it is free right now.
    pub fn try_lock(&self, key: &str) -> Option<KeyGuard<'_>> {
        let (claim, mutex) = self.claim(key);
        let guard = mutex.try_lock_owned().ok()?;

        Some(KeyGuard { guard, claim })
    }

    /// A share of `key`'s mutex, and the mutex to lock.
    fn claim(&self, key: &str) -> (Claim<'_>, Arc<KeyMutex>) {
        let mutex = Arc::clone(self.lock_registry().entry(key.to_owned()).or_default());
        let claim = Claim {
            locker: self,
            key: key.to_owned(),
            mutex: Some(Arc::clone(&mutex)),
        };

        (claim, mutex)
    }

    fn lock_registry(&self) -> StdMutexGuard<'_, HashMap<String, Arc<KeyMutex>>> {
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
