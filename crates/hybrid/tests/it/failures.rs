//! Writes that fail, panic, or whose caller gives up half way: the other nodes must still hear of
//! them, since the distributed store may have applied them anyway.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures_util::FutureExt;

use crate::common::{WRITES, Write, backplane, fast_retries, key, local_value, memory, start};
use sisa_caching_core::{
    cache::{CacheEntry, CacheError, CacheStore, CacheValue, KeyPrefix},
    clock::{Clock, SystemClock},
    locker::{Completion, Locker},
    settings::CacheSettings,
};
use sisa_caching_hybrid::{error::HybridCacheError, store::HybridCacheStore};
use sisa_caching_memory::store::InMemoryCacheStore;
use sisa_caching_testing::{Logs, Redis, eventually};
use tokio::sync::Semaphore;

/// A started node over `distributed` whose heartbeats are a minute apart. A write that isn't
/// published shows as a missing number at its writer's next heartbeat, which clears the other
/// nodes: with the default of 1 s, these tests couldn't tell that clear from the invalidation.
async fn node<D: CacheStore + 'static>(distributed: D, redis: &Redis) -> HybridCacheStore<D> {
    let mut settings = fast_retries();
    settings.worker.heartbeat_interval_ms = 60_000;
    settings.worker.heartbeat_timeout_ms = 120_000;

    start(HybridCacheStore::new(distributed, backplane(redis).await, &settings).unwrap()).await
}

/// Applies every write, then reports a failure, as a call that timed out after Redis applied it
/// would.
struct LostReplies(InMemoryCacheStore);

#[derive(Debug, thiserror::Error)]
enum LostReply {
    #[error("the reply was lost")]
    Lost,

    #[error(transparent)]
    Cache(#[from] CacheError),
}

// Lets this test store implement `CacheStore`.
impl sisa_caching_core::sealed::Sealed for LostReplies {}

// Applies each write, then reports it as failed.
impl CacheStore for LostReplies {
    type Error = LostReply;
    type Clock = SystemClock;

    fn name(&self) -> &KeyPrefix {
        self.0.name()
    }

    fn cache_settings(&self) -> &CacheSettings {
        self.0.cache_settings()
    }

    fn locker(&self) -> &Locker {
        self.0.locker()
    }

    fn clock(&self) -> &SystemClock {
        self.0.clock()
    }

    async fn get_entry<CV: CacheValue>(
        &self,
        key: &str,
    ) -> Result<Option<CacheEntry<CV>>, LostReply> {
        Ok(self.0.get_entry(key).await?)
    }

    async fn set_entry<CV: CacheValue>(
        &self,
        key: &str,
        entry: CacheEntry<CV>,
    ) -> Result<(), LostReply> {
        self.0.set_entry(key, entry).await?;

        Err(LostReply::Lost)
    }

    async fn remove(&self, key: &str) -> Result<bool, LostReply> {
        self.0.remove(key).await?;

        Err(LostReply::Lost)
    }

    async fn remove_prefix(&self, prefix: &str) -> Result<usize, LostReply> {
        self.0.remove_prefix(prefix).await?;

        Err(LostReply::Lost)
    }

    async fn clear(&self) -> Result<(), LostReply> {
        self.0.clear().await?;

        Err(LostReply::Lost)
    }
}

#[tokio::test]
async fn a_failed_write_still_evicts_on_every_other_node_and_its_own_keeps_what_it_wrote() {
    let redis = Redis::start().await;

    for write in WRITES {
        let shared = memory("users");
        let writer = node(LostReplies(shared.clone()), &redis).await;
        let reader = node(shared.clone(), &redis).await;

        shared.set(&key(1), "old".to_owned(), None).await.unwrap();
        writer.get::<String>(&key(1)).await.unwrap();
        reader.get::<String>(&key(1)).await.unwrap();

        assert!(
            write.run(&writer).await.is_err(),
            "{write:?}: the caller sees the failure"
        );
        // A prefix's copies are removed on the blocking pool, after the call returns.
        eventually(
            &format!("{write:?}: the writer keeps only what it wrote"),
            async || local_value(&writer, &key(1)).await.as_deref() == write.result(),
        )
        .await;
        eventually(
            &format!("{write:?}: the reader drops its copy"),
            async || local_value(&reader, &key(1)).await.is_none(),
        )
        .await;
    }
}

/// Points where a [`GatedStore`] write stops until the test lets it go on.
struct Gate {
    /// Stop before writing.
    before: AtomicBool,
    /// Stop after writing.
    after: AtomicBool,
    /// Panic after writing.
    panic: AtomicBool,
    /// Fail instead of writing.
    refuse: AtomicBool,
    started: Semaphore,
    written: Semaphore,
    release: Semaphore,
}

// No stops and no permits, so writes go straight through.
impl Default for Gate {
    fn default() -> Self {
        Self {
            before: AtomicBool::new(false),
            after: AtomicBool::new(false),
            panic: AtomicBool::new(false),
            refuse: AtomicBool::new(false),
            started: Semaphore::new(0),
            written: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}

/// A memory store whose writes pass through a [`Gate`]. Not `Clone`: the hybrid store must keep
/// its distributed store alive itself.
struct GatedStore {
    inner: InMemoryCacheStore,
    /// Counts each change before the gate, as the real stores count theirs first.
    locker: Locker,
    gate: Arc<Gate>,
}

impl GatedStore {
    async fn write<T>(
        &self,
        write: impl Future<Output = Result<T, CacheError>>,
    ) -> Result<T, CacheError> {
        self.gate.started.add_permits(1);

        if self.gate.before.load(Ordering::SeqCst) {
            self.gate.release.acquire().await.unwrap().forget();
        }

        if self.gate.refuse.load(Ordering::SeqCst) {
            return Err(CacheError::InvalidKey("refused".to_owned()));
        }

        let result = write.await;

        self.gate.written.add_permits(1);
        assert!(
            !self.gate.panic.load(Ordering::SeqCst),
            "the store panicked after writing"
        );

        if self.gate.after.load(Ordering::SeqCst) {
            self.gate.release.acquire().await.unwrap().forget();
        }

        result
    }
}

// Lets this test store implement `CacheStore`.
impl sisa_caching_core::sealed::Sealed for GatedStore {}

// The memory store's API, with each write held at the gate's points.
impl CacheStore for GatedStore {
    type Error = CacheError;
    type Clock = SystemClock;

    fn name(&self) -> &KeyPrefix {
        self.inner.name()
    }

    fn cache_settings(&self) -> &CacheSettings {
        self.inner.cache_settings()
    }

    fn write_completion(error: Option<&Self::Error>) -> Completion {
        if error.is_some() {
            Completion::Rejected
        } else {
            Completion::Counted
        }
    }

    fn locker(&self) -> &Locker {
        &self.locker
    }

    fn clock(&self) -> &SystemClock {
        self.inner.clock()
    }

    async fn get_entry<CV: CacheValue>(
        &self,
        key: &str,
    ) -> Result<Option<CacheEntry<CV>>, CacheError> {
        self.inner.get_entry(key).await
    }

    async fn set_entry<CV: CacheValue>(
        &self,
        key: &str,
        entry: CacheEntry<CV>,
    ) -> Result<(), CacheError> {
        self.locker.changed(key);
        let result = self.write(self.inner.set_entry(key, entry)).await;
        if result.is_ok() {
            self.locker.changed(key);
        }
        result
    }

    async fn remove(&self, key: &str) -> Result<bool, CacheError> {
        self.locker.changed(key);
        self.write(self.inner.remove(key)).await
    }

    async fn remove_prefix(&self, prefix: &str) -> Result<usize, CacheError> {
        self.locker.changed_all();
        self.write(self.inner.remove_prefix(prefix)).await
    }

    async fn clear(&self) -> Result<(), CacheError> {
        self.locker.changed_all();
        self.write(self.inner.clear()).await
    }
}

type GatedNode = HybridCacheStore<GatedStore>;
type Reader = HybridCacheStore<InMemoryCacheStore>;

/// A writer whose writes pass through `gate`, and a reader on the same stores. Both hold a copy
/// of `user:1` = `old`.
async fn writer_and_reader(gate: &Arc<Gate>, redis: &Redis) -> (GatedNode, Reader) {
    let shared = memory("users");

    shared.set(&key(1), "old".to_owned(), None).await.unwrap();

    let distributed = GatedStore {
        inner: shared.clone(),
        locker: Locker::new(),
        gate: gate.clone(),
    };
    let writer = node(distributed, redis).await;
    let reader = node(shared, redis).await;

    writer.get::<String>(&key(1)).await.unwrap();
    reader.get::<String>(&key(1)).await.unwrap();

    (writer, reader)
}

/// Waits for one permit, so the test knows the write reached that point.
async fn reached(point: &Semaphore) {
    tokio::time::timeout(Duration::from_secs(2), point.acquire())
        .await
        .expect("the write reaches the point")
        .unwrap()
        .forget();
}

async fn reader_sees(reader: &Reader, expected: Option<&str>) {
    eventually("the reader drops its copy", async || {
        local_value(reader, &key(1)).await.is_none()
    })
    .await;
    assert_eq!(
        reader.get::<String>(&key(1)).await.unwrap().as_deref(),
        expected
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_whose_caller_gives_up_after_it_was_applied_still_reaches_other_nodes() {
    let redis = Redis::start().await;

    for write in WRITES {
        let gate = Arc::new(Gate::default());
        let (writer, reader) = writer_and_reader(&gate, &redis).await;

        gate.after.store(true, Ordering::SeqCst);

        let call = tokio::spawn({
            let writer = writer.clone();
            async move { write.run(&writer).await }
        });

        reached(&gate.written).await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        assert_eq!(
            writer.get::<String>(&key(1)).await.unwrap().as_deref(),
            write.result(),
            "{write:?}"
        );

        gate.release.add_permits(1);
        reader_sees(&reader, write.result()).await;

        // The writer copies distributed hits into its local layer again afterwards.
        writer.local_store().clear().await.unwrap();
        writer
            .distributed_store()
            .inner
            .set(&key(1), "later".to_owned(), None)
            .await
            .unwrap();
        writer.get::<String>(&key(1)).await.unwrap();
        assert_eq!(
            local_value(&writer, &key(1)).await.as_deref(),
            Some("later"),
            "{write:?}"
        );
    }
}

#[tokio::test]
async fn a_write_whose_caller_gives_up_before_it_was_applied_still_runs() {
    let redis = Redis::start().await;
    let gate = Arc::new(Gate::default());
    let (writer, _) = writer_and_reader(&gate, &redis).await;

    gate.before.store(true, Ordering::SeqCst);

    let call = tokio::spawn({
        let writer = writer.clone();
        async move { Write::Set.run(&writer).await }
    });

    reached(&gate.started).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    assert_eq!(
        writer.get::<String>(&key(1)).await.unwrap().as_deref(),
        Some("old")
    );

    gate.release.add_permits(1);
    reached(&gate.written).await;
    assert_eq!(
        writer.get::<String>(&key(1)).await.unwrap().as_deref(),
        Some("new")
    );
}

#[tokio::test]
async fn a_write_runs_to_the_end_after_its_last_handle_is_dropped() {
    let redis = Redis::start().await;
    let gate = Arc::new(Gate::default());
    let (writer, reader) = writer_and_reader(&gate, &redis).await;

    gate.after.store(true, Ordering::SeqCst);

    // The task owns the writer's last handle.
    let call = tokio::spawn(async move { Write::Set.run(&writer).await });

    reached(&gate.written).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());

    // The writer's worker stops with its last handle. Garnet can lose a message published while
    // another subscriber disconnects, so the write goes on once the worker's connection is gone.
    eventually("the writer's worker stops", async || {
        redis.subscriptions().await == 1
    })
    .await;

    gate.release.add_permits(1);
    reader_sees(&reader, Some("new")).await;
}

#[tokio::test]
async fn a_write_returns_without_waiting_for_its_publish_which_still_goes_out() {
    let redis = Redis::start().await;
    let gate = Arc::new(Gate::default());
    let (writer, reader) = writer_and_reader(&gate, &redis).await;

    // Frozen, the server holds the publish. A write that waited for it would take at least the
    // 500 ms reply timeout.
    redis.pause().await;
    tokio::time::timeout(Duration::from_millis(400), Write::Set.run(&writer))
        .await
        .expect("the write returns while its publish is held")
        .unwrap();
    assert_eq!(local_value(&reader, &key(1)).await.as_deref(), Some("old"));

    redis.unpause().await;
    reader_sees(&reader, Some("new")).await;
}

#[tokio::test]
async fn a_write_that_panics_returns_an_error_and_still_reaches_other_nodes() {
    let redis = Redis::start().await;
    let gate = Arc::new(Gate::default());
    let (writer, reader) = writer_and_reader(&gate, &redis).await;

    gate.panic.store(true, Ordering::SeqCst);

    assert!(matches!(
        Write::Set.run(&writer).await,
        Err(HybridCacheError::WriteStopped(_))
    ));
    // The value was written before the panic.
    reader_sees(&reader, Some("new")).await;
    assert_eq!(
        writer.get::<String>(&key(1)).await.unwrap().as_deref(),
        Some("new")
    );
}

fn gated(gate: &Arc<Gate>) -> Arc<GatedStore> {
    Arc::new(GatedStore {
        inner: memory("users"),
        locker: Locker::new(),
        gate: Arc::clone(gate),
    })
}

fn load(
    store: &Arc<GatedStore>,
    value: &'static str,
) -> impl Future<Output = String> + Send + 'static {
    let store = Arc::clone(store);

    async move {
        store
            .get_or_set(
                &key(1),
                async || Ok::<_, Infallible>(value.to_owned()),
                None,
            )
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn a_load_removes_what_it_wrote_when_the_key_changed_during_the_write() {
    for removal_fails in [false, true] {
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());
        let gate = Arc::new(Gate::default());
        let store = gated(&gate);

        gate.after.store(true, Ordering::SeqCst);

        let loading = tokio::spawn(load(&store, "loaded"));

        // The loaded value is written, then the key's change is counted: the change's own write
        // may have landed before it.
        reached(&gate.written).await;
        store.locker().changed(&key(1));
        gate.after.store(false, Ordering::SeqCst);
        gate.refuse.store(removal_fails, Ordering::SeqCst);
        gate.release.add_permits(1);

        assert_eq!(loading.await.unwrap(), "loaded");
        assert_eq!(
            store.get::<String>(&key(1)).await.unwrap().is_some(),
            removal_fails
        );
        assert_eq!(
            logs.lines()
                .iter()
                .filter(|line| line.contains("could not remove a loaded value"))
                .count(),
            usize::from(removal_fails)
        );
    }
}

#[tokio::test]
async fn a_call_made_after_a_load_ended_does_not_take_its_value() {
    let gate = Arc::new(Gate::default());
    let store = gated(&gate);

    gate.before.store(true, Ordering::SeqCst);

    let first = tokio::spawn(load(&store, "before"));

    // The first load is over and its write is on its way, to be refused.
    reached(&gate.started).await;

    let mut second = Box::pin(load(&store, "after"));

    assert!((&mut second).now_or_never().is_none(), "it waits its turn");
    gate.before.store(false, Ordering::SeqCst);
    gate.refuse.store(true, Ordering::SeqCst);
    gate.release.add_permits(1);

    assert_eq!(first.await.unwrap(), "before");
    assert_eq!(second.await, "after");
}

#[tokio::test]
async fn a_refused_write_is_not_kept_over_a_later_one() {
    let redis = Redis::start().await;
    let gate = Arc::new(Gate::default());
    let (writer, _reader) = writer_and_reader(&gate, &redis).await;

    gate.before.store(true, Ordering::SeqCst);

    let refused = tokio::spawn({
        let writer = writer.clone();

        async move { writer.set(&key(1), "refused".to_owned(), None).await }
    });

    reached(&gate.started).await;
    gate.before.store(false, Ordering::SeqCst);

    let later = CacheEntry::new("later".to_owned(), writer.clock().now(), None);

    writer.set_entry(&key(1), later).await.unwrap();
    gate.refuse.store(true, Ordering::SeqCst);
    gate.release.add_permits(1);

    assert!(refused.await.unwrap().is_err());
    assert_eq!(
        writer.get::<String>(&key(1)).await.unwrap().as_deref(),
        Some("later")
    );
}

#[tokio::test]
async fn a_load_does_not_overwrite_a_mutation_already_in_flight() {
    let redis = Redis::start().await;
    for write in WRITES {
        let gate = Arc::new(Gate::default());
        let writer = node(
            GatedStore {
                inner: memory("users"),
                locker: Locker::new(),
                gate: gate.clone(),
            },
            &redis,
        )
        .await;
        gate.before.store(true, Ordering::SeqCst);
        let other = writer.clone();
        let task = tokio::spawn(async move { write.run(&other).await.unwrap() });
        reached(&gate.started).await;

        let loaded = writer
            .get_or_set(
                &key(1),
                async || {
                    gate.before.store(false, Ordering::SeqCst);
                    gate.release.add_permits(1);
                    task.await.unwrap();
                    Ok::<_, Infallible>("old".to_owned())
                },
                None,
            )
            .await
            .unwrap();

        assert_eq!(loaded, "old");
        assert_eq!(
            writer.get::<String>(&key(1)).await.unwrap().as_deref(),
            write.result(),
            "{write:?}"
        );
    }
}

#[tokio::test]
async fn an_older_refusal_does_not_remove_a_successful_fill() {
    let gate = Arc::new(Gate::default());
    let store = gated(&gate);
    gate.before.store(true, Ordering::SeqCst);
    let older = tokio::spawn({
        let store = store.clone();
        async move { store.set(&key(1), "older".to_owned(), None).await }
    });
    reached(&gate.started).await;
    let fill = tokio::spawn(load(&store, "loaded"));
    reached(&gate.started).await;

    // Release the two writers in FIFO order, refusing only the first.
    gate.refuse.store(true, Ordering::SeqCst);
    gate.release.add_permits(1);
    assert!(older.await.unwrap().is_err());
    gate.refuse.store(false, Ordering::SeqCst);
    gate.before.store(false, Ordering::SeqCst);
    gate.release.add_permits(1);
    assert_eq!(fill.await.unwrap(), "loaded");
    assert_eq!(
        store.get::<String>(&key(1)).await.unwrap().as_deref(),
        Some("loaded")
    );
}

#[tokio::test]
async fn an_older_refusal_does_not_prevent_a_waiter_taking_a_refused_fill() {
    let gate = Arc::new(Gate::default());
    let store = gated(&gate);
    gate.before.store(true, Ordering::SeqCst);
    let older = tokio::spawn({
        let store = store.clone();
        async move { store.set(&key(1), "older".to_owned(), None).await }
    });
    reached(&gate.started).await;
    let mut waiter = Box::pin(load(&store, "duplicate"));
    let name = key(1);
    let fill = store.get_or_set(
        &name,
        async || {
            assert!((&mut waiter).now_or_never().is_none());
            Ok::<_, Infallible>("loaded".to_owned())
        },
        None,
    );
    let release = async {
        reached(&gate.started).await;
        gate.refuse.store(true, Ordering::SeqCst);
        gate.release.add_permits(1);
        assert!(older.await.unwrap().is_err());
        gate.before.store(false, Ordering::SeqCst);
        gate.release.add_permits(1);
    };
    let (result, ()) = tokio::join!(fill, release);
    assert_eq!(result.unwrap(), "loaded");
    assert_eq!(waiter.await, "loaded");
}

#[tokio::test]
async fn an_older_refusal_does_not_prevent_a_later_local_fallback() {
    let redis = Redis::start().await;
    let gate = Arc::new(Gate::default());
    let (writer, _reader) = writer_and_reader(&gate, &redis).await;
    gate.before.store(true, Ordering::SeqCst);
    gate.refuse.store(true, Ordering::SeqCst);
    let write = |value: &'static str| {
        let writer = writer.clone();
        tokio::spawn(async move { writer.set(&key(1), value.to_owned(), None).await })
    };
    let older = write("older");
    reached(&gate.started).await;
    let later = write("later");
    reached(&gate.started).await;
    gate.release.add_permits(1);
    assert!(older.await.unwrap().is_err());
    gate.release.add_permits(1);
    assert!(later.await.unwrap().is_err());
    assert_eq!(
        local_value(&writer, &key(1)).await.as_deref(),
        Some("later")
    );
}
