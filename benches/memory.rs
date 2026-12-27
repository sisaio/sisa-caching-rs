//! The in-memory store's reads and writes, alone and from many tasks at once, and the calls that
//! walk every entry of a large store.

#![expect(
    clippy::unwrap_used,
    reason = "benchmarks unwrap: a failure should panic"
)]

use std::{
    hint::black_box,
    ops::Range,
    time::{Duration, Instant},
};

use criterion::{BenchmarkId, Criterion, SamplingMode, criterion_group, criterion_main};
use futures_util::FutureExt;
use sisa_caching_benches::{User, key, meter_provider, time_every_call, user};
use sisa_caching_core::{
    cache::{CacheOptions, CacheStore},
    clock::Clock,
};
use sisa_caching_memory::{settings::InMemoryCacheSettings, store::InMemoryCacheStore};
use sisa_caching_testing::ManualClock;
use tokio::runtime::Runtime;

fn store(shards: usize) -> InMemoryCacheStore {
    InMemoryCacheStore::new("app")
        .unwrap()
        .with_settings({
            let mut settings = InMemoryCacheSettings::default();
            settings.memory.shards = Some(shards);
            settings
        })
        .unwrap()
}

/// Writes a user under each id, expiring after `ttl` if one is given.
fn fill<C: Clock>(
    runtime: &Runtime,
    store: &InMemoryCacheStore<C>,
    ids: Range<u64>,
    ttl: Option<Duration>,
) {
    let options = ttl.map(CacheOptions::with_ttl);

    runtime.block_on(async {
        for id in ids {
            store
                .set(&key(id), user(id), options.clone())
                .await
                .unwrap();
        }
    });
}

fn single(criterion: &mut Criterion) {
    meter_provider();

    let runtime = Runtime::new().unwrap();
    let mut group = criterion.benchmark_group("memory");

    time_every_call(&mut group, &runtime, &store(1), "hit");
    group.finish();
}

/// Eight tasks reading different keys, through one map or sixteen.
fn parallel(criterion: &mut Criterion) {
    meter_provider();

    const TASKS: u64 = 8;

    let runtime = Runtime::new().unwrap();
    let mut group = criterion.benchmark_group("memory 8 tasks");

    for shards in [1, 16] {
        let store = store(shards);

        fill(&runtime, &store, 0..TASKS, Some(Duration::from_secs(3600)));

        group.bench_function(BenchmarkId::new("get hit, shards", shards), |bencher| {
            bencher.to_async(&runtime).iter_custom(|iters| {
                let store = store.clone();

                async move {
                    let keys: Vec<_> = (0..TASKS).map(key).collect();
                    let start = Instant::now();
                    let tasks: Vec<_> = keys
                        .into_iter()
                        .map(|key| {
                            let store = store.clone();

                            tokio::spawn(async move {
                                for _ in 0..iters {
                                    black_box(store.get::<User>(&key).await.unwrap());
                                }
                            })
                        })
                        .collect();

                    for task in tasks {
                        task.await.unwrap();
                    }
                    // Per read across all tasks, so more reads in parallel shows as less time.
                    start.elapsed() / TASKS as u32
                }
            });
        });
    }
    group.finish();
}

/// The calls that walk every entry, at a million entries. Each locks one map at a time, and holds
/// the thread it runs on until it is done.
fn large(criterion: &mut Criterion) {
    meter_provider();

    const ENTRIES: u64 = 1_000_000;

    let runtime = Runtime::new().unwrap();
    let mut group = criterion.benchmark_group("memory 1M entries");

    // Each call takes milliseconds, and some need a full store rebuilt before them.
    group
        .sample_size(10)
        .sampling_mode(SamplingMode::Flat)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    let filled = store(1);

    fill(&runtime, &filled, 0..ENTRIES, None);
    group.bench_function("remove_prefix, nothing matches", |bencher| {
        bencher
            .to_async(&runtime)
            .iter(async || filled.remove_prefix(black_box("other")).await.unwrap());
    });
    group.bench_function("purge, nothing expired", |bencher| {
        bencher.iter(|| filled.purge())
    });
    drop(filled);

    group.bench_function("purge, every entry expired", |bencher| {
        bencher.iter_custom(|iters| {
            let mut total = Duration::ZERO;

            for _ in 0..iters {
                let clock = ManualClock::new();
                let expired = store(1).with_clock(clock.clone());

                fill(&runtime, &expired, 0..ENTRIES, Some(Duration::from_secs(1)));
                clock.advance(Duration::from_secs(2));

                let start = Instant::now();

                black_box(expired.purge());
                total += start.elapsed();
            }
            total
        });
    });

    // A trim leaves nine tenths of the cap, so each timed write first tops the store up to it. The
    // write runs outside the runtime, where it runs its trim itself; inside one, the trim runs on
    // the blocking pool and the write doesn't wait for it.
    let full = InMemoryCacheStore::new("app")
        .unwrap()
        .with_settings({
            let mut settings = InMemoryCacheSettings::default();
            settings.memory.max_entries = Some(ENTRIES as usize);
            settings
        })
        .unwrap();
    let mut next = ENTRIES - ENTRIES / 10;

    fill(&runtime, &full, 0..next, None);
    group.bench_function("set that trims", |bencher| {
        bencher.iter_custom(|iters| {
            let mut total = Duration::ZERO;

            for _ in 0..iters {
                fill(&runtime, &full, next..next + ENTRIES / 10, None);
                next += ENTRIES / 10;

                let (over, value) = (key(next), user(next));
                let start = Instant::now();

                full.set(&over, value, None)
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                total += start.elapsed();
                next += 1;
            }
            total
        });
    });
    group.finish();
}

/// One long-running loader keeps its claim across a burst of short loads.
fn prefix_after_burst(criterion: &mut Criterion) {
    let locker = sisa_caching_core::locker::Locker::new();
    let _held = locker.watch("user:42");
    let prefix = sisa_caching_core::KeyPrefix::new("other").unwrap();
    let burst: Vec<_> = (0..100_000)
        .map(|id| locker.watch(&id.to_string()))
        .collect();

    drop(burst);
    criterion.bench_function("memory/prefix change after 100k claims", |bencher| {
        bencher.iter(|| locker.changed_prefix(black_box(&prefix)));
    });
}

criterion_group! {
    name = benches;
    config = sisa_caching_benches::criterion();
    targets = single, parallel, large, prefix_after_burst
}
criterion_main!(benches);
