use std::{future::Future, time::Instant};

use crate::{
    cache::{CacheEntry, CacheError, CacheOptions, CacheValue, KeyPrefix},
    clock::Clock,
    failure_log::FailureLog,
    locker::{Completion, KeyGuard, Locker},
    metrics::METRICS,
    settings::CacheSettings,
};

/// Counts a failed store call in [`METRICS`], and logs the failures and successes `log` picks.
fn record_outcome<S, T>(
    store: &S,
    operation: &'static str,
    log: &FailureLog,
    result: &Result<T, S::Error>,
) where
    S: CacheStore + ?Sized,
{
    match result {
        Err(error) => {
            METRICS.failed(store.name(), operation);

            if log.failed() {
                tracing::warn!(store = %store.name(), operation, %error, "store calls are failing; get_or_set counts each failure and warns once a minute at most");
            }
        }
        Ok(_) => {
            if log.worked() {
                tracing::info!(store = %store.name(), operation, "store calls work again");
            }
        }
    }
}

/// The entry a write of `value` stores, with `options` checked and the store's default TTL.
fn entry<S, CV>(
    store: &S,
    value: CV,
    options: Option<CacheOptions>,
) -> Result<CacheEntry<CV>, CacheError>
where
    S: CacheStore + ?Sized,
    CV: CacheValue,
{
    let options = options.unwrap_or_default();

    options.validate()?;

    let ttl = options.ttl().or(store.cache_settings().default_ttl());

    Ok(CacheEntry::new(value, store.clock().now(), ttl))
}

/// The body of `get_or_set`, under the store's own locks and clock.
///
/// Runs in a `cache get_or_set` debug span with the full key, and records each load's duration and
/// each failed store call in [`METRICS`]. Its warnings name the store, not the key: the span shows
/// the key once debug is on.
#[tracing::instrument(level = "debug", name = "cache get_or_set", skip_all, fields(key = %store.name().format_key(key)))]
async fn get_or_set_with_lock<S, CV, F, Fut, E>(
    store: &S,
    key: &str,
    load: F,
    options: Option<CacheOptions>,
) -> Result<CV, E>
where
    S: CacheStore + ?Sized,
    CV: CacheValue,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<CV, E>> + Send,
    E: Send,
{
    let (settings, locker, clock) = (store.cache_settings(), store.locker(), store.clock());
    let refresh_threshold = options
        .as_ref()
        .and_then(CacheOptions::refresh_threshold)
        .or(settings.refresh_threshold);
    // Loads, records how long it took, and stores what it got, unless the key changed meanwhile:
    // what it loaded may be from before that change, and storing it would undo the change. When
    // the store can't keep it, it leaves it on the key's lock, if it holds that lock, for the
    // callers waiting behind it.
    let load_and_set = async move |guard: Option<&mut KeyGuard<'_>>| {
        let mut watch = locker.watch(key);
        let started = Instant::now();
        let loaded = load().await;
        let finished = Instant::now();

        METRICS.loaded(store.name(), finished - started, loaded.is_ok());

        if let Ok(value) = &loaded
            && !watch.changed()
        {
            let entry = entry(store, value.clone(), options);
            // Options out of range write nothing, so there is nothing to take back.
            let writes = entry.is_ok();
            let stored = match entry {
                Ok(entry) => {
                    watch.expect_write();
                    let result = store.set_entry(key, entry).await;
                    if S::write_completion(result.as_ref().err()) == Completion::Counted {
                        watch.expect_write();
                    }
                    result
                }
                Err(error) => Err(error.into()),
            };

            record_outcome(store, "set", &locker.failed_writes, &stored);

            // A change that came between the check and the write: its write or removal may have
            // landed first, so this one goes again. Stores count both the start and the
            // completion, since an earlier write can finish while the loader is running.
            if watch.changed() {
                let cleanup = match &stored {
                    Ok(()) => true,
                    Err(error) => writes && !store.rejected_load(key, error).await,
                };
                if cleanup && let Err(error) = store.remove(key).await {
                    tracing::warn!(store = %store.name(), %error, "could not remove a loaded value written while its key changed; it may be older than the change, and stays until it expires");
                }
            } else if stored.is_err()
                && let Some(guard) = guard
            {
                guard.share(value.clone(), finished);
            }
        }

        loaded
    };

    // Reads the entry of `key`, the one key this call is for, and records a failed read.
    let read_entry = async || {
        let outcome = store.get_entry::<CV>(key).await;

        record_outcome(store, "get", &locker.failed_reads, &outcome);
        outcome
    };
    let needs_refresh = |entry: &CacheEntry<CV>| {
        refresh_threshold.is_some_and(|threshold| entry.is_refresh_due(clock.now(), threshold))
    };

    let due_entry = match read_entry().await {
        Ok(Some(entry)) if !needs_refresh(&entry) => return Ok(entry.value),
        Ok(Some(entry)) => Some(entry),
        _ => None,
    };

    // The rest holds the lock, the loader and the write, so it goes on the heap: a hit never
    // builds or moves it.
    Box::pin(async move {
        if let Some(entry) = due_entry {
            // One caller refreshes; the rest are served the cached value meanwhile.
            let Some(_guard) = locker.try_lock(key) else {
                return Ok(entry.value);
            };

            // Another caller may have refreshed it between this one's read and its lock.
            if let Ok(Some(current)) = read_entry().await
                && !needs_refresh(&current)
            {
                return Ok(current.value);
            }

            return match load_and_set(None).await {
                // The cached value only while the store still holds it: the load may have
                // outlasted its TTL or the store's local TTL, or a write may have removed it.
                Err(error) => match read_entry().await {
                    Ok(Some(cached)) => {
                        tracing::warn!(store = %store.name(), "refresh failed; serving the cached value");

                        Ok(cached.value)
                    }
                    _ => Err(error),
                },
                loaded => loaded,
            };
        }

        // Taken after the read, which a hit returns before: a value loaded since is no older than
        // what that read would have found.
        let called = Instant::now();
        let mut guard = match settings.lock_timeout() {
            Some(timeout) => match tokio::time::timeout(timeout, locker.lock(key)).await {
                Ok(guard) => Some(guard),
                Err(_) => {
                    // Another caller's load is still running: this one loads too, without the lock.
                    tracing::warn!(store = %store.name(), ?timeout, "lock wait timed out; loading without the lock");

                    None
                }
            },
            None => Some(locker.lock(key).await),
        };

        // The caller this one waited behind may have loaded the value and left it here, as when
        // the store couldn't keep it: taking it spares the store a read and the loader a call.
        if let Some(value) = guard.as_ref().and_then(|guard| guard.shared::<CV>(called)) {
            return Ok(value);
        }

        // Another caller may have stored the value while this one waited. On a value of another
        // type, data that doesn't decode, or a store that can't be reached, the loaded value is
        // stored over whatever is there.
        match read_entry().await {
            Ok(Some(entry)) => Ok(entry.value),
            _ => load_and_set(guard.as_mut()).await,
        }
    })
    .await
}

/// A named store that holds values of any [`CacheValue`] type under string keys. The type is
/// named on each call, so one store serves every type an application caches.
///
/// A key is any string, such as `"user:42"` or `&format!("user:v1:{id}")`; levels are separated by
/// `:`, and `remove_prefix` removes whole levels. [`CacheKey`](crate::CacheKey) builds a
/// checked one.
///
/// Since each call names its value type, the trait can't be used as `dyn CacheStore`. To pick a
/// store at startup, such as memory in development and the hybrid in production, write the code
/// that uses the cache generic over `C: CacheStore`, or wrap the stores you use in an enum:
///
/// ```
/// use serde::{Deserialize, Serialize};
/// use sisa_caching_core::CacheStore;
///
/// // What a cached value needs: `Clone`, and serde's two derives.
/// #[derive(Clone, Serialize, Deserialize)]
/// struct User {
///     id: u64,
///     name: String,
/// }
///
/// // The same code runs on the memory, Redis and hybrid stores.
/// struct Users<C> {
///     cache: C,
/// }
///
/// impl<C: CacheStore> Users<C> {
///     async fn get(&self, id: u64) -> Result<User, std::io::Error> {
///         self.cache
///             .get_or_set(&format!("user:v1:{id}"), || load_user(id), None)
///             .await
///     }
///
///     async fn forget(&self, id: u64) -> Result<bool, C::Error> {
///         self.cache.remove(&format!("user:v1:{id}")).await
///     }
/// }
///
/// async fn load_user(id: u64) -> Result<User, std::io::Error> {
///     Ok(User { id, name: "Ada".to_string() })
/// }
/// ```
///
/// Only the memory, Redis and hybrid stores implement it, so a later release can add a method
/// without breaking code that uses a store. The `Sealed` trait it needs is public only so those
/// crates can reach it; implementing it elsewhere isn't supported and may break in any release.
pub trait CacheStore: crate::sealed::Sealed + Send + Sync {
    /// What the store's calls fail with. Every [`CacheError`] converts into it.
    type Error: From<CacheError> + std::error::Error + Send + Sync + 'static;

    /// The clock `set` and `get_or_set` read the time from: a type, not a `dyn Clock`, so those
    /// reads compile to direct calls.
    #[doc(hidden)]
    type Clock: Clock;

    /// The store's name, written in front of every key it stores.
    fn name(&self) -> &KeyPrefix;

    /// The store's TTL, refresh-ahead and lock settings. A hybrid store returns its own, which
    /// both of its layers follow.
    fn cache_settings(&self) -> &CacheSettings;

    /// The per-key locks `get_or_set` loads under, which also keep whether its store calls are
    /// failing. A store holds a `Locker::default()` of its own, which its clones share, and
    /// returns it here: the locks go by the key alone, so a store must never share its `Locker`
    /// with another.
    #[doc(hidden)]
    fn locker(&self) -> &Locker;

    /// Whether this store counted a second change for a completed write. Keep the
    /// single count for stores built against an earlier version of core.
    #[doc(hidden)]
    fn write_completion(_error: Option<&Self::Error>) -> Completion {
        Completion::Legacy
    }

    /// Where `set` and `get_or_set` read the time.
    #[doc(hidden)]
    fn clock(&self) -> &Self::Clock;

    /// The entry under `key` as a `CV`, or `None` when it is missing or expired. The memory store
    /// fails with [`CacheError::TypeMismatch`] when it holds another Rust type there. The Redis
    /// store decodes its JSON into `CV`, so another type whose fields fit reads it too, and JSON
    /// that doesn't fit is an error. The entry is as it was when looked up: it can expire while
    /// a slow `Clone` of its value, or its decoding, runs.
    fn get_entry<CV: CacheValue>(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<CacheEntry<CV>>, Self::Error>> + Send;

    /// The value under `key` as a `CV`, or `None` when it is missing or expired.
    fn get<CV: CacheValue>(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<CV>, Self::Error>> + Send {
        async move { Ok(self.get_entry::<CV>(key).await?.map(|entry| entry.value)) }
    }

    /// Stores `value` under `key`, replacing what is there. `options` sets this write's TTL;
    /// `None` uses the store's default TTL, and their refresh threshold, which only `get_or_set`
    /// reads, changes nothing here. Fails when the options are out of range, such as a TTL over
    /// 365 days.
    ///
    /// ```
    /// use std::time::Duration;
    /// use sisa_caching_core::{CacheOptions, CacheStore};
    ///
    /// async fn start_session<C: CacheStore>(cache: &C, token: &str) -> Result<(), C::Error> {
    ///     // The store's default TTL.
    ///     cache.set("settings:theme", "dark".to_string(), None).await?;
    ///     // A TTL of its own.
    ///     let fifteen_minutes = CacheOptions::with_ttl(Duration::from_secs(15 * 60));
    ///     cache.set(&format!("session:{token}"), true, fifteen_minutes).await?;
    ///
    ///     let theme = cache.get::<String>("settings:theme").await?;
    ///     assert_eq!(theme.as_deref(), Some("dark"));
    ///     Ok(())
    /// }
    /// ```
    fn set<CV: CacheValue>(
        &self,
        key: &str,
        value: CV,
        options: impl Into<Option<CacheOptions>> + Send,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async move {
            let entry = entry(self, value, options.into())?;

            self.set_entry(key, entry).await
        }
    }

    /// Stores `entry` as it is: its creation time and TTL are kept, and it expires when the entry
    /// does, not after this store's default TTL. A store may hold it for less, as a hybrid store's
    /// local layer does for `local.ttl_secs`. `get_entry` from one store and `set_entry` into
    /// another copies an entry without changing it. As with `set`, a `get_or_set` loading the key
    /// meanwhile doesn't store over it.
    fn set_entry<CV: CacheValue>(
        &self,
        key: &str,
        entry: CacheEntry<CV>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Returns the value under `key`, or runs `load` when there is none, then stores and returns
    /// what it gives. Of the callers on this store and its clones, one per key runs `load`; the
    /// others wait for it and get what it stored, or after `lock_timeout_ms` run `load` too. Other
    /// stores, such as those in other processes, load on their own. When the key is set or removed
    /// on this store or its clones while `load` runs, or a hybrid store hears of another node's
    /// change to it, the loaded value is returned but not stored, since it may be from before the
    /// change. A change that lands while the loaded value is being written makes the call remove
    /// that value again; when the call is dropped before it can, as on the caller's timeout, or the
    /// removal fails, the loaded value stays until it expires. A change on another node that this
    /// one hears of only after the write can still be overwritten. With a refresh threshold, from
    /// `options` or else the store's `refresh_threshold`, a value past that share of its TTL is
    /// loaded again by one caller, while the others get the cached value; if that load fails, its
    /// caller gets the cached value as long as the store still holds it.
    ///
    /// ```
    /// use std::time::Duration;
    /// use serde::{Deserialize, Serialize};
    /// use sisa_caching_core::{CacheOptions, CacheStore};
    ///
    /// #[derive(Clone, Serialize, Deserialize)]
    /// struct User {
    ///     id: u64,
    ///     name: String,
    /// }
    ///
    /// #[derive(Debug)]
    /// struct DbError;
    ///
    /// async fn query_user(id: u64) -> Result<User, DbError> {
    ///     Ok(User { id, name: "Ada".to_string() })
    /// }
    ///
    /// // On a miss, a failed query comes back as it is, and nothing is cached.
    /// async fn user<C: CacheStore>(cache: &C, id: u64) -> Result<User, DbError> {
    ///     let five_minutes = CacheOptions::with_ttl(Duration::from_secs(300));
    ///
    ///     cache
    ///         .get_or_set(&format!("user:v1:{id}"), || query_user(id), five_minutes)
    ///         .await
    /// }
    /// ```
    ///
    /// When the key holds something it can't read as `CV`, such as another type or JSON that no
    /// longer fits after a field was added without `#[serde(default)]`, it loads and stores the
    /// loaded value over it. When a field is renamed or changes type, or a value keeps its shape
    /// but changes meaning, bump the version in its key (`user:v1` to `user:v2`, see
    /// [`CacheKey`](crate::CacheKey)); otherwise the old and new versions of a rolling deploy
    /// replace each other's entries, or misread them.
    ///
    /// A store call that fails inside it doesn't fail the call, since it returns the loader's
    /// error type: a failed read loads, and a failed store returns the loaded value without
    /// caching it. The callers that were already waiting for that load get the value too, so
    /// while the server is down or refuses writes, one call per key at a time runs `load`, as
    /// when it works; a call that comes after the load runs it again. Each failure counts in
    /// `sisa.caching.errors`; the first of a run logs a warning, once a minute at most, and the
    /// success that ends it an info line. Options out of range, such as a TTL over 365 days, fail
    /// the store the same way.
    fn get_or_set<CV, F, Fut, E>(
        &self,
        key: &str,
        load: F,
        options: impl Into<Option<CacheOptions>> + Send,
    ) -> impl Future<Output = Result<CV, E>> + Send
    where
        CV: CacheValue,
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<CV, E>> + Send,
        E: Send,
    {
        get_or_set_with_lock(self, key, load, options.into())
    }

    /// Removes `key`, and returns whether it was there.
    fn remove(&self, key: &str) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Removes every key under `prefix`, matched by whole levels (`user` removes `user:42`, not
    /// `users:42`, nor the key `user` itself), and returns how many. Fails with
    /// [`CacheError::InvalidKey`] when `prefix` is empty or has an empty level.
    ///
    /// It visits every key the store holds, not only those under `prefix`: a memory store walks
    /// all its entries, and a Redis store runs `SCAN` over the whole database on each primary. A
    /// hybrid store walks Redis once and the memory layer of every node, and reads in progress on
    /// those nodes keep no local copy. Use [`remove`](Self::remove) for keys you can name.
    ///
    /// ```
    /// use sisa_caching_core::CacheStore;
    ///
    /// // `User` changed shape and its keys moved to `user:v2`: drop the old entries.
    /// async fn drop_old_users<C: CacheStore>(cache: &C) -> Result<usize, C::Error> {
    ///     cache.remove_prefix("user:v1").await
    /// }
    /// ```
    fn remove_prefix(
        &self,
        prefix: &str,
    ) -> impl Future<Output = Result<usize, Self::Error>> + Send;

    /// Removes every key in this store, and nothing outside it.
    fn clear(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;
}
