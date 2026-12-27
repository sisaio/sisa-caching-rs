//! The Redis store.

use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use redis::{Client, IntoConnectionInfo, aio::ConnectionManager};

use sisa_caching_core::{
    cache::{CacheEntry, CacheError, CacheStore, CacheValue, KEY_SEPARATOR, KeyPrefix},
    clock::{Clock, SystemClock},
    locker::{Completion, Locker},
    metrics::{Layer, METRICS, Reads},
    settings::CacheSettings,
};

use crate::{
    connection::{RedisConnection, connection_config},
    error::RedisCacheError,
    settings::RedisCacheSettings,
};

// A write can finish after a loader starts watching, even when its caller cancels
// while waiting for a reply. Count cancellation and ambiguous errors.
struct Mutation<F: Fn()>(Option<F>);

impl<F: Fn()> Mutation<F> {
    fn start(count: F) -> Self {
        count();
        Self(Some(count))
    }
}

impl<F: Fn()> Drop for Mutation<F> {
    fn drop(&mut self) {
        if let Some(count) = &self.0 {
            count();
        }
    }
}

const VALUE: &str = "value";
const CREATED_AT: &str = "created_at";
const TTL_MS: &str = "ttl_ms";

/// The longest TTL stored, in ms: half of what `PEXPIRE` takes, leaving room for the server's
/// clock. Anything longer, millions of years, is stored as no TTL.
const MAX_TTL_MS: u64 = i64::MAX as u64 / 2;

/// The JSON value and origin metadata of one entry's hash.
type StoredFields = (Option<Vec<u8>>, Option<u64>, Option<u64>);

/// Escapes the characters that `SCAN MATCH` reads as a pattern.
fn escape_glob(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());

    for character in text.chars() {
        if "*?[]\\".contains(character) {
            escaped.push('\\');
        }
        escaped.push(character);
    }

    escaped
}

/// The entry a hash's fields and its `PTTL` reply hold, counting its time left from
/// `requested_at`, or `None` when the key is missing or has expired.
fn stored_entry<CV: CacheValue>(
    (encoded_value, created_at_ms, ttl_ms): StoredFields,
    pttl_ms: i64,
    requested_at: SystemTime,
) -> serde_json::Result<Option<CacheEntry<CV>>> {
    // PTTL is -1 for a key without expiry and -2 for a missing one.
    let Some(encoded_value) = encoded_value.filter(|_| pttl_ms >= -1) else {
        return Ok(None);
    };
    // No expiry, or a deadline past what the platform's clock can hold, which never comes.
    let expires_at = u64::try_from(pttl_ms)
        .ok()
        .and_then(|ms| requested_at.checked_add(Duration::from_millis(ms)));
    // A creation time past what the platform's clock can hold, which only another writer can
    // store, reads as the epoch, as a missing one does.
    let created_at = created_at_ms
        .and_then(|ms| SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ms)))
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let entry = CacheEntry::new(
        serde_json::from_slice(&encoded_value)?,
        created_at,
        ttl_ms.map(Duration::from_millis),
    )
    .with_expires_at(expires_at);

    Ok((!entry.is_expired(SystemClock.now())).then_some(entry))
}

/// A store on a Redis-family server. One store holds values of every type as JSON; `get::<User>`
/// and `set(&key, user, None)` name the type per call. Reads decode the JSON into the type you
/// name, and nothing in Redis records a Rust type, so other languages can share the keys.
///
/// Connect it to a single server with a `ConnectionManager`, to a Redis Cluster with a
/// `ClusterConnection`, or behind Sentinel with a
/// [`SentinelConnection`](crate::connection::SentinelConnection). On a cluster, `remove_prefix`
/// and `clear` scan every primary.
#[derive(Clone)]
pub struct RedisCacheStore<Conn = ConnectionManager>
where
    Conn: RedisConnection,
{
    conn: Conn,
    name: KeyPrefix,
    settings: RedisCacheSettings,
    locker: Arc<Locker>,
    reads: &'static Reads,
}

// Shows the name and the settings; never the connection or a value.
impl<Conn: RedisConnection> std::fmt::Debug for RedisCacheStore<Conn> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedisCacheStore")
            .field("name", &self.name)
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl<Conn> RedisCacheStore<Conn>
where
    Conn: RedisConnection,
{
    /// A store named `name`, such as `app` or `tenant:eu`, on `conn`. Fails with
    /// [`CacheError::InvalidKey`] when the name is empty or has an empty level. A
    /// `ConnectionManager` reconnects after a lost connection.
    ///
    /// On a Redis Cluster, give it a cluster connection. The client finds the other nodes from the
    /// one it is given:
    ///
    /// ```no_run
    /// use sisa_caching_redis::{RedisCacheStore, redis::cluster::ClusterClient};
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = ClusterClient::new(vec!["redis://10.0.0.1:6379"])?;
    /// let cache = RedisCacheStore::new("app", client.get_async_connection().await?)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(name: &str, conn: Conn) -> Result<Self, CacheError> {
        let name = KeyPrefix::new(name)?;

        Ok(Self {
            reads: METRICS.reads(&name, Layer::Redis),
            name,
            conn,
            settings: RedisCacheSettings::default(),
            locker: Arc::default(),
        })
    }

    /// Replaces the store's settings. Fails when one is out of range, such as a TTL over 365
    /// days, so a bad value stops setup instead of a later write.
    pub fn with_settings(mut self, settings: RedisCacheSettings) -> Result<Self, CacheError> {
        settings.validate()?;
        self.settings = settings;

        Ok(self)
    }

    /// The settings the store runs with.
    pub fn settings(&self) -> &RedisCacheSettings {
        &self.settings
    }

    async fn unlink(&self, prefix: Option<&str>) -> crate::error::Result<usize> {
        let scope = escape_glob(&self.name.format_scope());
        let pattern = match prefix {
            Some(prefix) => format!("{scope}{}{KEY_SEPARATOR}*", escape_glob(prefix)),
            None => format!("{scope}*"),
        };

        let mut conn = self.conn.clone();
        let mut removed = 0;
        let batch_size = self.settings.redis.scan_batch_size;

        // `SCAN` sees one node's keys, so each primary of a cluster is walked on its own.
        for node in conn.primaries().await? {
            let mut cursor: u64 = 0;

            loop {
                let scan = redis::cmd("SCAN")
                    .arg(cursor)
                    .arg("MATCH")
                    .arg(&pattern)
                    .arg("COUNT")
                    .arg(batch_size)
                    .to_owned();
                let reply = conn.query_node(node.as_ref(), &scan).await?;
                let (next, keys): (u64, Vec<Vec<u8>>) =
                    redis::from_redis_value(reply.extract_error()?)
                        .map_err(redis::RedisError::from)?;

                // A cluster connection splits `UNLINK` by slot itself.
                if !keys.is_empty() {
                    removed += redis::cmd("UNLINK")
                        .arg(&keys)
                        .query_async::<usize>(&mut conn)
                        .await?;
                }

                if next == 0 {
                    break;
                }

                cursor = next;
            }
        }

        Ok(removed)
    }
}

impl RedisCacheStore {
    /// Connects to one server, such as `redis://127.0.0.1:6379`, or `rediss://` for TLS with the
    /// `tls-rustls` or `tls-native-tls` feature. `info` is a URL or a `redis::ConnectionInfo`.
    /// The connection is built with [`connection_config`] and opened on the first call, so this
    /// succeeds while the server is down: until it is up, each call fails at once, and the next
    /// one connects again. A URL it can't parse still fails here; a server whose certificate it
    /// doesn't trust fails each call. For other timeouts, or for a cluster or
    /// Sentinel, build the connection and use `new`.
    pub async fn connect(name: &str, info: impl IntoConnectionInfo) -> crate::error::Result<Self> {
        Self::from_client(name, Client::open(info)?).await
    }

    /// Like [`connect`](Self::connect), on a client built by hand, such as one that trusts a
    /// private CA or shows a client certificate:
    ///
    /// ```no_run
    /// # #[cfg(feature = "tls-rustls")]
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// use sisa_caching_redis::{
    ///     RedisCacheStore,
    ///     redis::{Client, ClientTlsConfig, TlsCertificates},
    /// };
    ///
    /// let client = Client::build_with_tls(
    ///     "rediss://cache.internal:6380",
    ///     TlsCertificates {
    ///         client_tls: Some(ClientTlsConfig {
    ///             client_cert: std::fs::read("client.crt")?,
    ///             client_key: std::fs::read("client.key")?,
    ///         }),
    ///         root_cert: Some(std::fs::read("ca.crt")?),
    ///     },
    /// )?;
    /// let cache = RedisCacheStore::from_client("app", client).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn from_client(name: &str, client: Client) -> crate::error::Result<Self> {
        KeyPrefix::validate(name)?;

        // Connected on the first call, so a process starts while the server is down; until it is
        // up, each call fails at once.
        let conn = ConnectionManager::new_lazy_with_config(client, connection_config())?;

        Ok(Self::new(name, conn)?)
    }
}

// Marks this as one of the stores that may implement `CacheStore`.
impl<Conn: RedisConnection> sisa_caching_core::sealed::Sealed for RedisCacheStore<Conn> {
    async fn rejected_load(
        &self,
        _key: &str,
        error: &(dyn std::error::Error + Send + Sync + 'static),
    ) -> bool {
        matches!(error.downcast_ref(), Some(RedisCacheError::Json(_)))
    }
}

// The cache API, one Redis hash per key.
impl<Conn> CacheStore for RedisCacheStore<Conn>
where
    Conn: RedisConnection,
{
    type Error = RedisCacheError;
    // Redis counts the TTL itself, so the store has no clock to swap.
    type Clock = SystemClock;

    fn name(&self) -> &KeyPrefix {
        &self.name
    }

    fn cache_settings(&self) -> &CacheSettings {
        &self.settings.common
    }

    fn write_completion(error: Option<&Self::Error>) -> Completion {
        match error {
            Some(RedisCacheError::Json(_)) => Completion::Rejected,
            Some(RedisCacheError::Redis(error))
                if error.is_connection_refusal()
                    || error.kind()
                        == redis::ErrorKind::Server(redis::ServerErrorKind::ExecAbort) =>
            {
                Completion::Rejected
            }
            _ => Completion::Counted,
        }
    }

    fn locker(&self) -> &Locker {
        &self.locker
    }

    fn clock(&self) -> &SystemClock {
        &SystemClock
    }

    #[tracing::instrument(level = "debug", name = "redis get", skip_all, fields(key = %self.name.format_key(key)), err(level = "debug"))]
    async fn get_entry<CV: CacheValue>(
        &self,
        key: &str,
    ) -> crate::error::Result<Option<CacheEntry<CV>>> {
        let redis_key = self.name.format_key(key);
        let mut conn = self.conn.clone();
        // The countdown starts before the request, so a slow reply can only shorten it.
        let requested_at = SystemClock.now();
        let (fields, pttl_ms): (StoredFields, i64) = redis::pipe()
            .atomic()
            .cmd("HMGET")
            .arg(&redis_key)
            .arg(VALUE)
            .arg(CREATED_AT)
            .arg(TTL_MS)
            .cmd("PTTL")
            .arg(&redis_key)
            .query_async(&mut conn)
            .await?;
        let entry = stored_entry(fields, pttl_ms, requested_at);

        // Data that doesn't decode is a miss too: the caller gets no value.
        self.reads.record(matches!(entry, Ok(Some(_))));

        Ok(entry?)
    }

    #[tracing::instrument(level = "debug", name = "redis set", skip_all, fields(key = %self.name.format_key(key)), err(level = "debug"))]
    async fn set_entry<CV: CacheValue>(
        &self,
        key: &str,
        entry: CacheEntry<CV>,
    ) -> crate::error::Result<()> {
        self.locker.changed(key);

        let redis_key = self.name.format_key(key);
        let encoded_value = serde_json::to_vec(&entry.value)?;
        let created_at = entry
            .created_at()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        // Whole milliseconds, rounded up, so a short TTL never becomes zero.
        let to_ms = |ttl: Duration| {
            u64::try_from(ttl.as_nanos().div_ceil(1_000_000))
                .ok()
                .filter(|ms| *ms <= MAX_TTL_MS)
        };
        let ttl_ms = entry.ttl().and_then(to_ms);
        let remaining_ms = entry.remaining_ttl(SystemClock.now()).and_then(to_ms);
        let mut conn = self.conn.clone();
        let mut pipe = redis::pipe();

        pipe.atomic().cmd("DEL").arg(&redis_key).ignore();

        // An entry that has already expired only clears the key.
        if remaining_ms != Some(0) {
            let hset = pipe
                .cmd("HSET")
                .arg(&redis_key)
                .arg(VALUE)
                .arg(&encoded_value[..])
                .arg(CREATED_AT)
                .arg(created_at);

            if let Some(ttl_ms) = ttl_ms {
                hset.arg(TTL_MS).arg(ttl_ms);
            }

            hset.ignore();

            if let Some(remaining_ms) = remaining_ms {
                pipe.cmd("PEXPIRE")
                    .arg(&redis_key)
                    .arg(remaining_ms)
                    .ignore();
            }
        }

        // Encoding can fail before a command exists. From here on cancellation
        // may leave the transaction in flight.
        let mut mutation = Mutation(Some(|| self.locker.changed(key)));
        let result = pipe
            .query_async::<()>(&mut conn)
            .await
            .map_err(RedisCacheError::from);
        if Self::write_completion(result.as_ref().err()) == Completion::Rejected {
            mutation.0 = None;
        }
        result
    }

    #[tracing::instrument(level = "debug", name = "redis remove", skip_all, fields(key = %self.name.format_key(key)), err(level = "debug"))]
    async fn remove(&self, key: &str) -> crate::error::Result<bool> {
        let _mutation = Mutation::start(|| self.locker.changed(key));

        let removed: usize = redis::cmd("UNLINK")
            .arg(self.name.format_key(key))
            .query_async(&mut self.conn.clone())
            .await?;

        Ok(removed > 0)
    }

    #[tracing::instrument(level = "debug", name = "redis remove_prefix", skip_all, fields(store = %self.name, %prefix), err(level = "debug"))]
    async fn remove_prefix(&self, prefix: &str) -> crate::error::Result<usize> {
        let prefix = KeyPrefix::new(prefix)?;

        let _mutation = Mutation::start(|| self.locker.changed_prefix(&prefix));
        self.unlink(Some(prefix.as_str())).await
    }

    #[tracing::instrument(level = "debug", name = "redis clear", skip_all, fields(store = %self.name), err(level = "debug"))]
    async fn clear(&self) -> crate::error::Result<()> {
        let _mutation = Mutation::start(|| self.locker.changed_all());
        self.unlink(None).await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_a_pending_write_notifies_a_later_loader() {
        let locker = Locker::new();
        let mutation = Mutation::start(|| locker.changed("item"));
        let watch = locker.watch("item");
        let pending = async move {
            let _mutation = mutation;
            std::future::pending::<()>().await;
        };
        assert!(!watch.changed());
        drop(pending);
        assert!(watch.changed());
    }

    #[test]
    fn glob_characters_are_escaped() {
        assert_eq!(escape_glob(r"a*b?c[d]e\f"), r"a\*b\?c\[d\]e\\f");
        assert_eq!(escape_glob("app::user"), "app::user");
    }
}
