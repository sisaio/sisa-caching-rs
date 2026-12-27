//! The connections a Redis store runs on: one server, a cluster, or a primary behind Sentinel.

use std::{
    collections::HashMap,
    sync::{
        Arc, PoisonError, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

use redis::{
    Client, Cmd, Pipeline, RedisError, RedisFuture, RedisResult, ServerError, ServerErrorKind,
    Value,
    aio::{ConnectionLike, ConnectionManager, ConnectionManagerConfig, MultiplexedConnection},
    cluster_async::ClusterConnection,
    cluster_routing::{MultipleNodeRoutingInfo, RoutingInfo, SingleNodeRoutingInfo},
    from_redis_value,
    sentinel::SentinelClient,
};
use tokio::sync::Mutex;

/// The settings of every `ConnectionManager` this crate builds. While the server is down, a call
/// fails at once instead of waiting through redis-rs's default six reconnect attempts, about 9 s,
/// and the next call connects again. A cache that is down then costs a caller milliseconds, and
/// `get_or_set` goes straight to its loader. Timeouts stay redis-rs's: 500 ms for a reply, 1 s
/// for a connection attempt.
///
/// A server that is up but doesn't answer costs each command the reply timeout. The first
/// `get_or_set` that loads calls the server three times, the read, the read again under the key's
/// lock and the write, so it takes 1.5 s on top of its loader. The callers that were waiting for
/// that load get its value without calling the server again: 0.5 s for their own read, plus the
/// wait. A shorter reply timeout lowers that.
///
/// Start from it when you build a `ConnectionManager` yourself, here with a longer one:
///
/// ```no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use std::time::Duration;
/// use sisa_caching_redis::{RedisCacheStore, connection_config, redis::{Client, aio::ConnectionManager}};
///
/// let config = connection_config().set_response_timeout(Some(Duration::from_secs(2)));
/// let conn = ConnectionManager::new_with_config(Client::open("redis://127.0.0.1:6379")?, config).await?;
/// let cache = RedisCacheStore::new("app", conn)?;
/// # Ok(())
/// # }
/// ```
pub fn connection_config() -> ConnectionManagerConfig {
    ConnectionManagerConfig::new().set_number_of_retries(0)
}

/// A node's host and port, as the cluster names it.
pub type NodeAddress = (String, u16);

/// A connection a [`RedisCacheStore`](crate::store::RedisCacheStore) runs on. Keys go wherever the
/// connection routes them; only `remove_prefix` and `clear` need more, because `SCAN` sees one
/// node's keys. They scan each node from [`primaries`](Self::primaries).
pub trait RedisConnection: ConnectionLike + Clone + Send + Sync + 'static {
    /// The nodes that hold keys. `None` is the one server this connection talks to.
    fn primaries(&mut self) -> impl Future<Output = RedisResult<Vec<Option<NodeAddress>>>> + Send {
        async { Ok(vec![None]) }
    }

    /// Sends `cmd` to `node`, or along the connection when `node` is `None`.
    fn query_node(
        &mut self,
        _node: Option<&NodeAddress>,
        cmd: &Cmd,
    ) -> impl Future<Output = RedisResult<Value>> + Send {
        async move { self.req_packed_command(cmd).await }
    }
}

// One server, with or without replicas, so the default methods fit.
impl RedisConnection for ConnectionManager {}

// One server too, without the reconnects a `ConnectionManager` adds.
impl RedisConnection for MultiplexedConnection {}

// A cluster: `primaries` asks every primary, and `query_node` sends to one of them.
impl RedisConnection for ClusterConnection {
    async fn primaries(&mut self) -> RedisResult<Vec<Option<NodeAddress>>> {
        // Asked of every primary, so each reply comes keyed by the address this connection reaches
        // its node at. One reply is enough: a node it lists with a NULL or empty host, as with
        // `cluster-preferred-endpoint-type unknown-endpoint`, is on the host the command went to.
        let every_primary = RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, None));
        let replies: HashMap<String, Value> = from_redis_value(
            self.route_command(redis::cmd("CLUSTER").arg("SLOTS").to_owned(), every_primary)
                .await?,
        )?;
        let Some((asked, ranges)) = replies.into_iter().next() else {
            return Ok(Vec::new());
        };
        let asked = asked
            .rsplit_once(':')
            .map_or(asked.as_str(), |(host, _)| host);
        // One row per slot range: [start, end, primary, replicas...], each node [host, port, ...].
        let ranges: Vec<Vec<Value>> = from_redis_value(ranges.extract_error()?)?;
        let mut primaries = Vec::new();

        for range in ranges {
            let Some(node) = range.into_iter().nth(2) else {
                continue;
            };
            let node: Vec<Value> = from_redis_value(node)?;
            let mut node = node.into_iter();
            let host: Option<String> = from_redis_value(node.next().unwrap_or(Value::Nil))?;
            let address = Some((
                host.filter(|host| !host.is_empty())
                    .unwrap_or_else(|| asked.to_owned()),
                from_redis_value(node.next().unwrap_or(Value::Nil))?,
            ));

            if !primaries.contains(&address) {
                primaries.push(address);
            }
        }

        Ok(primaries)
    }

    async fn query_node(&mut self, node: Option<&NodeAddress>, cmd: &Cmd) -> RedisResult<Value> {
        let Some((host, port)) = node else {
            return self.req_packed_command(cmd).await;
        };
        let route = SingleNodeRoutingInfo::ByAddress {
            host: host.clone(),
            port: *port,
        };

        self.route_command(cmd.clone(), RoutingInfo::SingleNode(route))
            .await
    }
}

/// The connection to the current primary, and how many times it has moved, so a clone that saw a
/// command fail can tell whether another clone already moved.
#[derive(Clone)]
struct Primary {
    generation: u64,
    client: Client,
    connection: ConnectionManager,
}

impl Primary {
    async fn connect(client: Client, generation: u64) -> RedisResult<Self> {
        let connection =
            ConnectionManager::new_with_config(client.clone(), connection_config()).await?;

        Ok(Self {
            generation,
            client,
            connection,
        })
    }
}

/// A replica runs no writes, and a server that is loading runs no commands, so `READONLY` or
/// `LOADING` means the command didn't run.
fn refusal(error: &ServerError) -> bool {
    matches!(
        error.kind(),
        Some(ServerErrorKind::ReadOnly | ServerErrorKind::BusyLoading)
    )
}

/// Outside a transaction a server error is a reply, not an `Err`.
fn refused(reply: &Value) -> bool {
    matches!(reply, Value::ServerError(error) if refusal(error))
}

/// The command didn't run: the connection was refused, or, inside a transaction, the server
/// refused one of the aborted commands.
fn not_run(error: &RedisError) -> bool {
    error.is_connection_refusal()
        || error
            .clone()
            .into_server_errors()
            .is_some_and(|errors| errors.iter().any(|(_, aborted)| refusal(aborted)))
}

/// A connection to the primary that Redis Sentinel names, which follows a failover:
///
/// - A command the server refused with `READONLY` or `LOADING`, or that the connection refused to
///   send, didn't run: the connection asks Sentinel for the primary, moves there, and sends it
///   once more. A demoted Dragonfly primary answers `LOADING` while it syncs from the new one.
/// - A command cut off on the way may have run, so it returns its error at once, and the
///   connection asks Sentinel in the background and moves for the next one.
/// - While Sentinel names the same primary, the connection stays and reconnects by itself.
/// - Clones share the connection, so one move moves all of them.
///
/// It moves on an error, not on Sentinel's announcement. After a manual failover the old primary
/// keeps accepting writes until Sentinel demotes it, about ten seconds later, and those writes are
/// lost. Reads keep answering from it, as a replica, until the next write or a
/// [`primary_client`](Self::primary_client) call moves the connection.
///
/// Its connections use [`connection_config`], so while the primary is down a command fails at
/// once instead of waiting for the old primary to come back. A command that can't reach the
/// primary also waits for one Sentinel lookup, which every caller failing at the same time shares,
/// before it is sent once more.
///
/// ```no_run
/// use sisa_caching_redis::{
///     RedisCacheStore, SentinelConnection,
///     redis::sentinel::{SentinelClient, SentinelServerType},
/// };
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let sentinel = SentinelClient::build(
///     vec!["redis://10.0.0.1:26379", "redis://10.0.0.2:26379"],
///     String::from("mymaster"),
///     None,
///     SentinelServerType::Master,
/// )?;
/// let conn = SentinelConnection::connect(sentinel).await?;
/// let cache = RedisCacheStore::new("app", conn)?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct SentinelConnection {
    sentinel: Arc<Mutex<Sentinel>>,
    /// How many lookups have finished, so a caller that waited for one can tell it did.
    lookups: Arc<AtomicU64>,
    primary: Arc<RwLock<Primary>>,
}

/// The Sentinel client, and why the last lookup failed, if it did, for the callers that waited
/// for it.
struct Sentinel {
    client: SentinelClient,
    failed: Option<RedisError>,
}

// Shows how many failovers it has followed; the clients have nothing to show.
impl std::fmt::Debug for SentinelConnection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SentinelConnection")
            .field("failovers", &self.primary().generation)
            .finish_non_exhaustive()
    }
}

impl SentinelConnection {
    /// Asks Sentinel for the primary and connects to it. Build `sentinel` with
    /// `SentinelServerType::Master`.
    pub async fn connect(mut sentinel: SentinelClient) -> RedisResult<Self> {
        let primary = Primary::connect(sentinel.async_get_client().await?, 0).await?;

        Ok(Self {
            sentinel: Arc::new(Mutex::new(Sentinel {
                client: sentinel,
                failed: None,
            })),
            lookups: Arc::default(),
            primary: Arc::new(RwLock::new(primary)),
        })
    }

    /// Asks Sentinel for the primary, moves this connection there if it isn't there yet, and
    /// returns a client for it, for connections this one can't carry, such as pub/sub. A
    /// subscription opened with it and this connection's reads then use the same primary. A
    /// hybrid store's backplane calls it every `heartbeat_timeout_ms` while subscribed, so reads
    /// leave a demoted primary even when nothing fails there.
    pub async fn primary_client(&self) -> RedisResult<Client> {
        Ok(self.follow(self.primary().generation).await?.client)
    }

    fn primary(&self) -> Primary {
        self.primary
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The lookup [`follow`](Self::follow) runs under the Sentinel lock.
    async fn look_up(&self, sentinel: &mut SentinelClient, seen: u64) -> RedisResult<Primary> {
        let current = self.primary();

        if current.generation != seen {
            return Ok(current);
        }

        let client = sentinel.async_get_client().await?;

        if client.get_connection_info().addr() == current.client.get_connection_info().addr() {
            return Ok(current);
        }

        let primary = Primary::connect(client, current.generation + 1).await?;

        *self.primary.write().unwrap_or_else(PoisonError::into_inner) = primary.clone();
        Ok(primary)
    }

    /// Moves to the primary Sentinel names now, unless a clone already moved past `seen` or the
    /// connection is there already: a connection to a primary that didn't move reconnects by
    /// itself. One lookup runs at a time, under the Sentinel lock. A caller that finds one running
    /// waits for it and takes what it found, its error included, as new as its own would be, so
    /// callers that fail together while the primary is down share one lookup instead of queueing
    /// for one each. If the caller it waited for gave up before its lookup ended, it looks up
    /// itself.
    async fn follow(&self, seen: u64) -> RedisResult<Primary> {
        let finished = self.lookups.load(Ordering::Relaxed);
        let mut sentinel = match self.sentinel.try_lock() {
            Ok(sentinel) => sentinel,
            Err(_) => {
                // Lookups are counted under the lock, so this count is the latest.
                let sentinel = self.sentinel.lock().await;

                if self.lookups.load(Ordering::Relaxed) != finished {
                    return match &sentinel.failed {
                        Some(error) => Err(error.clone()),
                        None => Ok(self.primary()),
                    };
                }

                sentinel
            }
        };
        self.refresh(&mut sentinel, seen).await
    }

    async fn refresh(&self, sentinel: &mut Sentinel, seen: u64) -> RedisResult<Primary> {
        let found = self.look_up(&mut sentinel.client, seen).await;

        if let Err(error) = &found {
            tracing::debug!(%error, "asking Sentinel for the primary failed");
        }
        sentinel.failed = found.as_ref().err().cloned();
        self.lookups.fetch_add(1, Ordering::Relaxed);

        found
    }

    /// Sends on the current primary. When the reply shows a failover it moves, and sends once
    /// more if the first try surely didn't run.
    ///
    /// `send` is a closure that returns a future, not an async closure: an `AsyncFn` here makes
    /// the boxed future its callers return need `'static` borrows, and theirs borrow the command.
    async fn send<T, Fut>(
        &self,
        send: impl Fn(ConnectionManager) -> Fut,
        refused: impl Fn(&T) -> bool,
    ) -> RedisResult<T>
    where
        Fut: Future<Output = RedisResult<T>>,
    {
        let Primary {
            generation,
            connection,
            ..
        } = self.primary();
        let reply = send(connection).await;
        let resend = match &reply {
            Ok(value) if refused(value) => true,
            Err(error) if not_run(error) => true,
            // Cut off, so it may have run: the next command goes to the new primary.
            Err(error) if error.is_io_error() || error.is_connection_dropped() => false,
            _ => return reply,
        };

        if resend {
            send(self.follow(generation).await?.connection).await
        } else {
            // The command's own error says more than a failed lookup would, so it returns now,
            // and the lookup runs on its own task for the commands after it.
            // Claim the lookup before spawning. Every other failure can return immediately
            // while a background or foreground caller already has the Sentinel client.
            if let Ok(mut sentinel) = Arc::clone(&self.sentinel).try_lock_owned() {
                let follower = self.clone();
                tokio::spawn(async move { _ = follower.refresh(&mut sentinel, generation).await });
            }
            reply
        }
    }
}

// Sends each command to the current primary, and follows a failover when a reply shows one.
impl ConnectionLike for SentinelConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        Box::pin(self.send(
            move |mut primary| async move { primary.req_packed_command(cmd).await },
            refused,
        ))
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipe: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        Box::pin(self.send(
            move |mut primary| async move { primary.req_packed_commands(pipe, offset, count).await },
            |replies: &Vec<Value>| replies.iter().any(refused),
        ))
    }

    fn get_db(&self) -> i64 {
        self.primary().connection.get_db()
    }
}

// One primary at a time, so the default methods fit.
impl RedisConnection for SentinelConnection {}

#[cfg(test)]
mod tests {
    use sisa_caching_testing::RedisSentinel;

    use super::*;

    #[tokio::test]
    async fn a_burst_of_timeouts_starts_one_background_lookup() {
        let url = "redis://127.0.0.1:1";
        let client = Client::open(url).unwrap();
        let sentinel = SentinelClient::build(
            vec![url],
            String::from("primary"),
            None,
            redis::sentinel::SentinelServerType::Master,
        )
        .unwrap();
        let conn = SentinelConnection {
            sentinel: Arc::new(Mutex::new(Sentinel {
                client: sentinel,
                failed: None,
            })),
            lookups: Arc::default(),
            primary: Arc::new(RwLock::new(Primary {
                generation: 0,
                connection: ConnectionManager::new_lazy_with_config(
                    client.clone(),
                    connection_config(),
                )
                .unwrap(),
                client,
            })),
        };

        // The current-thread runtime cannot poll the spawned lookup until this task yields.
        for _ in 0..100 {
            let result = conn
                .send(
                    |_| async {
                        Err::<(), _>(RedisError::from(std::io::Error::from(
                            std::io::ErrorKind::TimedOut,
                        )))
                    },
                    |_| false,
                )
                .await;
            assert!(result.is_err());
        }
        assert!(conn.sentinel.try_lock().is_err());
        assert_eq!(
            Arc::strong_count(&conn.lookups),
            2,
            "one task holds a clone"
        );
        let _guard = tokio::time::timeout(std::time::Duration::from_secs(5), conn.sentinel.lock())
            .await
            .unwrap();
        assert_eq!(conn.lookups.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_caller_behind_a_clone_that_moved_takes_its_primary_without_a_lookup() {
        let Some(sentinel) = RedisSentinel::start().await else {
            return;
        };
        let conn = SentinelConnection::connect(sentinel.sentinel_client())
            .await
            .unwrap();

        sentinel.failover().await;
        conn.primary_client().await.unwrap();
        // With Sentinel gone, a lookup fails.
        sentinel.stop_sentinel().await;

        // A command sent before the move, on generation 0, finds out only now.
        let primary = conn.follow(0).await.unwrap();

        assert_eq!(primary.generation, 1);
    }
}
