//! What every layout shares: the server family `REDIS_IMAGE` names, its image, and waiting for
//! a server to answer.

use std::{
    net::IpAddr,
    time::{Duration, Instant},
};

use redis::Client;
use testcontainers::{
    ContainerAsync, ContainerRequest, GenericImage, ImageExt,
    core::{WaitFor, wait::ExitWaitStrategy},
    runners::AsyncRunner,
};

fn image_name() -> String {
    std::env::var("REDIS_IMAGE").unwrap_or_else(|_| "redis:8-alpine".into())
}

/// The server family `REDIS_IMAGE` runs. Each takes its own flags, and Cluster, Sentinel and TLS
/// are set up differently on each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Server {
    /// Redis or Valkey.
    Redis,
    /// Dragonfly.
    Dragonfly,
    /// Garnet.
    Garnet,
}

impl Server {
    /// The server `REDIS_IMAGE` names.
    pub fn current() -> Self {
        let image = image_name();

        if image.contains("dragonfly") {
            Self::Dragonfly
        } else if image.contains("garnet") {
            Self::Garnet
        } else {
            Self::Redis
        }
    }

    /// Flags that serve plain clients on `port`, reachable from other containers, with no
    /// snapshots, so a restarted server comes back empty.
    pub(crate) fn serve(self, port: u16) -> Vec<String> {
        let port = port.to_string();
        let args: &[&str] = match self {
            Self::Redis => &["--port", &port, "--save", "", "--protected-mode", "no"],
            // Dragonfly saves a snapshot when it shuts down and loads the newest one when it
            // starts. A kill can stop that save halfway, and the next start then brings back the
            // values of an older snapshot.
            Self::Dragonfly => &["--port", &port, "--dbfilename="],
            // Garnet listens on 127.0.0.1 unless told otherwise.
            Self::Garnet => &["--bind", "0.0.0.0", "--port", &port],
        };

        args.iter().map(|arg| arg.to_string()).collect()
    }
}

/// The flags a Redis or Valkey cluster node needs besides `--cluster-enabled yes`. Redis 8.12 and
/// later refuse to start one whose cluster bus has no TLS unless told the bus is trusted, which a
/// test's own Docker network is; older Redis and Valkey don't know that setting and refuse it. So
/// the image's version is asked once per test process.
pub(crate) async fn cluster_bus_flags() -> &'static [&'static str] {
    static GUARDED: tokio::sync::OnceCell<bool> = tokio::sync::OnceCell::const_new();

    let guarded = *GUARDED
        .get_or_init(async || {
            let version = image()
                .with_wait_for(WaitFor::exit(ExitWaitStrategy::new()))
                .with_cmd(["--version"])
                .start()
                .await
                .expect("Docker must be running to start Redis for the tests");
            let output = version.stdout_to_vec().await.unwrap();

            guards_cluster_bus(&String::from_utf8_lossy(&output))
        })
        .await;

    if guarded {
        &["--cluster-bus-port-protected-mode", "no"]
    } else {
        &[]
    }
}

/// Whether `redis-server --version` names Redis 8.12 or later: `Redis server v=8.12.2 sha=...`,
/// after whatever the image's entrypoint prints first.
fn guards_cluster_bus(version: &str) -> bool {
    let Some(rest) = version
        .lines()
        .find_map(|line| line.trim().strip_prefix("Redis server v="))
    else {
        return false;
    };
    let mut parts = rest
        .split(['.', ' '])
        .map(|part| part.parse::<u32>().unwrap_or(0));
    let (major, minor) = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));

    (major, minor) >= (8, 12)
}

pub(crate) fn image() -> GenericImage {
    let image = image_name();
    let (name, tag) = image.rsplit_once(':').unwrap_or((&image, "latest"));

    GenericImage::new(name, tag)
}

/// `request` to run in `container`'s network namespace, so its server shares that address.
pub(crate) fn beside(
    container: &ContainerAsync<GenericImage>,
    request: ContainerRequest<GenericImage>,
) -> ContainerRequest<GenericImage> {
    let id = container.id().to_owned();

    request.with_host_config_modifier(move |config| {
        config.network_mode = Some(format!("container:{id}"));
        // Docker refuses published ports in another container's network.
        config.publish_all_ports = Some(false);
        config.port_bindings = None;
    })
}

async fn ping(client: &Client) -> redis::RedisResult<()> {
    let mut connection = client.get_multiplexed_async_connection().await?;
    redis::cmd("PING").query_async(&mut connection).await
}

pub(crate) async fn query<T: redis::FromRedisValue>(client: &Client, cmd: &mut redis::Cmd) -> T {
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    cmd.query_async(&mut connection).await.unwrap()
}

/// Waits up to 60 s for `check`, which topology changes such as a cluster agreeing on its slots
/// can need.
pub(crate) async fn wait_for(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !check().await {
        assert!(Instant::now() < deadline, "timed out after 60 s: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// Servers log readiness differently, so wait until one answers PING.
pub(crate) async fn wait_for_ping(client: &Client) {
    wait_for("the server answers PING", async || {
        ping(client).await.is_ok()
    })
    .await;
}

/// Starts one server and waits until it answers on `port`.
pub(crate) async fn start_server(
    request: ContainerRequest<GenericImage>,
    port: u16,
) -> (ContainerAsync<GenericImage>, IpAddr) {
    let container = request
        .start()
        .await
        .expect("Docker must be running to start Redis for the tests");
    let ip = container.get_bridge_ip_address().await.unwrap();

    wait_for_ping(&Client::open(format!("redis://{ip}:{port}")).unwrap()).await;
    (container, ip)
}

#[cfg(test)]
mod tests {
    use super::guards_cluster_bus;

    #[test]
    fn only_redis_8_12_and_later_guard_the_cluster_bus() {
        assert!(guards_cluster_bus(
            "Redis server v=8.12.2 sha=00000000:0 malloc=jemalloc-5.3.0 bits=64 build=1\n"
        ));
        assert!(guards_cluster_bus("Redis server v=9.0.0 sha=0"));
        assert!(!guards_cluster_bus("Redis server v=8.2.1 sha=0"));
        assert!(!guards_cluster_bus("Redis server v=7.4.5 sha=0"));
        assert!(!guards_cluster_bus("Valkey server v=8.1.4 sha=0"));
    }
}
