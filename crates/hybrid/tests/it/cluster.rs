//! Hybrid nodes on a three-primary cluster, started in Docker, whose backplane channel moves to
//! another primary.

use std::time::{Duration, Instant};

use crate::common::{fast_heartbeats, key, local_value, start};
use redis::cluster_async::ClusterConnection;
use sisa_caching_core::cache::CacheStore;
use sisa_caching_hybrid::{backplane::RedisBackplane, store::HybridCacheStore};
use sisa_caching_redis::store::RedisCacheStore;
use sisa_caching_testing::{RedisCluster, eventually};

type Node = HybridCacheStore<RedisCacheStore<ClusterConnection>>;

async fn node(cluster: &RedisCluster) -> Node {
    start(
        HybridCacheStore::new(
            RedisCacheStore::new("users", cluster.connection().await).unwrap(),
            RedisBackplane::cluster(cluster.client()).await.unwrap(),
            &fast_heartbeats(),
        )
        .unwrap(),
    )
    .await
}

/// Whether a write of `user:1` through `writer` evicts the reader's copy of it within half a
/// second while its copy of `user:2` stays, so the write's invalidation reached the reader rather
/// than a clear. False while the reader makes no copies, as between subscriptions.
async fn an_invalidation_reaches(writer: &Node, reader: &Node) -> bool {
    for id in [1, 2] {
        writer
            .distributed_store()
            .set(&key(id), "old".to_owned(), None)
            .await
            .unwrap();
        reader.get::<String>(&key(id)).await.unwrap();

        if local_value(reader, &key(id)).await.is_none() {
            return false;
        }
    }

    writer.set(&key(1), "new".to_owned(), None).await.unwrap();

    let evicted = tokio::time::timeout(Duration::from_millis(500), async {
        while local_value(reader, &key(1)).await.is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    evicted.is_ok() && local_value(reader, &key(2)).await.is_some()
}

#[tokio::test]
async fn invalidations_reach_other_nodes_after_the_channel_slot_moves() {
    let cluster = RedisCluster::start().await;
    let writer = node(&cluster).await;
    let reader = node(&cluster).await;

    assert!(an_invalidation_reaches(&writer, &reader).await);
    cluster.move_slot("users:backplane").await;

    // Redis and Valkey end the subscriptions on the old owner. Garnet keeps them there, where they
    // get nothing, until each node's own heartbeats stop coming back. Either way the nodes
    // subscribe again on the new owner.
    eventually("an invalidation reaches the reader again", || {
        an_invalidation_reaches(&writer, &reader)
    })
    .await;
}

/// A cluster connection waits for a reply for good, so nothing but `shutdown` itself ends its wait.
#[tokio::test]
async fn a_shutdown_ends_while_the_cluster_does_not_answer() {
    let cluster = RedisCluster::start().await;
    let node = node(&cluster).await;

    cluster.pause().await;
    // Long enough for a heartbeat to be waiting for its reply.
    tokio::time::sleep(fast_heartbeats().worker.heartbeat_interval() * 3).await;

    let started = Instant::now();

    tokio::time::timeout(Duration::from_secs(10), node.shutdown())
        .await
        .expect("the shutdown ends");
    assert!(started.elapsed() >= Duration::from_secs(2), "it waited");
    assert!(!node.local_reads_enabled());
}
