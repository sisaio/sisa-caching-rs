//! The hybrid store.

mod hybrid;
pub(crate) mod state;

pub use hybrid::HybridCacheStore;
pub(crate) use hybrid::PUBLISH_TIMEOUT;

/// A hybrid store on Redis.
pub type RedisHybridCacheStore = HybridCacheStore<sisa_caching_redis::store::RedisCacheStore>;
