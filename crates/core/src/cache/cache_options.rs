use std::{
    hash::{Hash, Hasher},
    time::Duration,
};

use crate::{
    cache::CacheError,
    settings::{MAX_TTL_SECS, check_refresh_threshold},
};

/// Per-call options for a write, and for the refresh a `get_or_set` makes ahead of expiry.
#[derive(Debug, Clone, Default)]
pub struct CacheOptions {
    ttl: Option<Duration>,
    refresh_threshold: Option<f64>,
}

impl CacheOptions {
    /// A write that expires after `ttl` instead of the store's default TTL. Passing `None` for the
    /// options keeps the default; there is no per-call "never expire" when the store has one.
    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            ttl: Some(ttl),
            ..Self::default()
        }
    }

    /// These options, with a `get_or_set` that reloads its value once `threshold` of its TTL has
    /// passed, such as `0.8`, instead of at the store's `refresh_threshold`. Without it the
    /// store's setting applies; there is no per-call "no refresh" when the store has one.
    ///
    /// ```
    /// use std::time::Duration;
    /// use sisa_caching_core::CacheOptions;
    ///
    /// // A snapshot served from the cache while one caller reloads it, from 48 s on.
    /// let options = CacheOptions::with_ttl(Duration::from_secs(60)).with_refresh_threshold(0.8);
    ///
    /// assert_eq!(options.refresh_threshold(), Some(0.8));
    /// ```
    pub fn with_refresh_threshold(self, threshold: f64) -> Self {
        Self {
            refresh_threshold: Some(threshold),
            ..self
        }
    }

    /// This write's TTL, or `None` to use the store's default.
    pub fn ttl(&self) -> Option<Duration> {
        self.ttl
    }

    /// This call's refresh threshold, or `None` to use the store's `refresh_threshold`.
    pub fn refresh_threshold(&self) -> Option<f64> {
        self.refresh_threshold
    }

    /// Fails when `ttl` is over [`MAX_TTL_SECS`], the same limit the stores' settings have, or
    /// the refresh threshold isn't between 0 and 1, as the store's must be.
    pub fn validate(&self) -> Result<(), CacheError> {
        match self.ttl {
            Some(ttl) if ttl > Duration::from_secs(MAX_TTL_SECS) => {
                Err(CacheError::too_long("ttl", ttl))
            }
            _ => check_refresh_threshold(self.refresh_threshold),
        }
    }
}

// Compares the threshold by its bits, which `validate` keeps away from NaN and from 0, so the two
// zeros never meet.
impl PartialEq for CacheOptions {
    fn eq(&self, other: &Self) -> bool {
        self.ttl == other.ttl
            && self.refresh_threshold.map(f64::to_bits) == other.refresh_threshold.map(f64::to_bits)
    }
}

// Equal options are the same options, as with `PartialEq` above.
impl Eq for CacheOptions {}

// Hashes what `PartialEq` compares, so options can key a map.
impl Hash for CacheOptions {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.ttl.hash(state);
        self.refresh_threshold.map(f64::to_bits).hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ttl_over_365_days_is_rejected() {
        let year = Duration::from_secs(MAX_TTL_SECS);

        assert!(CacheOptions::default().validate().is_ok());
        assert!(CacheOptions::with_ttl(year).validate().is_ok());

        for ttl in [year + Duration::from_secs(1), Duration::MAX] {
            assert!(matches!(
                CacheOptions::with_ttl(ttl).validate(),
                Err(CacheError::InvalidSettings { field: "ttl", .. })
            ));
        }
    }

    #[test]
    fn a_refresh_threshold_outside_0_and_1_is_rejected() {
        let options = |threshold| CacheOptions::default().with_refresh_threshold(threshold);

        assert!(options(0.8).validate().is_ok());

        for threshold in [0.0, 1.0, 80.0, f64::NAN] {
            assert!(matches!(
                options(threshold).validate(),
                Err(CacheError::InvalidSettings {
                    field: "refresh_threshold",
                    ..
                })
            ));
        }
    }
}
