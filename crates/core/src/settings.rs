//! The settings every store has, and the 365-day limit on durations.

use std::{fmt, time::Duration};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, MapAccess, Visitor},
};

use crate::cache::CacheError;

/// The longest any duration setting, or a write's TTL, may be: 365 days.
pub const MAX_TTL_SECS: u64 = 365 * 24 * 60 * 60;

/// The last field of a settings type that flattens [`CacheSettings`]: it takes whatever fields
/// no other field did, and fails on the first, so a misspelled setting can't silently keep its
/// default. Serde's `deny_unknown_fields` doesn't work beside `flatten`.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct NoUnknownFields;

// Fails at the first field it is given: every known one was taken before it.
impl<'de> Deserialize<'de> for NoUnknownFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(NoUnknownFields)
    }
}

// Reads the fields left over, as a map, and fails at the first one.
impl<'de> Visitor<'de> for NoUnknownFields {
    type Value = Self;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("no fields other than the known settings")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        match map.next_key::<String>()? {
            Some(field) => Err(de::Error::custom(format!("unknown field `{field}`"))),
            None => Ok(self),
        }
    }
}

/// Fails when a duration setting is 0, with `if_zero` as the fix, or over [`MAX_TTL_SECS`]. A
/// setting that `None` turns off passes `None` through.
#[doc(hidden)]
pub fn check_duration(
    field: &'static str,
    duration: impl Into<Option<Duration>>,
    if_zero: &str,
) -> Result<(), CacheError> {
    match duration.into() {
        Some(duration) if duration.is_zero() => Err(CacheError::invalid_settings(
            field,
            format!("is 0; {if_zero}"),
        )),
        Some(duration) if duration > Duration::from_secs(MAX_TTL_SECS) => {
            Err(CacheError::too_long(field, duration))
        }
        _ => Ok(()),
    }
}

/// Fails when a refresh threshold, the store's or a call's, isn't strictly between 0 and 1.
pub(crate) fn check_refresh_threshold(threshold: Option<f64>) -> Result<(), CacheError> {
    match threshold {
        Some(threshold) if !(threshold > 0.0 && threshold < 1.0) => {
            Err(CacheError::invalid_settings(
                "refresh_threshold",
                format!("is {threshold}; it is a share of the TTL between 0 and 1, such as 0.8"),
            ))
        }
        _ => Ok(()),
    }
}

/// Settings every store has. Each store's settings flatten them, so in a config file they sit
/// beside the store's own: `{ "default_ttl_secs": 300, "max_entries": 10000 }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct CacheSettings {
    /// The TTL of a write that doesn't set one: none by default. `None` keeps values until
    /// removed or evicted; `validate` rejects `0`, which would expire every write at once.
    pub default_ttl_secs: Option<u64>,

    /// The share of an entry's TTL after which `get_or_set` reloads it ahead of expiry, such as
    /// `0.8`: off by default. `None` turns refresh-ahead off; `validate` rejects a value outside
    /// `(0, 1)`.
    pub refresh_threshold: Option<f64>,

    /// How long `get_or_set` waits for another caller's load of the same key before it loads the
    /// value itself: 30 seconds by default. `None` waits until that load finishes, so a loader
    /// that hangs holds up every caller of its key for as long. `validate` rejects `0`, which
    /// would let every caller load at once.
    pub lock_timeout_ms: Option<u64>,
}

// No default TTL or early refresh, and 30 seconds before a waiting caller loads on its own.
impl Default for CacheSettings {
    fn default() -> Self {
        Self {
            default_ttl_secs: None,
            refresh_threshold: None,
            lock_timeout_ms: Some(30_000),
        }
    }
}

impl CacheSettings {
    /// Fails when `default_ttl_secs` or `lock_timeout_ms` is 0 or over [`MAX_TTL_SECS`], or
    /// `refresh_threshold` is not between 0 and 1.
    pub fn validate(&self) -> Result<(), CacheError> {
        check_duration(
            "default_ttl_secs",
            self.default_ttl(),
            "use None for no TTL",
        )?;
        check_duration(
            "lock_timeout_ms",
            self.lock_timeout(),
            "use None to wait without a limit",
        )?;

        check_refresh_threshold(self.refresh_threshold)
    }

    /// `default_ttl_secs` as a `Duration`, or `None` when a write without a TTL never expires.
    pub fn default_ttl(&self) -> Option<Duration> {
        self.default_ttl_secs.map(Duration::from_secs)
    }

    /// `lock_timeout_ms` as a `Duration`, or `None` to wait as long as the other load takes.
    pub fn lock_timeout(&self) -> Option<Duration> {
        self.lock_timeout_ms.map(Duration::from_millis)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn by_default_get_or_set_waits_30_seconds_for_another_load() {
        let settings = CacheSettings::default();

        assert_eq!(settings.lock_timeout(), Some(Duration::from_secs(30)));
        assert_eq!(settings.default_ttl(), None);
        assert_eq!(settings.refresh_threshold, None);
    }

    #[test]
    fn out_of_range_settings_are_rejected() {
        let ttl = |secs| CacheSettings {
            default_ttl_secs: Some(secs),
            ..CacheSettings::default()
        };
        let wait = |lock_timeout_ms| CacheSettings {
            lock_timeout_ms: Some(lock_timeout_ms),
            ..CacheSettings::default()
        };
        let refresh = |threshold| CacheSettings {
            refresh_threshold: Some(threshold),
            ..CacheSettings::default()
        };
        let year_ms = MAX_TTL_SECS * 1_000;

        for settings in [ttl(MAX_TTL_SECS), wait(year_ms), refresh(0.8)] {
            assert!(settings.validate().is_ok(), "{settings:?}");
        }
        for (field, settings) in [
            ("default_ttl_secs", ttl(0)),
            ("default_ttl_secs", ttl(MAX_TTL_SECS + 1)),
            ("lock_timeout_ms", wait(0)),
            ("lock_timeout_ms", wait(year_ms + 1)),
            ("refresh_threshold", refresh(0.0)),
            ("refresh_threshold", refresh(1.0)),
            ("refresh_threshold", refresh(80.0)),
            ("refresh_threshold", refresh(f64::NAN)),
        ] {
            assert!(
                matches!(settings.validate(), Err(CacheError::InvalidSettings { field: rejected, .. }) if rejected == field),
                "{settings:?}"
            );
        }
    }
}
