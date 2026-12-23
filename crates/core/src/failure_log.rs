//! Which failed store calls to log.

use std::{
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

/// The least time between two warnings.
const QUIET: Duration = Duration::from_secs(60);

/// Picks which outcomes of one kind of call to log: the first failure of a run and the success
/// that ends it, so an outage logs two lines however many calls fail. A run that starts within a
/// minute of the last warning logs nothing until that minute is over, so a failure that comes and
/// goes, as with one shard of a cluster down, logs one pair a minute at most.
#[derive(Debug, Default)]
pub struct FailureLog {
    /// Whether the run of failures going on has logged its warning.
    warned: AtomicBool,
    last_warning: Mutex<Option<Instant>>,
}

impl FailureLog {
    /// Takes in a failure, and returns whether to warn about it.
    pub fn failed(&self) -> bool {
        self.failed_at(Instant::now())
    }

    fn failed_at(&self, now: Instant) -> bool {
        // A load first, so an outage's later failures share no lock.
        if self.warned.load(Ordering::Relaxed) {
            return false;
        }

        let mut last = self
            .last_warning
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        if last.is_some_and(|last| now.saturating_duration_since(last) < QUIET) {
            return false;
        }

        *last = Some(now);
        !self.warned.swap(true, Ordering::Relaxed)
    }

    /// Takes in a success, and returns whether to log that calls work again: only after a warning.
    pub fn worked(&self) -> bool {
        // A load first, so a success writes nothing while calls work.
        self.warned.load(Ordering::Relaxed) && self.warned.swap(false, Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_of_failures_logs_its_start_and_its_end() {
        let log = FailureLog::default();
        let start = Instant::now();

        assert!(!log.worked(), "nothing failed yet");
        assert!(log.failed_at(start));
        assert!(!log.failed_at(start + QUIET * 2), "the same run");
        assert!(log.worked());
        assert!(!log.worked());
    }

    #[test]
    fn failures_that_come_and_go_log_one_pair_a_minute() {
        let log = FailureLog::default();
        let start = Instant::now();
        let (mut warnings, mut recoveries) = (0, 0);

        // A failure and a success each second, for three minutes.
        for second in 0..180 {
            warnings += u32::from(log.failed_at(start + Duration::from_secs(second)));
            recoveries += u32::from(log.worked());
        }

        assert_eq!((warnings, recoveries), (3, 3));
    }

    #[test]
    fn a_run_that_outlasts_the_quiet_minute_logs() {
        let log = FailureLog::default();
        let start = Instant::now();

        assert!(log.failed_at(start));
        assert!(log.worked());
        assert!(!log.failed_at(start + QUIET / 2));
        assert!(log.failed_at(start + QUIET));
        assert!(log.worked());
    }
}
