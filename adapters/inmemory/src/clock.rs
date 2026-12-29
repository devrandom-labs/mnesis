//! The default clock for state-table expiry.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use mnesis_store::table::{ClockSource, ExpiryTick};

/// The system clock in UNIX milliseconds, held at its latest reading while the
/// system clock is set back. The hold lasts as long as this value.
#[derive(Debug, Default)]
pub struct SystemClock {
    latest: AtomicU64,
}

impl SystemClock {
    /// `None` when the system time has no tick: before 1970, or beyond `u64`.
    fn read(&self, wall_ms: Option<u64>) -> ExpiryTick {
        ExpiryTick::from_raw(wall_ms.map_or_else(
            || self.latest.load(Ordering::Acquire),
            |ms| self.latest.fetch_max(ms, Ordering::AcqRel).max(ms),
        ))
    }
}

impl ClockSource for SystemClock {
    fn now_tick(&self) -> ExpiryTick {
        let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).ok();
        self.read(since_epoch.and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_system_clock_set_back_never_lowers_the_reading() {
        let clock = SystemClock::default();
        let readings = [Some(1_000), Some(400), None, Some(1_001), Some(0)]
            .map(|wall| clock.read(wall).as_raw());
        assert_eq!(readings, [1_000, 1_000, 1_000, 1_001, 1_001]);
    }

    #[test]
    fn readings_are_unix_milliseconds() {
        let millis = || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis())
        };
        let before = millis();
        let read = u128::from(SystemClock::default().now_tick().as_raw());
        assert!(before.is_ok_and(|ms| ms <= read));
        assert!(millis().is_ok_and(|ms| read <= ms));
    }
}
