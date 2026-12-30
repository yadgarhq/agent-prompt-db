//! `retention.tombstoneDays`: the tombstone sweep's window (stage AP8,
//! ADR-1719, ADR-1721).
//!
//! Schema-required in the chart with no default, and the estate sets it
//! (ADR-1721). No compiled-in default either (ADR-0569). The bounds are the
//! chart schema's, and `tests/chart_retention.rs` pins the two copies
//! together: `minimum` 1 as the plan states, and `maximum` 3650 (ten years),
//! as task-db and block-db bound the same window.

use super::{env_parsed, BootError};

pub const TOMBSTONE_DAYS_KEY: &str = "RETENTION_TOMBSTONE_DAYS";
pub const TOMBSTONE_DAYS_CHART_KEY: &str = "retention.tombstoneDays";
/// The shortest window: a deleted prompt survives at least one day.
pub const TOMBSTONE_DAYS_MIN: u32 = 1;
/// The longest window, ten years.
pub const TOMBSTONE_DAYS_MAX: u32 = 3650;

/// Read the window, refusing an absent, empty, unparsable or out-of-range
/// value with the variable and the chart key named.
pub fn tombstone_retention_days(env: impl Fn(&str) -> Option<String>) -> Result<u32, BootError> {
    let days: u32 = env_parsed(&env, TOMBSTONE_DAYS_KEY, TOMBSTONE_DAYS_CHART_KEY)?;
    if (TOMBSTONE_DAYS_MIN..=TOMBSTONE_DAYS_MAX).contains(&days) {
        Ok(days)
    } else {
        Err(BootError::OutOfRange {
            key: TOMBSTONE_DAYS_KEY,
            chart_key: TOMBSTONE_DAYS_CHART_KEY,
            value: days,
            min: TOMBSTONE_DAYS_MIN,
            max: TOMBSTONE_DAYS_MAX,
        })
    }
}
