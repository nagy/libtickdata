//! The bucket size a series is aggregated at, and its arithmetic.
//!
//! Every bucket is anchored at a fixed instant and tileable: a bucket start is
//! the floor of the instant in the timeframe's own unit, so minutes through days
//! align on the Unix epoch and a week aligns on the first Monday after it.  Two
//! consequences the rest of the crate relies on:
//!
//! - aggregation is associative over aligned buckets, so a larger series built
//!   from smaller ones equals the series built from ticks;
//! - a bucket that received no tick is dropped rather than emitted flat, which is
//!   why a series carries bars and not an hour of placeholders.

use jiff::Timestamp;

/// Nanoseconds in one second.
const SECOND: i64 = 1_000_000_000;

/// Nanoseconds in one day.
const DAY: i64 = 86_400 * SECOND;

/// Nanoseconds in one week.
const WEEK: i64 = 7 * DAY;

/// Nanoseconds from the Unix epoch to the first Monday after it (1970-01-05).
const WEEK_ANCHOR: i64 = 4 * DAY;

/// The standard rungs, in minutes, that chained aggregation may pass through.
///
/// Every pair divides evenly, so a bucket at one rung is a whole number of
/// buckets at the rung below it.
pub const CHAIN_LADDER_MINUTES: &[u32] = &[1, 5, 15, 60, 240, 720, 1440, 10080];

/// A bucket size: a count of one unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Timeframe {
    /// Seconds.
    Seconds(u32),
    /// Minutes.
    Minutes(u32),
    /// Hours.
    Hours(u32),
    /// Days.
    Days(u32),
    /// Weeks, opening on Monday.
    Weeks(u32),
}

impl Timeframe {
    /// The count the timeframe was built with.
    #[must_use]
    pub const fn count(self) -> u32 {
        match self {
            Self::Seconds(count)
            | Self::Minutes(count)
            | Self::Hours(count)
            | Self::Days(count)
            | Self::Weeks(count) => count,
        }
    }

    /// The bucket's length in nanoseconds.
    ///
    /// `None` for a zero count (a bucket of no duration) and for a count whose
    /// length does not fit an `i64`.
    #[must_use]
    pub fn to_nanos(self) -> Option<i64> {
        let unit = match self {
            Self::Seconds(_) => SECOND,
            Self::Minutes(_) => 60 * SECOND,
            Self::Hours(_) => 3_600 * SECOND,
            Self::Days(_) => DAY,
            Self::Weeks(_) => WEEK,
        };
        match self.count() {
            0 => None,
            count => i64::from(count).checked_mul(unit),
        }
    }

    /// The start of the bucket `nanos` falls in, in nanoseconds since the Unix
    /// epoch.
    ///
    /// `None` when the timeframe has no duration or the instant does not fit the
    /// bucket arithmetic.
    #[must_use]
    pub fn bucket_start(self, nanos: i128) -> Option<i64> {
        let nanos = i64::try_from(nanos).ok()?;
        let length = self.to_nanos()?;
        let anchor = if matches!(self, Self::Weeks(_)) {
            WEEK_ANCHOR
        } else {
            0
        };
        nanos
            .checked_sub(anchor)?
            .div_euclid(length)
            .checked_mul(length)?
            .checked_add(anchor)
    }
}

impl std::fmt::Display for Timeframe {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&timeframe_label(*self))
    }
}

/// Parse a timeframe written as a count and a unit: `30s`, `1m`, `4h`, `1d`,
/// `1w`, or in the label form `M15`, `H1`, `D1`, `W1`.
///
/// # Examples
///
/// ```
/// use tickdata::{Timeframe, parse_timeframe};
///
/// assert!(matches!(parse_timeframe("1h"), Some(Timeframe::Hours(1))));
/// assert!(matches!(
///     parse_timeframe("15m"),
///     Some(Timeframe::Minutes(15))
/// ));
/// assert!(matches!(
///     parse_timeframe("M15"),
///     Some(Timeframe::Minutes(15))
/// ));
/// assert!(matches!(parse_timeframe("H4"), Some(Timeframe::Hours(4))));
/// assert!(parse_timeframe("0m").is_none());
/// assert!(parse_timeframe("m").is_none());
/// assert!(parse_timeframe("1y").is_none());
/// ```
#[must_use]
pub fn parse_timeframe(text: &str) -> Option<Timeframe> {
    let text = text.trim();
    if text.chars().next()?.is_ascii_uppercase() {
        let mut chars = text.chars();
        let unit = chars.next()?;
        let count: u32 = chars.as_str().parse().ok()?;
        if count == 0 {
            return None;
        }
        return match unit {
            'M' => Some(Timeframe::Minutes(count)),
            'H' => Some(Timeframe::Hours(count)),
            'D' => Some(Timeframe::Days(count)),
            'W' => Some(Timeframe::Weeks(count)),
            _ => None,
        };
    }
    let split = text.find(|c: char| !c.is_ascii_digit())?;
    let (digits, unit) = text.split_at(split);
    let count: u32 = digits.parse().ok()?;
    if count == 0 {
        return None;
    }
    match unit {
        "s" => Some(Timeframe::Seconds(count)),
        "m" => Some(Timeframe::Minutes(count)),
        "h" => Some(Timeframe::Hours(count)),
        "d" => Some(Timeframe::Days(count)),
        "w" => Some(Timeframe::Weeks(count)),
        _ => None,
    }
}

/// The short label a timeframe is named by: `30s`, `1m`, `1h`, `1d`, `1w`.
///
/// # Examples
///
/// ```
/// use tickdata::{Timeframe, timeframe_label};
///
/// assert_eq!(timeframe_label(Timeframe::Minutes(15)), "15m");
/// assert_eq!(timeframe_label(Timeframe::Weeks(1)), "1w");
/// ```
#[must_use]
pub fn timeframe_label(timeframe: Timeframe) -> String {
    match timeframe {
        Timeframe::Seconds(count) => format!("{count}s"),
        Timeframe::Minutes(count) => format!("{count}m"),
        Timeframe::Hours(count) => format!("{count}h"),
        Timeframe::Days(count) => format!("{count}d"),
        Timeframe::Weeks(count) => format!("{count}w"),
    }
}

/// The largest standard rung strictly below `timeframe` that tiles it exactly.
///
/// `None` when no rung divides the timeframe, in which case the series is
/// aggregated from ticks directly.  A rung's buckets align with a multiple's:
/// minute rungs snap to the Unix epoch, while a multi-week timeframe chains
/// through `Weeks(1)` to keep the Monday anchor.
///
/// # Examples
///
/// ```
/// use tickdata::{Timeframe, chain_sub_timeframe};
///
/// assert_eq!(
///     chain_sub_timeframe(Timeframe::Minutes(15)).and_then(Timeframe::to_nanos),
///     Some(5 * 60 * 1_000_000_000),
/// );
/// assert!(chain_sub_timeframe(Timeframe::Seconds(90)).is_none());
/// ```
#[must_use]
pub fn chain_sub_timeframe(timeframe: Timeframe) -> Option<Timeframe> {
    let nanos = timeframe.to_nanos()?;
    if let Timeframe::Weeks(count) = timeframe
        && count > 1
    {
        // Weekly buckets open on Monday while the minute ladder is epoch-aligned
        // (Thursday), so a week rung must carry the weekly anchor.
        return Some(Timeframe::Weeks(1));
    }
    CHAIN_LADDER_MINUTES.iter().rev().find_map(|&minutes| {
        let rung = i64::from(minutes).checked_mul(60)?.checked_mul(SECOND)?;
        (rung < nanos && nanos % rung == 0).then_some(Timeframe::Minutes(minutes))
    })
}

/// Milliseconds since the Unix epoch of an instant, in the range a bar carries.
///
/// # Errors
///
/// `None` when the instant does not fit an `i64` of nanoseconds (roughly the
/// years 1677 to 2262), which is the range a bar's edges are stored in.
#[must_use]
pub fn bar_nanos(instant: Timestamp) -> Option<i64> {
    i64::try_from(instant.as_nanosecond()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_duration_is_the_count_times_the_unit() {
        assert_eq!(Timeframe::Seconds(30).to_nanos(), Some(30 * SECOND));
        assert_eq!(Timeframe::Minutes(1).to_nanos(), Some(60 * SECOND));
        assert_eq!(Timeframe::Hours(4).to_nanos(), Some(14_400 * SECOND));
        assert_eq!(Timeframe::Days(1).to_nanos(), Some(DAY));
        assert_eq!(Timeframe::Weeks(1).to_nanos(), Some(WEEK));
        assert_eq!(Timeframe::Seconds(0).to_nanos(), None);
        assert_eq!(Timeframe::Weeks(u32::MAX).to_nanos(), None);
    }

    #[test]
    fn a_week_opens_on_a_monday() {
        // 1970-01-05 is day 4 since the epoch and a Monday; an epoch-aligned
        // week would open on a Thursday and mislabel every bar by four days.
        let start = Timeframe::Weeks(1).bucket_start(0).expect("a bucket");
        // 1969-12-29: the Monday before the epoch's Thursday.
        assert_eq!(start, -WEEK_ANCHOR + DAY);
        assert_eq!(
            Timeframe::Weeks(1).bucket_start(i128::from(start + WEEK - 1)),
            Some(start)
        );
    }

    #[test]
    fn a_bucket_floors_a_time_before_the_epoch() {
        assert_eq!(Timeframe::Minutes(1).bucket_start(-1), Some(-60 * SECOND));
        assert_eq!(Timeframe::Minutes(1).bucket_start(0), Some(0));
        assert_eq!(
            Timeframe::Minutes(5).bucket_start(i128::from(60 * SECOND)),
            Some(0)
        );
    }

    #[test]
    fn chain_rungs_tile_and_stop_where_they_do_not() {
        assert_eq!(
            chain_sub_timeframe(Timeframe::Minutes(15)).and_then(Timeframe::to_nanos),
            Some(5 * 60 * SECOND)
        );
        assert_eq!(
            chain_sub_timeframe(Timeframe::Hours(4)).and_then(Timeframe::to_nanos),
            Some(60 * 60 * SECOND)
        );
        assert!(chain_sub_timeframe(Timeframe::Minutes(1)).is_none());
        assert!(chain_sub_timeframe(Timeframe::Seconds(90)).is_none());
        assert_eq!(
            chain_sub_timeframe(Timeframe::Weeks(2)),
            Some(Timeframe::Weeks(1))
        );
        assert_eq!(
            chain_sub_timeframe(Timeframe::Weeks(1)).and_then(Timeframe::to_nanos),
            Some(DAY)
        );
    }

    #[test]
    fn a_timeframe_round_trips_through_its_label() {
        for text in ["30s", "1m", "15m", "4h", "1d", "1w"] {
            let timeframe = parse_timeframe(text).expect(text);
            assert_eq!(timeframe_label(timeframe), text);
        }
        for text in ["M15", "H1", "D1", "W1"] {
            assert!(parse_timeframe(text).is_some(), "{text:?}");
        }
        assert_eq!(parse_timeframe("M15"), Some(Timeframe::Minutes(15)));
        assert_eq!(parse_timeframe("H4"), Some(Timeframe::Hours(4)));
        assert_eq!(parse_timeframe("D1"), Some(Timeframe::Days(1)));
        assert_eq!(parse_timeframe("W1"), Some(Timeframe::Weeks(1)));
        for text in ["", "0m", "M0", "H0", "m", "-1m", "1y", "1M", "1 m"] {
            assert!(parse_timeframe(text).is_none(), "{text:?}");
        }
    }
}
