//! The UTC calendar date of an instant, and the weekend check built on it.

use jiff::{Timestamp, tz::TimeZone};

use crate::bar::OhlcvBar;

/// A calendar date in UTC.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct Date(jiff::civil::Date);

impl Date {
    /// The year.
    #[must_use]
    pub fn year(self) -> i16 {
        self.0.year()
    }

    /// The month, from 1 to 12.
    #[must_use]
    pub fn month(self) -> i8 {
        self.0.month()
    }

    /// The day of the month, from 1 to 31.
    #[must_use]
    pub fn day(self) -> i8 {
        self.0.day()
    }

    /// Whether the date is a Saturday or a Sunday.
    #[must_use]
    pub fn is_weekend(self) -> bool {
        matches!(
            self.0.weekday(),
            jiff::civil::Weekday::Saturday | jiff::civil::Weekday::Sunday
        )
    }
}

impl From<Timestamp> for Date {
    fn from(timestamp: Timestamp) -> Self {
        Self(timestamp.to_zoned_datetime(TimeZone::UTC).date())
    }
}

impl std::fmt::Display for Date {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The UTC date a bar opened on.
#[must_use]
pub fn date_of(bar: &OhlcvBar) -> Date {
    Date::from(bar.ts_open)
}

/// Whether the instant falls on a Saturday or a Sunday in UTC.
#[must_use]
pub fn is_weekend(timestamp: Timestamp) -> bool {
    Date::from(timestamp).is_weekend()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instant(text: &str) -> Timestamp {
        text.parse().expect("an RFC 3339 instant")
    }

    #[test]
    fn a_timestamp_becomes_its_utc_date() {
        let date = Date::from(instant("2024-01-06T23:59:59Z"));
        assert_eq!((date.year(), date.month(), date.day()), (2024, 1, 6));
        assert_eq!(date.to_string(), "2024-01-06");
    }

    #[test]
    fn a_weekend_is_saturday_or_sunday() {
        assert!(is_weekend(instant("2024-01-06T12:00:00Z")));
        assert!(is_weekend(instant("2024-01-07T12:00:00Z")));
        assert!(!is_weekend(instant("2024-01-08T12:00:00Z")));
        assert!(!is_weekend(instant("1970-01-01T00:00:00Z")));
    }
}
