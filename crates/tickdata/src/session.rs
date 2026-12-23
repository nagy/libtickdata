//! One parsed series and its bar series per source, reused within a process.
//!
//! A series is derived from its files, and a process that asks for two
//! timeframes of the same source should not read and sort those files twice.
//! The tick archive (see [`crate::tick_archive`]) answers that across processes;
//! this memo answers it inside one, and it also covers the case the archive
//! cannot: a run with the cache switched off still reuses what it parsed.  Bars
//! are memoized per timeframe for the same reason: a repeated load skips both
//! decoding the bar archive and re-aggregating the tick columns.
//!
//! The memo holds at most [`MAX_SESSIONS`] series, in insertion order, and a
//! series is dropped by file stamps rather than by time: an entry is served only
//! while the files still fingerprint the way they did when it was parsed, so an
//! edited feed replaces its entry instead of answering stale ticks.  The stamps
//! are the same (mtime, size) pair `common_nix_store::Fingerprint` uses
//! everywhere, with the same documented blind spot: a writer that rewrites the
//! bytes and restores the mtime is not noticed.  A caller that has a content
//! digest keys the entry by it instead, and then a changed file is a different
//! key rather than a stamp comparison.
//!
//! The lock is never held across a parse: one caller parses a file set while
//! the others yield to rayon and recheck the memo, so a concurrent read does
//! not parse the same bytes twice.

use std::sync::{Arc, LazyLock, Mutex};

use common_nix_store::Fingerprint;

use crate::{
    bar::OhlcvBar,
    tick_archive::MappedTicks,
    tick_column::{TickColumns, TickSlice},
    timeframe::Timeframe,
};

/// How many parsed series one process keeps.
const MAX_SESSIONS: usize = 4;

/// How many bar series one process keeps across every source.
const MAX_BAR_SERIES: usize = 16;

/// Where a series lives: its own columns, or the mapping they were read from.
#[derive(Debug)]
pub enum Body {
    /// The parse that just happened, still in anonymous memory.
    Columns(TickColumns),
    /// A mapped cache entry, whose columns are page cache.
    Mapped(MappedTicks),
}

/// A loaded tick series and the count its read skipped.
#[derive(Debug)]
pub struct Series {
    body: Body,
    skipped: u64,
}

impl Series {
    /// A series that was just parsed.
    pub(crate) const fn columns(columns: TickColumns, skipped: u64) -> Self {
        Self {
            body: Body::Columns(columns),
            skipped,
        }
    }

    /// A series read from a mapped cache entry.
    pub(crate) const fn mapped(mapped: MappedTicks) -> Self {
        Self {
            skipped: mapped.skipped(),
            body: Body::Mapped(mapped),
        }
    }

    /// The series as a borrowed slice.
    pub(crate) fn slice(&self) -> TickSlice<'_> {
        match &self.body {
            Body::Columns(columns) => columns.as_slice(),
            Body::Mapped(mapped) => mapped.slice(),
        }
    }

    /// The parsed columns, when this series still holds them.
    ///
    /// `None` for a mapped series: its columns are the mapping, and a writer
    /// that wants bytes re-encodes them from the slice.
    pub(crate) const fn own_columns(&self) -> Option<&TickColumns> {
        match &self.body {
            Body::Columns(columns) => Some(columns),
            Body::Mapped(_) => None,
        }
    }

    /// Malformed rows the read that built this series skipped.
    pub(crate) const fn skipped(&self) -> u64 {
        self.skipped
    }
}

/// One memoized series, with the stamps it was parsed under.
struct Entry {
    /// The files plus every parse option, or the content digest when the caller
    /// had one.
    key: Vec<u8>,
    stamps: Vec<Fingerprint>,
    series: Arc<Series>,
}

/// The parsed series of this process, oldest first.
static SESSIONS: LazyLock<Mutex<Vec<Entry>>> = LazyLock::new(|| Mutex::new(Vec::new()));

/// The series for `key`, when its files still stamp the way they did.
///
/// A poisoned memo is a miss, never an error: the caller parses.
pub fn get(key: &[u8], stamps: &[Fingerprint]) -> Option<Arc<Series>> {
    let sessions = SESSIONS.lock().ok()?;
    sessions
        .iter()
        .rev()
        .find(|entry| entry.key == key && entry.stamps == stamps)
        .map(|entry| Arc::clone(&entry.series))
}

/// One memoized bar series, with the identity it was built for.
struct BarEntry {
    key: Vec<u8>,
    stamps: Vec<Fingerprint>,
    timeframe: Timeframe,
    bars: Arc<Vec<OhlcvBar>>,
    skipped: u64,
}

/// The parsed bar series of this process, oldest first.
static BAR_SESSIONS: LazyLock<Mutex<Vec<BarEntry>>> = LazyLock::new(|| Mutex::new(Vec::new()));

/// The bars for `key` at `timeframe`, when their files still stamp the way they
/// did.
pub fn get_bars(
    key: &[u8],
    stamps: &[Fingerprint],
    timeframe: Timeframe,
) -> Option<(Arc<Vec<OhlcvBar>>, u64)> {
    let sessions = BAR_SESSIONS.lock().ok()?;
    sessions
        .iter()
        .rev()
        .find(|entry| entry.key == key && entry.timeframe == timeframe && entry.stamps == stamps)
        .map(|entry| (Arc::clone(&entry.bars), entry.skipped))
}

/// Remember `bars` for `key` at `timeframe`.
///
/// The same replacement and pinning rules as the tick series: identical stamps
/// keep the first result, changed stamps replace it, and a bar series a caller
/// still holds is not evicted to make room.
pub fn put_bars(
    key: Vec<u8>,
    stamps: Vec<Fingerprint>,
    timeframe: Timeframe,
    bars: Arc<Vec<OhlcvBar>>,
    skipped: u64,
) {
    let Ok(mut sessions) = BAR_SESSIONS.lock() else {
        return;
    };
    if let Some(entry) = sessions
        .iter_mut()
        .find(|entry| entry.key == key && entry.timeframe == timeframe)
    {
        if entry.stamps == stamps {
            return;
        }
        entry.stamps = stamps;
        entry.bars = bars;
        entry.skipped = skipped;
        return;
    }
    while sessions.len() >= MAX_BAR_SERIES {
        let Some(oldest) = sessions
            .iter()
            .position(|entry| Arc::strong_count(&entry.bars) == 1)
        else {
            break;
        };
        sessions.remove(oldest);
    }
    sessions.push(BarEntry {
        key,
        stamps,
        timeframe,
        bars,
        skipped,
    });
}

/// Remember `series` for `key`.
///
/// An entry stored under the same key and the same stamps keeps its series: the
/// parse that won the race is as good as this one, and the caller holds its own
/// handle either way.  An entry under the same key but different stamps is the
/// one this replaces: the files changed, so the old series is what the memo
/// exists to stop serving.
pub fn put(key: Vec<u8>, stamps: Vec<Fingerprint>, series: Arc<Series>) {
    let Ok(mut sessions) = SESSIONS.lock() else {
        return;
    };
    if let Some(entry) = sessions.iter_mut().find(|entry| entry.key == key) {
        if entry.stamps == stamps {
            return;
        }
        entry.stamps = stamps;
        entry.series = series;
        return;
    }
    while sessions.len() >= MAX_SESSIONS {
        let Some(oldest) = sessions
            .iter()
            .position(|entry| Arc::strong_count(&entry.series) == 1)
        else {
            break;
        };
        sessions.remove(oldest);
    }
    sessions.push(Entry {
        key,
        stamps,
        series,
    });
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::{get, get_bars, put, put_bars};
    use crate::{tick::Symbol, tick_column::TickColumns, timeframe::Timeframe};

    fn series() -> std::sync::Arc<super::Series> {
        std::sync::Arc::new(super::Series::columns(
            TickColumns::from_rows([(1, dec!(2))], Some(Symbol::new("ES").ok().unwrap()))
                .expect("rows fit"),
            0,
        ))
    }

    #[test]
    fn a_put_series_comes_back_for_the_same_key_and_stamps() {
        let key = b"a put series comes back".to_vec();
        let series = series();
        put(key.clone(), Vec::new(), std::sync::Arc::clone(&series));

        let found = get(&key, &[]).expect("the series just stored");
        assert!(std::sync::Arc::ptr_eq(&found, &series));
        assert_eq!(found.slice().len(), 1);
    }

    #[test]
    fn a_new_stamp_replaces_the_entry_it_does_not_keep_it() {
        use common_nix_store::Fingerprint;

        let key = b"a new stamp replaces the entry".to_vec();
        let before = Fingerprint::Stat {
            mtime_ns: 1,
            size: 2,
        };
        let after = Fingerprint::Stat {
            mtime_ns: 1,
            size: 3,
        };
        let first = series();
        let second = series();
        put(key.clone(), vec![before], std::sync::Arc::clone(&first));
        put(key.clone(), vec![after], std::sync::Arc::clone(&second));

        let found = get(&key, &[after]).expect("the series the new stamps name");
        assert!(std::sync::Arc::ptr_eq(&found, &second));
        assert!(
            get(&key, &[before]).is_none(),
            "the replaced series must not answer for its old stamps"
        );
    }

    #[test]
    fn a_pinned_series_is_not_evicted() {
        let key = b"a pinned series is not evicted".to_vec();
        let pinned = series();
        put(key.clone(), Vec::new(), std::sync::Arc::clone(&pinned));
        for index in 0..8 {
            let other = format!("pinned eviction filler {index}").into_bytes();
            put(other, Vec::new(), series());
        }
        let found = get(&key, &[]).expect("the pinned entry stays in the memo");
        assert!(std::sync::Arc::ptr_eq(&found, &pinned));
    }

    #[test]
    fn bars_round_trip_per_timeframe_and_replace_on_new_stamps() {
        use common_nix_store::Fingerprint;

        let key = b"bars round trip".to_vec();
        let bars = std::sync::Arc::new(Vec::new());
        let before = Fingerprint::Stat {
            mtime_ns: 1,
            size: 2,
        };
        let after = Fingerprint::Stat {
            mtime_ns: 1,
            size: 3,
        };
        put_bars(
            key.clone(),
            vec![before],
            Timeframe::Minutes(1),
            std::sync::Arc::clone(&bars),
            7,
        );
        let (found, skipped) = get_bars(&key, &[before], Timeframe::Minutes(1)).expect("hit");
        assert!(std::sync::Arc::ptr_eq(&found, &bars));
        assert_eq!(skipped, 7);
        assert!(get_bars(&key, &[before], Timeframe::Minutes(5)).is_none());

        let replacement = std::sync::Arc::new(Vec::new());
        put_bars(
            key.clone(),
            vec![after],
            Timeframe::Minutes(1),
            std::sync::Arc::clone(&replacement),
            9,
        );
        let (found, skipped) = get_bars(&key, &[after], Timeframe::Minutes(1)).expect("hit");
        assert!(std::sync::Arc::ptr_eq(&found, &replacement));
        assert_eq!(skipped, 9);
        assert!(get_bars(&key, &[before], Timeframe::Minutes(1)).is_none());
    }

    #[test]
    fn changed_stamps_are_a_miss() {
        use common_nix_store::Fingerprint;

        let key = b"changed stamps are a miss".to_vec();
        put(
            key.clone(),
            vec![Fingerprint::Stat {
                mtime_ns: 1,
                size: 2,
            }],
            series(),
        );
        assert!(
            get(
                &key,
                &[Fingerprint::Stat {
                    mtime_ns: 1,
                    size: 3
                }]
            )
            .is_none()
        );
    }
}
