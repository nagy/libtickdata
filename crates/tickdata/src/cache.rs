//! The bar cache: one Nix store path per series, addressed by the series' key.
//!
//! The whole series in one entry is what makes the cache simple: the store
//! publishes a path whole or not at all, so a reader that finds it finds every
//! bar.  There is no index to keep, no namespace to prune, and `nix store gc`
//! reclaims what the cache leaves behind.
//!
//! ## Keys
//!
//! A key is a SHA-256 over [`crate::program_id`], the `ohlcv` domain, the
//! source's content digest, and the timeframe in nanoseconds.  The source digest
//! is a SHA-256 over the source's name, kind and option table *plus*, for a kind
//! that reads files, the content digest of those files ([`source_digest_with`]).  So
//! an edit to a source definition and an edit to a file it reads both name a
//! different entry, and the old one stops being read.  A kind that reads
//! something else — a socket, a window it slices — must add that input to
//! [`source_digest_with`] too, or the first series it writes is served forever.
//!
//! The name an entry is filed under renders its duration in the largest unit
//! that divides it, so one duration has one entry whatever `Timeframe` it
//! arrived as: `Hours(1)` and `Minutes(60)` both name `tickdata-ohlcv-1h`.
//!
//! ## Misses and failures
//!
//! A read that fails is a miss, never an error: the caller aggregates and writes
//! the result on the way past.  A write the store refuses is reported once,
//! because the usual cause is a configuration mistake (the client is not in
//! `trusted-users`), not a transient failure.

use std::{path::PathBuf, sync::Once};

use sha2::{Digest, Sha256};
use tracing::{error, warn};

use crate::{
    bar::OhlcvBar,
    bar_archive,
    config::SourceConfig,
    program_id::program_id,
    store::{Store, StoreError},
    tick_archive::{self, MappedTicks},
    tick_column::TickColumns,
    timeframe::Timeframe,
};

/// The cache domain discriminator for bar-series keys.
const DOMAIN: &str = "ohlcv";

/// The cache domain discriminator for tick-series keys, so one source digest
/// cannot name both a tick entry and a bar entry.
const TICKS_DOMAIN: &str = "ticks";

/// The store name of one tick series.
const TICKS_NAME: &str = "tickdata-ticks";

/// Whether the cache is enabled (`TICKDATA_DISABLE_CACHE` unset).
#[must_use]
pub fn cache_enabled() -> bool {
    std::env::var_os("TICKDATA_DISABLE_CACHE").is_none()
}

/// The store the cache lives in, or `None` when caching is off or Nix is not
/// installed.
///
/// Every reader degrades to aggregation on `None`.
#[must_use]
pub fn cache_store() -> Option<Store> {
    Store::nix()
}

/// A digest rendered as lower-case hex, the spelling a store path carries.
#[must_use]
pub fn hex_digest(digest: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    digest
        .iter()
        .fold(String::with_capacity(64), |mut out, byte| {
            write!(out, "{byte:02x}").expect("writing to a String never fails");
            out
        })
}

/// The content digest of one source definition and, for a file-backed kind, of
/// the files it reads.
///
/// Name, kind and options are hashed with separators so two definitions cannot
/// hash alike by concatenation (`["ab","c"]` and `["a","bc"]`).  The option table
/// is ordered, so the digest does not depend on how the file was written.  What
/// the options alone cannot say is what the files hold: a feed is edited by
/// writing a file, not by editing the config, so the files' own content digest
/// joins the key.
///
/// `None` when a file-backed source's files cannot be hashed — an unreadable
/// file, a glob with no match.  The caller then runs without the cache, because
/// an entry it cannot key is an entry it must not write or read.
#[cfg(test)]
#[must_use]
pub fn source_digest(name: &str, config: &SourceConfig) -> Option<[u8; 32]> {
    let inputs = if config.kind == crate::feed::KIND {
        crate::feed::inputs(config).ok()
    } else {
        None
    };
    source_digest_with(name, config, inputs.as_deref())
}

/// The content digest of one source definition over a file list the caller
/// already expanded.
///
/// `None` for a file-backed kind means the caller has no list to name, so no
/// entry can be keyed.  Passing the list makes the digest and the read name the
/// same files instead of expanding the globs twice.
#[must_use]
pub fn source_digest_with(
    name: &str,
    config: &SourceConfig,
    inputs: Option<&[PathBuf]>,
) -> Option<[u8; 32]> {
    let mut hasher = definition_hasher(name, config);
    match input_digest(config, inputs) {
        Inputs::None => hasher.update(b"\0inputs:none"),
        Inputs::Digest(digest) => {
            hasher.update(b"\0inputs:");
            hasher.update(digest);
        }
        Inputs::Unknown => return None,
    }
    Some(hasher.finalize().into())
}

/// The hash of a source definition and its expanded file list, without reading
/// the files.  In-process bar memoization uses it when no content digest is
/// available; file stamps decide whether the entry still holds.
#[must_use]
pub fn source_path_key(name: &str, config: &SourceConfig, files: &[PathBuf]) -> [u8; 32] {
    let mut hasher = definition_hasher(name, config);
    hasher.update(b"\0paths:");
    for file in files {
        hasher.update(file.as_os_str().as_encoded_bytes());
        hasher.update([0]);
    }
    hasher.finalize().into()
}

/// Name, kind and option table, the part of a source key that is not its files.
fn definition_hasher(name: &str, config: &SourceConfig) -> Sha256 {
    let mut hasher = Sha256::new();
    hasher.update(name.as_bytes());
    hasher.update([0]);
    hasher.update(config.kind.as_bytes());
    for (key, value) in &config.options {
        hasher.update([0]);
        hasher.update(key.as_bytes());
        hasher.update(b"=");
        hasher.update(value.to_string().as_bytes());
    }
    hasher
}

/// The part of a source key its input files contribute.
enum Inputs {
    /// The kind reads no file, so its output follows from its options.
    None,
    /// The digest of every file the kind reads.
    Digest([u8; 32]),
    /// The kind reads files, and their content cannot be hashed right now.
    Unknown,
}

/// What a source's files contribute to its key.
fn input_digest(config: &SourceConfig, inputs: Option<&[PathBuf]>) -> Inputs {
    if config.kind != crate::feed::KIND {
        return Inputs::None;
    }
    let digest = match inputs {
        Some(files) => crate::digest::content_digest(files),
        None => return Inputs::Unknown,
    };
    digest.map_or(Inputs::Unknown, Inputs::Digest)
}

/// The cache key of one series.
fn key(digest: &[u8; 32], timeframe: Timeframe) -> Option<String> {
    let nanos = timeframe.to_nanos()?;
    let mut hasher = Sha256::new();
    hasher.update(program_id().as_bytes());
    hasher.update(DOMAIN.as_bytes());
    hasher.update(digest);
    hasher.update(nanos.to_le_bytes());
    hasher.update([u8::from(matches!(timeframe, Timeframe::Weeks(_)))]);
    Some(hex_digest(&hasher.finalize().into()))
}

/// The unit a series name is rendered in, largest first, with its length in
/// nanoseconds.  Weeks are named by the weekly variant instead, because their
/// Monday anchor differs from the epoch-aligned days.
const NAME_UNITS: &[(i64, &str)] = &[
    (86_400_000_000_000, "d"),
    (3_600_000_000_000, "h"),
    (60_000_000_000, "m"),
    (1_000_000_000, "s"),
];

/// The store name of a bar series.
///
/// Readable in `ls /nix/store`, and hashed into the path so two entries with one
/// key and different names never collide.  The largest unit that divides the
/// duration names it, which is what keeps one duration on one path: the rungs
/// `chain_sub_timeframe` hands back are `Minutes(n)`, while a caller asking for
/// an hour names `Hours(1)`, and both spell `3600 s` the same way here.
fn series_name(timeframe: Timeframe) -> String {
    if let Timeframe::Weeks(count) = timeframe {
        return format!("tickdata-ohlcv-{count}w");
    }
    let nanos = timeframe.to_nanos().unwrap_or(0);
    for &(unit, suffix) in NAME_UNITS {
        if nanos >= unit && nanos % unit == 0 {
            return format!("tickdata-ohlcv-{}{suffix}", nanos / unit);
        }
    }
    format!("tickdata-ohlcv-{nanos}s")
}

/// The store path of one series, or `None` when the timeframe has no duration.
fn series_path(store: &Store, digest: &[u8; 32], timeframe: Timeframe) -> Option<PathBuf> {
    Some(store.path(&key(digest, timeframe)?, &series_name(timeframe)))
}

/// The cache key of one tick series: the program id, the tick domain and the
/// source digest.
///
/// The digest already carries the source's name, kind, options and the content
/// of every file it reads, so an edited feed and an edited definition both name
/// a different entry.
fn tick_key(digest: &[u8; 32]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(program_id().as_bytes());
    hasher.update(TICKS_DOMAIN.as_bytes());
    hasher.update(digest);
    hex_digest(&hasher.finalize().into())
}

/// The store path of one tick series.
fn tick_path(store: &Store, digest: &[u8; 32]) -> PathBuf {
    store.path(&tick_key(digest), TICKS_NAME)
}

/// Map the stored tick series for `digest`, or `None` on any miss.
///
/// A miss is not an error and never reaches the caller: no store, no entry, a
/// blob of another form or a truncated one all answer `None`, and the loader
/// parses the files instead.  A hit hands out the columns in place.  An entry
/// that is there but unreadable is dropped where the store is ours to repair, so
/// a damaged file cannot be a permanent silent miss (the bar path does the same).
#[must_use]
pub fn try_load_ticks(digest: &[u8; 32]) -> Option<MappedTicks> {
    let store = cache_store()?;
    let path = tick_path(&store, digest);
    let mapped = tick_archive::MappedTicks::new(Store::map(&path)?);
    if mapped.is_none() {
        store.discard(&path);
        warn!("ignoring unusable tick cache {}", path.display());
    }
    mapped
}

/// Store the tick series `digest` names, answering whether the entry is there
/// now.
///
/// Best-effort like every cache write: the caller already holds the columns, so
/// a store that refuses the write reports once and the answer stands.  An empty
/// series is not cached.
pub fn store_ticks(digest: &[u8; 32], columns: &TickColumns, skipped: u64) -> bool {
    if columns.is_empty() {
        return false;
    }
    let Some(store) = cache_store() else {
        return false;
    };
    let Some(bytes) = tick_archive::encode(columns, skipped) else {
        warn_once_unencodable("tick");
        return false;
    };
    match store.write(&tick_path(&store, digest), &bytes) {
        Ok(()) => true,
        Err(error) => {
            warn_once(&error);
            false
        }
    }
}

/// Load cached bars for `digest` at `timeframe`, if an entry exists.
///
/// Returns `None` on any cache miss, including no store, an entry that fails to
/// validate, or one whose columns disagree.  A hit carries the count of rows the
/// original read skipped, so a warm run reports what a cold one would.
pub fn try_load(digest: &[u8; 32], timeframe: Timeframe) -> Option<(Vec<OhlcvBar>, u64)> {
    let store = cache_store()?;
    let path = series_path(&store, digest, timeframe)?;
    let blob = Store::map(&path)?;
    if let Some(cached) = bar_archive::decode(&blob) {
        return Some(cached);
    }
    // A path the store already holds is never rewritten, so a damaged entry
    // would be a miss on every later run; drop it where the store is ours to
    // repair.
    store.discard(&path);
    warn!("ignoring unusable bar cache {}", path.display());
    None
}

/// The extent of the cached bars: the first bar's open and the last bar's close,
/// in nanoseconds.
///
/// A reader that wants only the two edges must not decode the series to find
/// them, so this validates the archive and reads them out of its chunk headers.
/// `None` on any miss.
#[must_use]
pub fn try_load_extent(digest: &[u8; 32], timeframe: Timeframe) -> Option<(i64, i64)> {
    let store = cache_store()?;
    let path = series_path(&store, digest, timeframe)?;
    let blob = Store::map(&path)?;
    bar_archive::extent(&blob)
}

/// Store `bars` in the cache for `digest` at `timeframe`.
///
/// Best-effort: a write the store refuses is reported once and then dropped.  A
/// cache entry is an optimization, so a stopped daemon or a keyed-out client must
/// not fail a command that already has its answer.  An empty series, or one
/// whose decimal mantissa does not fit a column entry, is not cached at all.
pub fn store_cached(digest: &[u8; 32], timeframe: Timeframe, bars: &[OhlcvBar], skipped: u64) {
    if bars.is_empty() {
        return;
    }
    let Some(store) = cache_store() else {
        return;
    };
    let Some(bytes) = bar_archive::encode(bars, skipped) else {
        warn_once_unencodable("bar");
        return;
    };
    let Some(path) = series_path(&store, digest, timeframe) else {
        return;
    };
    if let Err(error) = store.write(&path, &bytes) {
        warn_once(&error);
    }
}

/// Report once that a series is too wide to cache.
///
/// A mantissa that does not fit the column's `i64` means the series can never
/// be stored, so every later run aggregates it again.  That is a quiet
/// performance cliff, and the value that caused it belongs in the message a
/// user can act on.
fn warn_once_unencodable(what: &str) {
    static BAR_WARNED: Once = Once::new();
    static TICK_WARNED: Once = Once::new();
    let warned = if what == "bar" {
        &BAR_WARNED
    } else {
        &TICK_WARNED
    };
    warned.call_once(|| {
        warn!(
            "a {what} series carries a value wider than a 64-bit mantissa, so it is not cached; \
             every run aggregates it again"
        );
    });
}

/// Report the first cache-write failure of the process.
///
/// Repeating it per entry would bury whatever the command was actually doing, and
/// the usual cause — a client missing from `trusted-users` — is one fix.
fn warn_once(error: &StoreError) {
    static WARNED: Once = Once::new();
    WARNED.call_once(|| {
        error!(
            "cannot write the cache: {error}\nhint: set TICKDATA_DISABLE_CACHE=1 to run without \
             the cache"
        );
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;

    fn source(kind: &str, options: &[(&str, toml::Value)]) -> SourceConfig {
        let mut table = toml::Table::new();
        for (key, value) in options {
            table.insert((*key).to_owned(), value.clone());
        }
        SourceConfig {
            kind: kind.to_owned(),
            options: table,
        }
    }

    #[test]
    fn a_digest_notices_a_name_a_kind_and_an_option() {
        let base = source("demo", &[("count", toml::Value::Integer(3))]);
        let digest = source_digest("demo", &base);

        assert_eq!(digest, source_digest("demo", &base));
        assert_ne!(digest, source_digest("other", &base));
        assert_ne!(
            digest,
            source_digest(
                "demo",
                &source("demo2", &[("count", toml::Value::Integer(3))])
            )
        );
        assert_ne!(
            digest,
            source_digest(
                "demo",
                &source("demo", &[("count", toml::Value::Integer(4))])
            )
        );
    }

    #[test]
    fn two_definitions_cannot_hash_alike_by_concatenation() {
        // `["ab", "c"]` and `["a", "bc"]` concatenate to the same bytes; the
        // separators are what keep their digests apart.
        let left = source("ab", &[]);
        let right = source("a", &[("b", toml::Value::String("c".to_owned()))]);
        assert_ne!(source_digest("x", &left), source_digest("x", &right));
    }

    #[test]
    fn a_key_names_the_duration_and_the_digest() {
        let digest = [7_u8; 32];
        assert_ne!(
            key(&digest, Timeframe::Minutes(1)),
            key(&digest, Timeframe::Minutes(5))
        );
        assert_ne!(
            key(&digest, Timeframe::Minutes(1)),
            key(&[8_u8; 32], Timeframe::Minutes(1))
        );
        assert_eq!(
            key(&digest, Timeframe::Minutes(1)),
            key(&digest, Timeframe::Minutes(1))
        );
        assert_ne!(
            key(&digest, Timeframe::Weeks(1)),
            key(&digest, Timeframe::Days(7)),
            "weeks open on Monday, days on the epoch"
        );
    }

    #[test]
    fn a_series_name_is_readable() {
        assert_eq!(series_name(Timeframe::Minutes(15)), "tickdata-ohlcv-15m");
        assert_eq!(series_name(Timeframe::Hours(1)), "tickdata-ohlcv-1h");
        assert_eq!(series_name(Timeframe::Minutes(720)), "tickdata-ohlcv-12h");
        assert_eq!(series_name(Timeframe::Seconds(90)), "tickdata-ohlcv-90s");
        assert_eq!(series_name(Timeframe::Days(1)), "tickdata-ohlcv-1d");
        assert_eq!(series_name(Timeframe::Days(7)), "tickdata-ohlcv-7d");
        assert_eq!(series_name(Timeframe::Weeks(1)), "tickdata-ohlcv-1w");
    }

    /// The entries a cold run writes and a later hit reads must be the same
    /// path, whichever `Timeframe` the two callers spelled.
    #[test]
    fn one_duration_has_one_entry() {
        let store = Store::at("/nix/store");
        let digest = [1_u8; 32];

        assert_eq!(
            series_path(&store, &digest, Timeframe::Hours(1)),
            series_path(&store, &digest, Timeframe::Minutes(60)),
        );
        assert_eq!(
            series_path(&store, &digest, Timeframe::Days(1)),
            series_path(&store, &digest, Timeframe::Minutes(1440)),
        );
        assert_ne!(
            series_path(&store, &digest, Timeframe::Weeks(1)),
            series_path(&store, &digest, Timeframe::Days(7)),
            "weeks and days with one duration are different bucket grids"
        );
        assert!(series_path(&store, &digest, Timeframe::Seconds(0)).is_none());
    }

    /// The key a file-backed source is cached under moves with its files, not
    /// only with its config: a feed is edited by writing a file.
    #[test]
    fn a_file_source_key_follows_the_bytes() {
        let dir = std::env::temp_dir().join(format!("tickdata-cache-key-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a creatable scratch directory");
        let file = dir.join("ticks.csv");
        std::fs::write(&file, "timestamp,price\n2024-01-01T00:00:00Z,100\n")
            .expect("a written file");
        let config = Config::parse(&format!(
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\n",
            file.display()
        ))
        .expect("a valid config");
        let source = &config.sources["ticks"];
        let first = source_digest("ticks", source).expect("a digest");
        assert_eq!(source_digest("ticks", source), Some(first));

        // A second row moves both the mtime and the size stamp.
        std::fs::write(
            &file,
            "timestamp,price\n2024-01-01T00:00:00Z,100\n2024-01-01T00:01:00Z,101\n",
        )
        .expect("a written file");
        let second = source_digest("ticks", source).expect("a digest");
        assert_ne!(first, second);

        std::fs::remove_dir_all(&dir).expect("a removable scratch directory");
    }

    /// A round trip through a scratch store, so the test never touches the
    /// machine's own.
    #[test]
    fn a_tick_series_round_trips_through_a_scratch_store() {
        let digest = [7u8; 32];
        let columns = crate::TickColumns::from_rows(
            [
                (1, "100.5".parse().expect("a decimal")),
                (2, "101".parse().expect("a decimal")),
            ],
            Some(crate::Symbol::new("ES").expect("a valid symbol")),
        )
        .expect("rows fit");

        assert!(
            try_load_ticks(&digest).is_none(),
            "no entry was written yet"
        );
        assert!(store_ticks(&digest, &columns, 3));
        let mapped = try_load_ticks(&digest).expect("the entry just written");
        assert_eq!(mapped.skipped(), 3);
        let slice = mapped.slice();
        assert_eq!(slice.len(), 2);
        assert_eq!(slice.price(0).expect("a valid price").as_f64(), 100.5);
        assert_eq!(
            slice.symbol().map(ToString::to_string).as_deref(),
            Some("ES")
        );

        let other = [8u8; 32];
        assert!(try_load_ticks(&other).is_none(), "one digest, one entry");
    }

    #[test]
    fn a_series_round_trips_through_a_scratch_store() {
        let dir = std::env::temp_dir().join(format!("tickdata-cache-test-{}", std::process::id()));
        let store = Store::at(&dir);
        let digest = source_digest("demo", &source("demo", &[])).expect("a digest");
        let timeframe = Timeframe::Minutes(1);
        let path = series_path(&store, &digest, timeframe).expect("a duration");
        let ticks = [crate::Tick::new(
            crate::Symbol::new("TEST").expect("a valid symbol"),
            crate::Timestamp::from_second(0).unwrap(),
            crate::Price::from_f64(100.0).expect("a finite price"),
        )];
        let bars = crate::bar::aggregate_slice(&ticks, timeframe).unwrap();
        let blob = bar_archive::encode(&bars, 0).expect("cacheable bars");
        store.write(&path, &blob).unwrap();

        assert_eq!(
            bar_archive::decode(&Store::map(&path).unwrap()),
            Some((bars, 0))
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
