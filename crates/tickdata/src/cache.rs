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

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, LazyLock, Mutex, Once},
};

#[cfg(test)]
use common_nix_store::StorePath;
use common_nix_store::{
    Cache, Digest, EntryName, FileDigestCache, Fingerprint, KeyHasher, Store, hash_files,
};
use tracing::warn;

use crate::{
    bar::OhlcvBar,
    bar_archive,
    config::SourceConfig,
    program_id::program_id,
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

/// The store the cache lives in, or `None` when Nix is not installed.
///
/// Unit tests get a per-process scratch store so they never touch the machine's
/// real store.  The CLI binary always discovers the real store.
fn store() -> Option<Store> {
    #[cfg(test)]
    if std::env::var_os("NIX_STORE_DIR").is_none() {
        let root = std::env::temp_dir().join(format!("tickdata-test-store-{}", std::process::id()));
        std::fs::create_dir_all(&root).ok()?;
        return Store::at(&root).ok();
    }
    let Some(requested) = std::env::var_os("NIX_STORE_DIR").filter(|dir| !dir.is_empty()) else {
        return Store::nix();
    };
    let root = PathBuf::from(requested);
    std::fs::create_dir_all(&root).ok()?;
    let root = root.canonicalize().ok()?;
    if root.as_path() == std::path::Path::new("/nix/store") {
        return Store::nix();
    }
    Store::at(root).ok()
}

/// Whether a store is reachable for this process.
#[must_use]
pub fn store_available() -> bool {
    store().is_some()
}

/// The process-wide cache handle, with its warn-once state and disable hint.
fn cache() -> Option<&'static Cache> {
    static CACHE: LazyLock<Option<Cache>> = LazyLock::new(|| {
        if !cache_enabled() {
            return None;
        }
        Some(Cache::new(store()?).with_hint("TICKDATA_DISABLE_CACHE"))
    });
    CACHE.as_ref()
}

/// The directory the durable input-digest stamps live in.
///
/// `TICKDATA_DIGEST_STORE` names the directory (one file per path list lives
/// inside it); otherwise `$XDG_CACHE_HOME/tickdata/digest-stamps` or
/// `~/.cache/tickdata/digest-stamps`.  The default moved off the old single
/// `digests` file so a pre-existing file cannot block the new directory.  A
/// custom value naming a regular file is treated as no durable directory.
fn digest_dir() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("TICKDATA_DIGEST_STORE") {
        let path = PathBuf::from(path);
        return (!path.exists() || path.is_dir()).then_some(path);
    }
    if let Some(dir) = std::env::var_os("XDG_CACHE_HOME") {
        return Some(PathBuf::from(dir).join("tickdata").join("digest-stamps"));
    }
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache/tickdata/digest-stamps"))
}

/// One in-process memo when no durable digest directory is available.
type MemoryMemo = HashMap<Vec<PathBuf>, (Vec<Fingerprint>, Digest)>;

/// Durable file-digest memos by directory, plus the no-directory process memo.
static DIGEST_CACHES: LazyLock<Mutex<HashMap<PathBuf, Arc<FileDigestCache>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static MEMORY_MEMO: LazyLock<Mutex<MemoryMemo>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// The content digest of the files, or `None` when they cannot be hashed.
///
/// A host without a cache directory still keeps the in-process memo; only the
/// durable stamp tier is skipped.
fn content_digest(files: &[PathBuf]) -> Option<Digest> {
    if let Some(dir) = digest_dir() {
        let cache = {
            let mut caches = DIGEST_CACHES.lock().ok()?;
            Arc::clone(
                caches
                    .entry(dir.clone())
                    .or_insert_with(|| Arc::new(FileDigestCache::new(dir))),
            )
        };
        return cache.digest(files).ok();
    }
    memory_digest(files)
}

/// The content digest with only the process memo available.
fn memory_digest(files: &[PathBuf]) -> Option<Digest> {
    loop {
        let stamps = common_nix_store::of_paths(files).ok()?;
        if let Some(digest) = MEMORY_MEMO.lock().ok().and_then(|memo| {
            memo.get(files)
                .filter(|(known, _)| *known == stamps)
                .map(|(_, digest)| *digest)
        }) {
            return Some(digest);
        }
        let digest = hash_files(files).ok()?;
        if common_nix_store::of_paths(files).ok()? != stamps {
            continue;
        }
        if let Ok(mut memo) = MEMORY_MEMO.lock() {
            memo.insert(files.to_vec(), (stamps, digest));
        }
        return Some(digest);
    }
}

/// The file stamps for a list, or none when one cannot be stated.
///
/// An empty stamp list mismatches every stored entry, so a stamp error turns a
/// memo lookup into a miss instead of serving stale data.
pub fn stamps(files: &[PathBuf]) -> Vec<Fingerprint> {
    common_nix_store::of_paths(files).unwrap_or_default()
}

/// The content digest of one source definition and, for a file-backed kind, of
/// the files it reads.
///
/// `None` when a file-backed source's files cannot be hashed — an unreadable
/// file, a glob with no match.  The caller then runs without the cache, because
/// an entry it cannot key is an entry it must not write or read.
#[cfg(test)]
#[must_use]
pub fn source_digest(name: &str, config: &SourceConfig) -> Option<Digest> {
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
) -> Option<Digest> {
    let mut hasher = definition_hasher("source", name, config);
    match input_digest(config, inputs) {
        Inputs::None => hasher = hasher.field(b"inputs:none"),
        Inputs::Digest(digest) => hasher = hasher.field(b"inputs:").field(digest.as_bytes()),
        Inputs::Unknown => return None,
    }
    Some(hasher.finish())
}

/// The hash of a source definition and its expanded file list, without reading
/// the files.  In-process bar memoization uses it when no content digest is
/// available; file stamps decide whether the entry still holds.
#[must_use]
pub fn source_path_key(name: &str, config: &SourceConfig, files: &[PathBuf]) -> Digest {
    let mut hasher = definition_hasher("source-paths", name, config);
    for file in files {
        hasher = hasher.field(file.as_os_str().as_encoded_bytes());
    }
    hasher.finish()
}

/// Name, kind and option table, the part of a source key that is not its files.
fn definition_hasher(domain: &str, name: &str, config: &SourceConfig) -> KeyHasher {
    let mut hasher = KeyHasher::new(&program_id(), domain)
        .text(name)
        .text(&config.kind);
    for (key, value) in &config.options {
        hasher = hasher.text(key).text(&value.to_string());
    }
    hasher
}

/// The part of a source key its input files contribute.
enum Inputs {
    /// The kind reads no file, so its output follows from its options.
    None,
    /// The digest of every file the kind reads.
    Digest(Digest),
    /// The kind reads files, and their content cannot be hashed right now.
    Unknown,
}

/// What a source's files contribute to its key.
fn input_digest(config: &SourceConfig, inputs: Option<&[PathBuf]>) -> Inputs {
    if config.kind != crate::feed::KIND {
        return Inputs::None;
    }
    let digest = match inputs {
        Some(files) => content_digest(files),
        None => return Inputs::Unknown,
    };
    digest.map_or(Inputs::Unknown, Inputs::Digest)
}

/// The cache key of one series.
fn key(digest: &Digest, timeframe: Timeframe) -> Option<Digest> {
    let nanos = timeframe.to_nanos()?;
    let hasher = KeyHasher::new(&program_id(), DOMAIN)
        .field(digest.as_bytes())
        .field(nanos.to_le_bytes())
        .field([u8::from(matches!(timeframe, Timeframe::Weeks(_)))]);
    Some(hasher.finish())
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

/// The validated entry name of a bar series.
fn series_entry_name(timeframe: Timeframe) -> EntryName {
    EntryName::sanitize(&series_name(timeframe))
}

/// The store path of one series, or `None` when the timeframe has no duration.
#[cfg(test)]
fn series_path(store: &Store, digest: &Digest, timeframe: Timeframe) -> Option<StorePath> {
    Some(store.path(&key(digest, timeframe)?, &series_entry_name(timeframe)))
}

/// The cache key of one tick series: the program id, the tick domain and the
/// source digest.
///
/// The digest already carries the source's name, kind, options and the content
/// of every file it reads, so an edited feed and an edited definition both name
/// a different entry.
fn tick_key(digest: &Digest) -> Digest {
    KeyHasher::new(&program_id(), TICKS_DOMAIN)
        .field(digest.as_bytes())
        .finish()
}

/// The store name of the tick series.
fn tick_name() -> EntryName {
    EntryName::sanitize(TICKS_NAME)
}

/// Map the stored tick series for `digest`, or `None` on any miss.
///
/// A miss is not an error and never reaches the caller: no store, no entry, a
/// blob of another form or a truncated one all answer `None`, and the loader
/// parses the files instead.  A hit hands out the columns in place.  An entry
/// that is there but unreadable is dropped where the store is ours to repair, so
/// a damaged file cannot be a permanent silent miss (the bar path does the same).
#[must_use]
pub fn try_load_ticks(digest: &Digest) -> Option<MappedTicks> {
    let cache = cache()?;
    cache.get_with(
        &tick_key(digest),
        &tick_name(),
        tick_archive::MappedTicks::new,
    )
}

/// Store the tick series `digest` names, answering whether the entry is there
/// now.
///
/// Best-effort like every cache write: the caller already holds the columns, so
/// a store that refuses the write reports once and the answer stands.  An empty
/// series is not cached.  Bar loads never call this; only explicit tick loads
/// write a tick entry.
pub fn store_ticks(digest: &Digest, columns: &TickColumns, skipped: u64) -> bool {
    if columns.is_empty() {
        return false;
    }
    let Some(cache) = cache() else {
        return false;
    };
    let Some(bytes) = tick_archive::encode(columns, skipped) else {
        warn_once_unencodable("tick");
        return false;
    };
    cache.put(&tick_key(digest), &tick_name(), &bytes)
}

/// Load cached bars for `digest` at `timeframe`, if an entry exists.
///
/// Returns `None` on any cache miss, including no store, an entry that fails to
/// validate, or one whose columns disagree.  A hit carries the count of rows the
/// original read skipped, so a warm run reports what a cold one would.
pub fn try_load(digest: &Digest, timeframe: Timeframe) -> Option<(Vec<OhlcvBar>, u64)> {
    let cache = cache()?;
    let key = key(digest, timeframe)?;
    let name = series_entry_name(timeframe);
    cache.get_with(&key, &name, |mapping| {
        bar_archive::decode(mapping.as_slice(), timeframe)
    })
}

/// The extent of the cached bars: the first bar's open and the last bar's close,
/// in nanoseconds.
///
/// A reader that wants only the two edges must not decode the series to find
/// them, so this validates the archive and reads them out of its chunk headers.
/// `None` on any miss.
#[must_use]
pub fn try_load_extent(digest: &Digest, timeframe: Timeframe) -> Option<(i64, i64)> {
    let cache = cache()?;
    let key = key(digest, timeframe)?;
    let name = series_entry_name(timeframe);
    cache.get_with(&key, &name, |mapping| {
        bar_archive::extent(mapping.as_slice(), timeframe)
    })
}

/// Store `bars` in the cache for `digest` at `timeframe`.
///
/// Best-effort: a write the store refuses is reported once and then dropped.  A
/// cache entry is an optimization, so a stopped daemon or a keyed-out client must
/// not fail a command that already has its answer.  An empty series, or one the
/// archive cannot represent exactly, is not cached at all.
pub fn store_cached(digest: &Digest, timeframe: Timeframe, bars: &[OhlcvBar], skipped: u64) {
    if bars.is_empty() {
        return;
    }
    let Some(cache) = cache() else {
        return;
    };
    let Some(bytes) = bar_archive::encode(bars, timeframe, skipped) else {
        warn_once_unencodable("bar");
        return;
    };
    let Some(key) = key(digest, timeframe) else {
        return;
    };
    cache.put(&key, &series_entry_name(timeframe), &bytes[..]);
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
            "a {what} series cannot be encoded into the cache columns, so it is not cached; every \
             run recomputes it"
        );
    });
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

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
        let digest = Digest::from([7_u8; 32]);
        assert_ne!(
            key(&digest, Timeframe::Minutes(1)),
            key(&digest, Timeframe::Minutes(5))
        );
        assert_ne!(
            key(&digest, Timeframe::Minutes(1)),
            key(&Digest::from([8_u8; 32]), Timeframe::Minutes(1))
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
        let store = Store::at("/nix/store").unwrap();
        let digest = Digest::from([1_u8; 32]);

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
            "[sources.ticks]\nkind = \"files\"\npath = \"{}\"\nsymbol = \"ES\"\n",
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
        let digest = Digest::from([7u8; 32]);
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

        let other = Digest::from([8u8; 32]);
        assert!(try_load_ticks(&other).is_none(), "one digest, one entry");
    }

    #[test]
    fn a_series_round_trips_through_a_scratch_store() {
        let dir = std::env::temp_dir().join(format!("tickdata-cache-test-{}", std::process::id()));
        let store = Store::at(&dir).unwrap();
        let digest = source_digest("demo", &source("demo", &[])).expect("a digest");
        let timeframe = Timeframe::Minutes(1);
        let path = series_path(&store, &digest, timeframe).expect("a duration");
        let ticks = [crate::Tick::new(
            crate::Symbol::new("TEST").expect("a valid symbol"),
            crate::Timestamp::from_second(0).unwrap(),
            crate::Price::from_f64(100.0).expect("a finite price"),
        )];
        let bars = crate::bar::aggregate_slice(&ticks, timeframe).unwrap();
        let blob = bar_archive::encode(&bars, timeframe, 0).expect("cacheable bars");
        store.write(&path, &blob[..]).unwrap();

        let mapping = store.map(&path).unwrap().expect("the written mapping");
        assert_eq!(
            bar_archive::decode(mapping.as_slice(), timeframe),
            Some((bars, 0))
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Eight threads read one file set at once, all inside a two-thread pool.
    /// The digest memo's lock must not be held across the hash: a worker parked
    /// on it leaves the hash with no thread to run on, and this test stops
    /// answering.
    #[test]
    fn concurrent_digests_agree() {
        let dir =
            std::env::temp_dir().join(format!("tickdata-cache-threads-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a creatable scratch directory");
        let file = dir.join("a.csv");
        std::fs::write(&file, "price\n100\n").expect("a written file");
        let cache = Arc::new(FileDigestCache::new(dir.join("digests")));
        let pool = Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(2)
                .build()
                .expect("a built pool"),
        );
        let start = Arc::new(std::sync::Barrier::new(8));
        let handles: [_; 8] = std::array::from_fn(|_| {
            let file = file.clone();
            let cache = Arc::clone(&cache);
            let pool = Arc::clone(&pool);
            let start = Arc::clone(&start);
            std::thread::spawn(move || {
                start.wait();
                pool.install(|| cache.digest(&[file]))
            })
        });
        let digests: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().expect("a finished thread"))
            .collect();
        let first = digests[0].as_ref().expect("a digest");
        assert!(
            digests
                .iter()
                .all(|digest| digest.as_ref().ok() == Some(first))
        );
        std::fs::remove_dir_all(&dir).expect("a removable scratch directory");
    }
}
