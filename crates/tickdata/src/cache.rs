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
//! is a SHA-256 over the source's name, kind and option table, so any edit to a
//! source definition names a different entry and the old one stops being read.
//!
//! ## Misses and failures
//!
//! A read that fails is a miss, never an error: the caller aggregates and writes
//! the result on the way past.  A write the store refuses is reported once,
//! because the usual cause is a configuration mistake (the client is not in
//! `trusted-users`), not a transient failure.

use std::sync::Once;

use fin_primitives::ohlcv::{OhlcvBar, Timeframe};
use sha2::{Digest, Sha256};
use tracing::{error, warn};

use crate::{
    bar::timeframe_label, bar_archive, config::SourceConfig, program_id::program_id, store::Store,
};

/// The cache domain discriminator for bar-series keys.
const DOMAIN: &str = "ohlcv";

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

/// The content digest of one source definition.
///
/// Name, kind and options are hashed with separators so two definitions cannot
/// hash alike by concatenation (`["ab","c"]` and `["a","bc"]`).  The option table
/// is ordered, so the digest does not depend on how the file was written.
#[must_use]
pub fn source_digest(name: &str, config: &SourceConfig) -> [u8; 32] {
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
    hasher.finalize().into()
}

/// The cache key of one series.
fn key(digest: &[u8; 32], timeframe: Timeframe) -> Option<String> {
    let nanos = timeframe.to_nanos().ok()?;
    let mut hasher = Sha256::new();
    hasher.update(program_id().as_bytes());
    hasher.update(DOMAIN.as_bytes());
    hasher.update(digest);
    hasher.update(nanos.to_le_bytes());
    Some(hex_digest(&hasher.finalize().into()))
}

/// The store name of a bar series: readable in `ls /nix/store`, and hashed into
/// the path so two entries with one key and different names never collide.
fn series_name(timeframe: Timeframe) -> String {
    format!("tickdata-ohlcv-{}", timeframe_label(timeframe))
}

/// Load cached bars for `digest` at `timeframe`, if an entry exists.
///
/// Returns `None` on any cache miss, including no store, an entry that fails to
/// validate, or one whose columns disagree.
pub fn try_load(digest: &[u8; 32], timeframe: Timeframe) -> Option<Vec<OhlcvBar>> {
    let store = cache_store()?;
    let path = store.path(&key(digest, timeframe)?, &series_name(timeframe));
    let blob = Store::map(&path)?;
    if let Some(bars) = bar_archive::decode(&blob) {
        return Some(bars);
    }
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
    let path = store.path(&key(digest, timeframe)?, &series_name(timeframe));
    let blob = Store::map(&path)?;
    bar_archive::extent(&blob)
}

/// Store `bars` in the cache for `digest` at `timeframe`.
///
/// Best-effort: a write the store refuses is reported once and then dropped.  A
/// cache entry is an optimization, so a stopped daemon or a keyed-out client must
/// not fail a command that already has its answer.  An empty series, or one
/// whose decimal mantissa does not fit a column entry, is not cached at all.
pub fn store_cached(digest: &[u8; 32], timeframe: Timeframe, bars: &[OhlcvBar]) {
    if bars.is_empty() {
        return;
    }
    let Some(store) = cache_store() else {
        return;
    };
    let Some(key) = key(digest, timeframe) else {
        return;
    };
    let Some(bytes) = bar_archive::encode(bars) else {
        return; // a mantissa wider than the column entry: not representable
    };
    if let Err(error) = store.write(&store.path(&key, &series_name(timeframe)), &bytes) {
        warn_once(&error);
    }
}

/// Report the first cache-write failure of the process.
///
/// Repeating it per entry would bury whatever the command was actually doing, and
/// the usual cause — a client missing from `trusted-users` — is one fix.
fn warn_once(error: &crate::store::StoreError) {
    static WARNED: Once = Once::new();
    WARNED.call_once(|| {
        error!(
            "cannot write the bar cache: {error}\nhint: set TICKDATA_DISABLE_CACHE=1 to run \
             without the cache"
        );
    });
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn a_key_names_the_timeframe_and_the_digest() {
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
        assert_eq!(key(&digest, Timeframe::Seconds(0)), None);
    }

    #[test]
    fn a_series_name_is_readable() {
        assert_eq!(series_name(Timeframe::Minutes(15)), "tickdata-ohlcv-15m");
        assert_eq!(series_name(Timeframe::Weeks(1)), "tickdata-ohlcv-1w");
    }

    /// A round trip through a scratch store, so the test never touches the
    /// machine's own.
    #[test]
    fn a_series_round_trips_through_a_scratch_store() {
        let dir = std::env::temp_dir().join(format!("tickdata-cache-test-{}", std::process::id()));
        let store = Store::at(&dir);
        let digest = source_digest("demo", &source("demo", &[]));
        let timeframe = Timeframe::Minutes(1);
        let path = store.path(&key(&digest, timeframe).unwrap(), &series_name(timeframe));
        let ticks = [crate::Tick::new(
            crate::Symbol::new("TEST"),
            crate::Timestamp::from_second(0).unwrap(),
            crate::Price::new(100.0),
            crate::Size::new(1.0),
        )];
        let bars = crate::bar::aggregate_slice(&ticks, timeframe).unwrap();
        let blob = bar_archive::encode(&bars).expect("cacheable bars");
        store.write(&path, &blob).unwrap();

        assert_eq!(bar_archive::decode(&Store::map(&path).unwrap()), Some(bars));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
