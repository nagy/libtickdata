//! One protocol for loading a tick series from the cache, the process memo, or
//! its source.
//!
//! A file source and a streaming source both answer a load the same way: ask
//! the store's tick entry, then the process memo, then let one leader read the
//! series while the other callers yield and recheck.  The loader owns that
//! protocol — the identity key, the leader gate, the store read/write, and the
//! stale-snapshot retry — so the source kinds only supply their read and their
//! freshness check.

use std::{path::PathBuf, sync::Arc};

use common_nix_store::{Digest, Fingerprint};

use crate::{
    cache,
    config::SourceConfig,
    feed,
    session::{self, Series},
    shared_load,
    tick_column::TickColumns,
};

/// The process and store identity of one tick series.
#[derive(Debug)]
pub struct SeriesIdentity {
    /// The memo key: the digest when the caller has one, else the source
    /// definition and expanded file list.
    pub key: Vec<u8>,
    /// The expanded file list, for stamp checks; `None` for a streaming source.
    files: Option<Vec<PathBuf>>,
}

impl SeriesIdentity {
    /// The current file stamps, or none when the source reads no file.
    pub fn stamps(&self) -> Vec<Fingerprint> {
        self.files.as_deref().map_or_else(Vec::new, cache::stamps)
    }

    /// The identity of a file-backed source over an expanded file list.
    pub fn for_file(
        name: &str,
        source: &SourceConfig,
        files: &[PathBuf],
        digest: Option<&Digest>,
    ) -> Self {
        let mut key = Vec::with_capacity(39);
        if let Some(digest) = digest {
            key.extend_from_slice(b"digest\0");
            key.extend_from_slice(digest.as_bytes());
        } else {
            key.extend_from_slice(b"paths\0");
            key.extend_from_slice(cache::source_path_key(name, source, files).as_bytes());
        }
        Self {
            key,
            files: Some(files.to_vec()),
        }
    }

    /// The identity of one source, when its inputs are known.
    pub fn for_source(
        name: &str,
        source: &SourceConfig,
        inputs: Option<&[PathBuf]>,
        digest: Option<&Digest>,
    ) -> Option<Self> {
        if source.kind == feed::KIND {
            return Some(Self::for_file(name, source, inputs?, digest));
        }
        let mut key = Vec::with_capacity(39);
        if let Some(digest) = digest {
            key.extend_from_slice(b"digest\0");
            key.extend_from_slice(digest.as_bytes());
        } else {
            let source_digest = cache::source_digest_with(name, source, None)?;
            key.extend_from_slice(b"source\0");
            key.extend_from_slice(source_digest.as_bytes());
        }
        Some(Self { key, files: None })
    }
}

/// Load one tick series through the store, the process memo, or `read`.
///
/// `is_current` says whether the file stamps still describe the snapshot the
/// caller started from: a file source rechecks its digest or stamps, while a
/// streaming source has no file input and always answers true.  A fresh parse
/// that turns stale before publication retries under the same leader unless
/// the caller has a content digest, in which case the caller's outer loop
/// prepares the new digest and retries; the stale series is never stored.
pub fn load<E>(
    identity: &SeriesIdentity,
    digest: Option<&Digest>,
    write_ticks: bool,
    is_current: impl Fn(&[Fingerprint]) -> bool,
    mut read: impl FnMut() -> Result<(TickColumns, u64), E>,
) -> Result<Arc<Series>, E> {
    let key = &identity.key;
    let gate = gate_key(key);
    loop {
        let stamps = identity.stamps();
        if let Some(mapped) = digest.and_then(cache::try_load_ticks) {
            let series = Arc::new(Series::mapped(mapped));
            if is_current(&stamps) {
                session::put(key.clone(), stamps, Arc::clone(&series));
            }
            return Ok(series);
        }
        if let Some(series) = session::get(key, &stamps) {
            return Ok(session_hit(
                digest,
                write_ticks,
                &is_current,
                &stamps,
                series,
            ));
        }
        let Some(leader) = shared_load::take(gate.clone()) else {
            shared_load::wait_for_leader();
            continue;
        };
        loop {
            let stamps = identity.stamps();
            if let Some(mapped) = digest.and_then(cache::try_load_ticks) {
                let series = Arc::new(Series::mapped(mapped));
                if is_current(&stamps) {
                    session::put(key.clone(), stamps, Arc::clone(&series));
                }
                drop(leader);
                return Ok(series);
            }
            if let Some(series) = session::get(key, &stamps) {
                let series = session_hit(digest, write_ticks, &is_current, &stamps, series);
                drop(leader);
                return Ok(series);
            }
            let (columns, skipped) = read()?;
            let current = is_current(&stamps);
            if !current && digest.is_none() {
                continue;
            }
            let series = if current {
                publish(digest, write_ticks, key, stamps, columns, skipped)
            } else {
                Arc::new(Series::columns(columns, skipped))
            };
            drop(leader);
            return Ok(series);
        }
    }
}

/// Write columns the process memo kept from a cache-off parse into the store,
/// when the caller now has a digest.
fn session_hit(
    digest: Option<&Digest>,
    write_ticks: bool,
    is_current: &impl Fn(&[Fingerprint]) -> bool,
    stamps: &[Fingerprint],
    series: Arc<Series>,
) -> Arc<Series> {
    if write_ticks
        && is_current(stamps)
        && let (Some(digest), Some(columns)) = (digest, series.own_columns())
    {
        cache::store_ticks(digest, columns, series.skipped());
    }
    series
}

/// Publish a fresh parse: write the tick entry when asked, serve from its
/// mapping when it can, and remember the series in the process memo.
fn publish(
    digest: Option<&Digest>,
    write_ticks: bool,
    key: &[u8],
    stamps: Vec<Fingerprint>,
    columns: TickColumns,
    skipped: u64,
) -> Arc<Series> {
    if write_ticks
        && let Some(digest) = digest
        && cache::store_ticks(digest, &columns, skipped)
        && let Some(mapped) = cache::try_load_ticks(digest)
    {
        let series = Arc::new(Series::mapped(mapped));
        session::put(key.to_vec(), stamps, Arc::clone(&series));
        return series;
    }
    let series = Arc::new(Series::columns(columns, skipped));
    session::put(key.to_vec(), stamps, Arc::clone(&series));
    series
}

/// The gate key for one tick-series load, separate from any bar-series gate.
fn gate_key(key: &[u8]) -> Vec<u8> {
    let mut gate = Vec::with_capacity(key.len() + 6);
    gate.extend_from_slice(b"ticks\0");
    gate.extend_from_slice(key);
    gate
}
