//! The content digest of the files a source reads, and the stamp that makes it
//! cheap.
//!
//! A cache key must change when a file's bytes change, and reading every byte on
//! every lookup would make the cache cost more than the aggregation it saves.  So
//! three tiers, hottest first:
//!
//! 1. **The process memo** — the paths and their stamps, so one process hashes a
//!    file set once, not once per cache call.
//! 2. **The durable stamp store** — one small file under `$XDG_CACHE_HOME/tickdata`
//!    (`TICKDATA_DIGEST_STORE` overrides it), mapping a path list to the digest
//!    it produced and the stamps it produced it under.  This is what keeps a
//!    warm CLI run from rehashing a year of ticks: the files are only `stat`ed.
//! 3. **The full hash pass** — [`fingerprint::content_hash`] over every file,
//!    stored back into both tiers.
//!
//! The stamp is a shortcut to the digest, never a substitute: a stamp mismatch
//! falls through to the full pass.  The only staleness window is a file rewritten
//! without a new mtime and without a size change — the same trade-off make, ninja
//! and git's racy-git handling make.  A file under the Nix store is stamped by its
//! path hash instead, which moves with the content by construction.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    str::FromStr as _,
    sync::{LazyLock, Mutex},
};

use sha2::{Digest as _, Sha256};

use crate::{
    cache::hex_digest,
    fingerprint::{self, Fingerprint},
};

/// Entries the durable store keeps before it drops the oldest.
const MAX_ENTRIES: u64 = 512;

/// The shape of the stored digest and its stamps.
///
/// Bump when [`hash_files`] or [`Fingerprint`] changes shape: a key that does
/// not name this version would answer a new hash pass with an old digest.
const DOMAIN: &str = "tickdata-file-digest v1";

/// One memo entry: the stamps a digest was computed under, and the digest.
type MemoEntry = (Vec<Fingerprint>, [u8; 32]);

/// The process memo: path list to what its files hashed to.
static MEMO: LazyLock<Mutex<HashMap<Vec<PathBuf>, MemoEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The store file, serialized behind one lock so two threads cannot interleave a
/// read and a rewrite.
static STORE: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

/// The content digest of `files`, in the order given.
///
/// `None` when a file cannot be read or stated: the caller must then run without
/// the cache rather than key an entry on a digest it does not have.
#[must_use]
pub fn content_digest(files: &[PathBuf]) -> Option<[u8; 32]> {
    digest_with(files, store_path().as_deref())
}

/// [`content_digest`] against one store file, so a test never writes the user's.
fn digest_with(files: &[PathBuf], store: Option<&Path>) -> Option<[u8; 32]> {
    let key = paths_key(files);
    loop {
        let stamps = fingerprint::of_paths(files);
        if let Some(digest) = memo_get(files, &stamps) {
            return Some(digest);
        }
        // The lock wraps the store file, never the hash: the hash runs on the
        // rayon pool, and a worker that parks on a lock another worker's job
        // needs is the deadlock this crate's aggregation would inherit.  Two
        // threads may hash the same files here; the last one to write keeps the
        // same answer.
        if let Some(digest) = store_get(store, &key, &stamps) {
            memo_put(files, &stamps, digest);
            return Some(digest);
        }
        let digest = hash_files(files)?;
        if fingerprint::of_paths(files) != stamps {
            continue;
        }
        store_put(store, &key, &stamps, digest);
        memo_put(files, &stamps, digest);
        return Some(digest);
    }
}

/// The key a path list is filed under: a hash of the paths themselves.
fn paths_key(files: &[PathBuf]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(DOMAIN.as_bytes());
    for file in files {
        hasher.update(file.as_os_str().as_encoded_bytes());
        hasher.update([0]);
    }
    hex_digest(&hasher.finalize().into())
}

/// The digest of the files' contents, stamped so a later run can skip it.
fn hash_files(files: &[PathBuf]) -> Option<[u8; 32]> {
    use rayon::prelude::*;

    let content_hashes: Vec<[u8; 32]> = files
        .par_iter()
        .map(|file| fingerprint::content_hash(file))
        .collect::<Result<_, _>>()
        .ok()?;
    let mut combiner = Sha256::new();
    for (file, hash) in files.iter().zip(content_hashes) {
        combiner.update(file.as_os_str().as_encoded_bytes());
        combiner.update([0]);
        combiner.update(hash);
    }
    Some(combiner.finalize().into())
}

/// The memoized digest, when the stamps still match.
fn memo_get(files: &[PathBuf], stamps: &[Fingerprint]) -> Option<[u8; 32]> {
    let guard = MEMO.lock().expect("the digest memo is never poisoned");
    let found = guard
        .get(files)
        .and_then(|(known, digest)| (known.as_slice() == stamps).then_some(*digest));
    drop(guard);
    found
}

/// Remember a digest for this process.
fn memo_put(files: &[PathBuf], stamps: &[Fingerprint], digest: [u8; 32]) {
    let mut memo = MEMO.lock().expect("the digest memo is never poisoned");
    memo.insert(files.to_vec(), (stamps.to_vec(), digest));
}

/// One line of the store: the stamps a digest was computed under.
struct Entry {
    counter: u64,
    digest: [u8; 32],
    stamps: Vec<Fingerprint>,
}

/// The store file a digest is looked up in, when there is one.
fn store_path() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("TICKDATA_DIGEST_STORE") {
        return Some(PathBuf::from(path));
    }
    if let Some(dir) = std::env::var_os("XDG_CACHE_HOME") {
        return Some(PathBuf::from(dir).join("tickdata").join("digests"));
    }
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache/tickdata/digests"))
}

/// The stored digest, when one is filed under `key` and its stamps still match.
fn store_get(store: Option<&Path>, key: &str, stamps: &[Fingerprint]) -> Option<[u8; 32]> {
    let guard = STORE
        .lock()
        .expect("the digest store lock is never poisoned");
    let entries = read_store(store?);
    let found = entries
        .entries
        .get(key)
        .filter(|entry| entry.stamps == stamps)
        .map(|entry| entry.digest);
    drop(guard);
    found
}

/// File a digest under `key`, dropping the oldest entry when the store is full.
fn store_put(store: Option<&Path>, key: &str, stamps: &[Fingerprint], digest: [u8; 32]) {
    let Some(store) = store else {
        return;
    };
    let guard = STORE
        .lock()
        .expect("the digest store lock is never poisoned");
    let mut entries = read_store(store);
    let counter = entries.next;
    entries.next = counter.saturating_add(1);
    entries.entries.insert(
        key.to_owned(),
        Entry {
            counter,
            digest,
            stamps: stamps.to_vec(),
        },
    );
    while entries.entries.len() > usize::try_from(MAX_ENTRIES).unwrap_or(usize::MAX) {
        let Some(oldest) = entries
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.counter)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        entries.entries.remove(&oldest);
    }
    write_store(store, &entries);
    drop(guard);
}

/// The store's entries, with the counter the next one gets.
struct Entries {
    entries: HashMap<String, Entry>,
    next: u64,
}

/// Read the store file.
///
/// A missing store is empty.  A line this writer did not produce is dropped
/// rather than failing the whole file: the store is an optimization, and a
/// half-written file costs one full hash.
fn read_store(store: &Path) -> Entries {
    let mut entries = HashMap::new();
    let mut next = 0u64;
    let Ok(text) = std::fs::read_to_string(store) else {
        return Entries { entries, next };
    };
    for line in text.lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        let [key, counter, digest, stamps] = fields.as_slice() else {
            continue;
        };
        let (Ok(counter), Some(digest)) = (counter.parse::<u64>(), unhex32(digest)) else {
            continue;
        };
        let Some(stamps) = stamps
            .split(',')
            .filter(|stamp| !stamp.is_empty())
            .map(Fingerprint::from_str)
            .collect::<Result<Vec<_>, _>>()
            .ok()
        else {
            continue;
        };
        next = next.max(counter.saturating_add(1));
        entries.insert(
            (*key).to_owned(),
            Entry {
                counter,
                digest,
                stamps,
            },
        );
    }
    Entries { entries, next }
}

/// Rewrite the store file whole, atomically, so a reader never sees half of it.
fn write_store(store: &Path, entries: &Entries) {
    use std::fmt::Write as _;

    let mut text = String::new();
    for (key, entry) in &entries.entries {
        let stamps: Vec<String> = entry.stamps.iter().map(ToString::to_string).collect();
        writeln!(
            text,
            "{key}\t{}\t{}\t{}",
            entry.counter,
            hex_digest(&entry.digest),
            stamps.join(",")
        )
        .expect("writing to a String never fails");
    }
    let Some(parent) = store.parent() else {
        return;
    };
    if std::fs::create_dir_all(parent).is_err() {
        return;
    }
    let temporary = store.with_extension("new");
    if std::fs::write(&temporary, text).is_err() {
        return;
    }
    if std::fs::rename(&temporary, store).is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
}

/// The 32 bytes lowercase hex spells.
fn unhex32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (index, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(text.get(index * 2..index * 2 + 2)?, 16).ok()?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use std::{fs::File, io::Write as _};

    use super::*;

    /// A scratch directory that removes itself.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("tickdata-digest-{}-{name}", std::process::id()));
            std::fs::create_dir_all(&path).expect("a creatable scratch directory");
            Self(path)
        }

        fn write(&self, name: &str, text: &str) -> PathBuf {
            let path = self.0.join(name);
            let mut file = File::create(&path).expect("a writable file");
            file.write_all(text.as_bytes()).expect("a written file");
            path
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn the_store_key_names_its_domain() {
        let file = PathBuf::from("/tmp/a.csv");
        let mut hasher = Sha256::new();
        hasher.update(DOMAIN.as_bytes());
        hasher.update(file.as_os_str().as_encoded_bytes());
        hasher.update([0]);
        assert_eq!(
            paths_key(std::slice::from_ref(&file)),
            hex_digest(&hasher.finalize().into())
        );
    }

    #[test]
    fn a_digest_follows_the_bytes() {
        let scratch = Scratch::new("bytes");
        let store = scratch.0.join("digests");
        let file = scratch.write("a.csv", "price\n100\n");
        let first = digest_with(std::slice::from_ref(&file), Some(&store)).expect("a digest");
        assert_eq!(
            digest_with(std::slice::from_ref(&file), Some(&store)),
            Some(first)
        );

        scratch.write("a.csv", "price\n101\n");
        let second = digest_with(&[file], Some(&store)).expect("a digest");
        assert_ne!(first, second);
    }

    #[test]
    fn the_store_answers_the_stamps_it_was_written_under() {
        let scratch = Scratch::new("store");
        let store = scratch.0.join("digests");
        let file = scratch.write("a.csv", "price\n100\n");
        let digest = digest_with(std::slice::from_ref(&file), Some(&store)).expect("a digest");
        let key = paths_key(std::slice::from_ref(&file));
        let stamps = fingerprint::of_paths(&[file]);
        // A fresh process has no memo, so the store file is all it has.
        assert_eq!(store_get(Some(&store), &key, &stamps), Some(digest));
    }

    #[test]
    fn the_memo_answers_within_one_process() {
        let scratch = Scratch::new("memo");
        let store = scratch.0.join("digests");
        let file = scratch.write("a.csv", "price\n100\n");
        let digest = digest_with(std::slice::from_ref(&file), Some(&store)).expect("a digest");
        let stamps = fingerprint::of_paths(std::slice::from_ref(&file));
        assert_eq!(memo_get(std::slice::from_ref(&file), &stamps), Some(digest));
    }

    #[test]
    fn one_changed_stamp_makes_the_store_a_miss() {
        let scratch = Scratch::new("stamp");
        let store = scratch.0.join("digests");
        let file = scratch.write("a.csv", "price\n100\n");
        let digest = digest_with(std::slice::from_ref(&file), Some(&store)).expect("a digest");
        let key = paths_key(std::slice::from_ref(&file));

        let stale = [Fingerprint::Stat {
            mtime_ns: 1,
            size: 1,
        }];
        assert_eq!(store_get(Some(&store), &key, &stale), None);
        let stamps = fingerprint::of_paths(&[file]);
        assert_eq!(store_get(Some(&store), &key, &stamps), Some(digest));
    }

    /// Eight threads read one file set at once, all inside a two-thread pool.
    /// The store lock must not be held across the hash: a worker parked on it
    /// leaves the hash with no thread to run on, and this test stops answering.
    #[test]
    fn concurrent_reads_agree() {
        let scratch = Scratch::new("threads");
        let file = scratch.write("a.csv", "price\n100\n");
        let store = scratch.0.join("digests");
        let pool = std::sync::Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(2)
                .build()
                .expect("a built pool"),
        );
        let digests: Vec<_> = (0..8)
            .map(|_| {
                let file = file.clone();
                let store = store.clone();
                let pool = std::sync::Arc::clone(&pool);
                std::thread::spawn(move || pool.install(|| digest_with(&[file], Some(&store))))
            })
            .map(|handle| handle.join().expect("a finished thread"))
            .collect();
        assert!(digests.iter().all(|digest| *digest == digests[0]));
        assert!(digests[0].is_some());
    }

    #[test]
    fn an_unreadable_file_has_no_digest() {
        let scratch = Scratch::new("missing");
        let store = scratch.0.join("digests");
        assert!(digest_with(&[scratch.0.join("gone.csv")], Some(&store)).is_none());
    }

    #[test]
    fn a_line_this_writer_did_not_produce_is_dropped() {
        let scratch = Scratch::new("garbage");
        let store = scratch.0.join("digests");
        std::fs::write(&store, "not\ta\tline\n\n\t\t\t\n").expect("a written store");
        let entries = read_store(&store);
        assert!(entries.entries.is_empty());
    }
}
