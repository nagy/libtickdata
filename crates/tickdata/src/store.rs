//! The Nix store as the cache's address space.
//!
//! A cache entry is a store path the cache *names itself*: the key's hex digest
//! is the inner digest of an input-addressed store path, so a reader derives the
//! path and asks the file system whether it exists.  No index, no enumeration,
//! no ref bookkeeping.
//!
//! Three properties come with the store:
//!
//! - **A path appears whole.**  The daemon restores the NAR, checks its hash and
//!   size, and registers the path only at the end, so "the file exists" means
//!   "the entry is complete" — there is no commit point to design.
//! - **A path never changes.**  A reader may map it and keep the mapping;
//!   nothing rewrites the bytes under it, and a collector that unlinks it leaves
//!   the open mapping valid.
//! - **Nothing here prunes.**  Entries are unrooted, so the user's own
//!   `nix store gc` reclaims them.
//!
//! Reading needs no daemon: [`Store::read`] and [`Store::map`] are plain file
//! system calls.  Writing does, because an input-addressed path is not something
//! a client can hand the store by copying a file into it — see [`Store::write`].
//!
//! Unix only: an entry is published with `rename` and permission bits, and the
//! daemon is reached over a Unix socket.
//!
//! `NIX_STORE_DIR` selects the store directory, for tests and for stores mounted
//! elsewhere.  The daemon must agree with it: the socket lives under
//! `NIX_STATE_DIR` and the daemon is what ultimately decides where a path goes.

use std::{
    fs::File,
    path::{Path, PathBuf},
};

use memmap2::Mmap;
use sha2::{Digest, Sha256};

mod daemon;

/// The store directory used when `NIX_STORE_DIR` is unset.
const DEFAULT_STORE_DIR: &str = "/nix/store";

/// The store-path kind every cache entry is addressed under.
///
/// Nix hashes `<kind>:sha256:<inner>:<store dir>:<name>` into the path.  A
/// derivation's output uses `output:<id>`, and this cache uses the same form for
/// its own artifacts: nothing recomputes or verifies an input-addressed path, so
/// the kind is a label rather than a contract.
const KIND: &str = "output:out";

/// Longest name Nix accepts in a store path.
const MAX_NAME_LEN: usize = 211;

/// The `nix-base32` alphabet: base32 without `e`, `o`, `u` and `t`.
const NIX_BASE32: &[u8; 32] = b"0123456789abcdfghijklmnpqrsvwxyz";

/// Directory of the local store, honouring `$NIX_STORE_DIR`.
#[must_use]
pub fn store_dir() -> PathBuf {
    std::env::var_os("NIX_STORE_DIR")
        .map_or_else(|| PathBuf::from(DEFAULT_STORE_DIR), PathBuf::from)
}

/// How a [`Store`] puts bytes into the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteMode {
    /// Through the Nix daemon, the only way to register a path we named.
    Daemon,
    /// Straight to the file.  Tests only: a real store must be written through
    /// the daemon, or the collectors do not know the path is there.
    Direct,
}

/// The cache's view of a store: the directory paths are resolved in, plus how a
/// write reaches it.
#[derive(Debug, Clone)]
pub struct Store {
    /// The store directory paths are built under.
    root: PathBuf,
    /// How [`Self::write`] reaches the store.
    mode: WriteMode,
}

impl Store {
    /// The local store, or `None` when the cache is off or Nix is not installed.
    ///
    /// Reads answer a miss without a store; a write that finds the directory
    /// gone reports the error, so a missing store never becomes a silent no-op.
    #[must_use]
    pub(crate) fn nix() -> Option<Self> {
        if !crate::cache::cache_enabled() {
            return None;
        }
        // A unit test never touches the machine's store: its entries are
        // content-addressed and would outlive the run, and the suite is not a
        // user.  The scratch store is per process, so tests share what they
        // write in one run and nothing else.
        if cfg!(test) && std::env::var_os("NIX_STORE_DIR").is_none() {
            let root =
                std::env::temp_dir().join(format!("tickdata-test-store-{}", std::process::id()));
            std::fs::create_dir_all(&root).ok()?;
            return Some(Self {
                root,
                mode: WriteMode::Direct,
            });
        }
        let root = store_dir();
        // The daemon is authoritative for the store it serves, and a relocated
        // store is by definition one it does not serve: a scratch store in a
        // test, or a store mounted somewhere the daemon does not know.  Those
        // are written directly, and the first write creates the directory.
        if root == Path::new(DEFAULT_STORE_DIR) {
            return root.is_dir().then_some(Self {
                root,
                mode: WriteMode::Daemon,
            });
        }
        std::fs::create_dir_all(&root).ok()?;
        Some(Self {
            root,
            mode: WriteMode::Direct,
        })
    }

    /// A store rooted at `root`, writing straight to the file system.
    ///
    /// For tests and for a store on a scratch directory: no daemon is consulted,
    /// so no collector knows these paths.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn at(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            mode: WriteMode::Direct,
        }
    }

    /// The store path for `key` and `name`.
    ///
    /// `key` is a lower-case hex SHA-256 digest — the same digest the cache keys
    /// everything by — and is used verbatim as the input-addressed path's inner
    /// digest.  `name` is human-facing only: it must survive [`sanitize_name`],
    /// and it is hashed into the path, so two entries with one key and different
    /// names never collide.
    #[must_use]
    pub(crate) fn path(&self, key: &str, name: &str) -> PathBuf {
        debug_assert!(
            key.len() == 64
                && key
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "a cache key is a lower-case hex sha256 digest"
        );
        make_store_path(&self.root, KIND, key, name)
    }

    /// A cache entry mapped read-only, or `None` when it is absent, unreadable,
    /// or empty.
    ///
    /// The mapping borrows nothing from this handle and stays valid if the path
    /// is unlinked afterwards: a store path is never rewritten, and a collector
    /// that removes one only drops a directory entry.
    #[must_use]
    #[allow(
        unsafe_code,
        reason = "mapping a file read-only is the one unsafe call in the crate; the store never \
                  rewrites a path, so the mapping cannot be invalidated"
    )]
    pub(crate) fn map(path: &Path) -> Option<Mmap> {
        let file = File::open(path).ok()?;
        // An empty file cannot be mapped, and would not be a cache entry.
        if file.metadata().ok()?.len() == 0 {
            return None;
        }
        // SAFETY: the mapping is read-only, and a store path is immutable for as
        // long as it exists.
        unsafe { Mmap::map(&file) }.ok()
    }

    /// Remove the entry at `path` after a reader found it unusable.
    ///
    /// A store this process writes directly can repair itself this way: the next
    /// miss writes a fresh entry.  A daemon store owns its paths, so a damaged
    /// entry there stays until `nix store gc` collects it.
    pub(crate) fn discard(&self, path: &Path) {
        if self.mode == WriteMode::Direct {
            let _ = std::fs::remove_file(path);
        }
    }

    /// Put `bytes` at `path` in the store.
    ///
    /// The path must be one this store derived (or will derive) from the entry's
    /// key: it is already an address, and the bytes are what lives there.
    ///
    /// # Errors
    ///
    /// Returns an error when the entry cannot be written.  A path that already
    /// exists is *not* an error: two processes may miss on the same key, and the
    /// second write has nothing to do.
    pub(crate) fn write(&self, path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
        match self.mode {
            WriteMode::Direct => write_atomically(path, bytes),
            WriteMode::Daemon => daemon::add_file(path, bytes),
        }
    }
}

/// A cache entry could not be written.
#[derive(Debug, derive_more::Display, derive_more::Error)]
pub enum StoreError {
    /// The daemon answered the write with an error.
    #[display("the Nix daemon rejected {path}: {message}")]
    Rejected {
        /// Store path the write named.
        path: String,
        /// What the daemon said.
        message: String,
    },

    /// The daemon's socket could not be reached.
    #[display("cannot reach the Nix daemon at {socket}")]
    Connect {
        /// Socket the client tried.
        socket: String,
        /// Underlying I/O failure.
        #[error(source)]
        source: std::io::Error,
    },

    /// The daemon does not speak the protocol this client speaks.
    #[display("the Nix daemon does not speak protocol 1.18")]
    Protocol,

    /// The conversation with the daemon failed part way.
    #[display("talking to the Nix daemon failed")]
    Daemon {
        /// Underlying I/O failure.
        #[error(source)]
        source: std::io::Error,
    },

    /// A direct write failed.
    #[display("cannot write store path {path}")]
    Write {
        /// Path the write named.
        path: String,
        /// Underlying I/O failure.
        #[error(source)]
        source: std::io::Error,
    },
}

/// The store path for one key.
///
/// Mirrors `StoreDirConfig::makeStorePath` from Nix: `<kind>:sha256:<inner>:<store
/// dir>:<name>` is hashed, the digest folded to 160 bits, and the result
/// rendered as Nix32.
#[must_use]
fn make_store_path(root: &Path, kind: &str, inner: &str, name: &str) -> PathBuf {
    let name = sanitize_name(name);
    let fingerprint = format!("{kind}:sha256:{inner}:{}:{name}", root.display());
    let digest = Sha256::digest(fingerprint.as_bytes());
    let compressed = compress(&digest, 20);
    root.join(format!("{}-{name}", nix32(&compressed)))
}

/// Write one entry the way a store does: whole, or not at all.
///
/// A reader here may hold a mapping over an entry, and a plain truncate-and-write
/// would leave it looking at a shorter file — a SIGBUS.  So the bytes land in a
/// sibling and one `rename` publishes them; a reader sees the old entry or the
/// new one.
fn write_atomically(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    use std::os::unix::fs::PermissionsExt as _;

    if path.is_file() {
        return Ok(());
    }
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|source| StoreError::Write {
        path: parent.display().to_string(),
        source,
    })?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("entry");
    let temporary = parent.join(format!(".{name}.tmp-{}", std::process::id()));
    std::fs::write(&temporary, bytes).map_err(|source| StoreError::Write {
        path: temporary.display().to_string(),
        source,
    })?;
    // A store entry is read-only, so a reader cannot confuse a half-written file
    // with a stale one.
    let _ = std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o444));
    std::fs::rename(&temporary, path).map_err(|source| {
        let _ = std::fs::remove_file(&temporary);
        StoreError::Write {
            path: path.display().to_string(),
            source,
        }
    })
}

/// Turn an arbitrary string into a valid store path name.
///
/// Nix accepts only `[0-9A-Za-z+\-_?=.]`, forbids a leading `.`, and caps the
/// name at 211 characters.
#[must_use]
pub fn sanitize_name(raw: &str) -> String {
    let mut name: String = raw
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric()
                || matches!(byte, b'+' | b'-' | b'_' | b'?' | b'=' | b'.')
            {
                char::from(byte)
            } else {
                '-'
            }
        })
        .collect();
    if name.starts_with('.') {
        name.replace_range(..1, "_");
    }
    name.truncate(MAX_NAME_LEN);
    if name.is_empty() {
        name.push('_');
    }
    name
}

/// Encode bytes as Nix32.
///
/// Unlike base16, Nix32 starts at the *last* byte: the first character carries
/// the least significant five bits of the final byte.
#[must_use]
fn nix32(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return String::new();
    }
    let len = (bytes.len() * 8 - 1) / 5 + 1;
    let mut out = String::with_capacity(len);
    for group in (0..len).rev() {
        let bit = group * 5;
        let index = bit / 8;
        let shift = bit % 8;
        let mut value = u16::from(bytes[index]) >> shift;
        if let Some(next) = bytes.get(index + 1) {
            value |= u16::from(*next) << (8 - shift);
        }
        out.push(char::from(NIX_BASE32[usize::from(value & 0x1f)]));
    }
    out
}

/// Fold `bytes` into `size` bytes by XOR, the way Nix truncates a digest to 160
/// bits.
#[must_use]
fn compress(bytes: &[u8], size: usize) -> Vec<u8> {
    if size == 0 {
        return Vec::new();
    }
    let mut folded = vec![0_u8; size];
    for (index, byte) in bytes.iter().enumerate() {
        folded[index % size] ^= byte;
    }
    folded
}

#[cfg(test)]
mod tests {
    use sha2::Digest as _;

    use super::{Store, nix32, sanitize_name};

    /// Decode a lower-case hex string; test-only convenience.
    fn from_hex(text: &str) -> Vec<u8> {
        let (pairs, remainder) = text.as_bytes().as_chunks::<2>();
        assert!(remainder.is_empty(), "hex input needs an even digit count");
        pairs
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn nix32_matches_the_nix_rendering() {
        // Contract value: `nix hash convert --hash-algo sha256 --to nix32`
        // applied to the digest of the bytes "hello nix-cache".
        let digest = from_hex("087fddafcd69d616c1b77db62fad75b1100d6d98283716b0605cd02fa786ad68");
        assert_eq!(
            nix32(&digest),
            "0s5dhskjzl2wc2q1cdr8k1nhs45ifnnjzdkxnz0idmk9rnpxszq8"
        );
    }

    #[test]
    fn empty_input_encodes_to_nothing() {
        assert_eq!(nix32(&[]), "");
    }

    #[test]
    fn a_path_matches_nix_for_the_same_fingerprint() {
        // Contract value: `nix eval --raw --impure --expr
        // 'builtins.toFile "hello.txt" "hello nix-cache"'` renders this path for
        // the "text" kind over that content, which pins the fingerprint layout,
        // the digest fold and the Nix32 rendering against Nix itself.  The
        // cache's own kind is `output:out`, the one Nix uses for a derivation
        // output; no CLI can produce one, so this test drives the same code
        // through the kind that has a reference value.
        let digest: [u8; 32] = sha2::Sha256::digest(b"hello nix-cache").into();
        let key = crate::cache::hex_digest(&digest);
        assert_eq!(
            super::make_store_path(
                std::path::Path::new("/nix/store"),
                "text",
                &key,
                "hello.txt"
            ),
            std::path::Path::new("/nix/store/5c0c1dymms011cdrjimzjc1c2m402pbx-hello.txt")
        );
    }

    #[test]
    fn a_cache_path_is_pinned() {
        // Every entry ever written lands at this path.  Nix cannot produce a
        // reference value for an input-addressed path, so what this pins is the
        // cache's own address: if it moves, every warm source silently
        // re-aggregates and hands its old entries to the collector.
        let store = Store::at("/nix/store");
        assert_eq!(
            store.path(&"0".repeat(64), "tickdata-ohlcv-1m"),
            std::path::Path::new("/nix/store/fq4bhhbb33m5zqhcbgarjxfjd9ja251s-tickdata-ohlcv-1m")
        );
    }

    #[test]
    fn invalid_characters_are_replaced() {
        assert_eq!(
            sanitize_name("weird name/with:stuff"),
            "weird-name-with-stuff"
        );
        assert_eq!(sanitize_name(".hidden"), "_hidden");
        assert_eq!(sanitize_name(""), "_");
    }

    #[test]
    fn long_names_are_truncated_to_the_nix_limit() {
        assert_eq!(sanitize_name(&"a".repeat(300)).len(), 211);
    }

    #[test]
    fn a_direct_store_round_trips_an_entry() {
        let dir = std::env::temp_dir().join(format!("tickdata-store-test-{}", std::process::id()));
        let store = Store::at(&dir);
        let key = "0".repeat(64);
        let path = store.path(&key, "tickdata-ohlcv-1m");
        assert!(!path.is_file());
        store.write(&path, b"entry").unwrap();
        assert!(path.is_file());
        assert_eq!(std::fs::read(&path).unwrap(), b"entry");
        assert_eq!(&Store::map(&path).unwrap()[..], b"entry");
        // A second write is what a duplicate miss does, and it must not replace
        // what is there: a path a reader has mapped never changes.
        store.write(&path, b"other").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"entry");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
