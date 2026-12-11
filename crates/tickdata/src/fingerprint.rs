//! A cheap freshness stamp of one input file.
//!
//! The content digest of a tick file set is expensive on purpose: it reads every
//! byte.  A stamp is metadata instead, cheap enough to take on every cache
//! lookup, and two stamps that differ mean the bytes may differ.
//!
//! Two kinds exist, because two kinds of file exist:
//!
//! - [`Fingerprint::Stat`] — an ordinary writable file: (mtime ns, size).  Any
//!   edit through the filesystem bumps the mtime, so the pair is a sound
//!   freshness stamp.  The one blind spot is a writer that rewrites the bytes and
//!   restores the mtime — the same trade-off make, ninja and git's racy-git
//!   handling make.
//! - [`Fingerprint::Store`] — a file under the Nix store (`$NIX_STORE_DIR`, else
//!   `/nix/store`).  Nix stamps store files with `mtime = epoch + 1 s`, so the
//!   mtime half carries no information, and the size alone cannot tell two
//!   revisions apart.  Nix already hashed the content when it named the file, so
//!   the store pathname's 32-character `nix-base32` hash is the stamp.
//!
//! Each kind encodes its own tag, so a file that moves into or out of the store
//! never compares equal to a stamp of the other kind.

use std::{
    fmt::{self, Display},
    path::{Path, PathBuf},
    str::FromStr,
};

use sha2::{Digest as _, Sha256};

/// [`Fingerprint::Stat`]'s tag in the store's text form.
const STAT_TAG: char = 's';

/// [`Fingerprint::Store`]'s tag in the store's text form.
const STORE_TAG: char = 'n';

/// The store directory used when `$NIX_STORE_DIR` is unset.
const DEFAULT_STORE_DIR: &str = "/nix/store";

/// The `nix-base32` alphabet: base32 without `e`, `o`, `u`, and `t`.
const NIX_BASE32: &[u8; 32] = b"0123456789abcdfghijklmnpqrsvwxyz";

/// A cheap freshness stamp of one file: metadata only, never contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Fingerprint {
    /// An ordinary file's (mtime ns, size).
    Stat {
        /// Modification time in nanoseconds since the Unix epoch (0 when the
        /// filesystem reports a time before the epoch).
        mtime_ns: u128,
        /// File size in bytes.
        size: u64,
    },
    /// A Nix store file's (path hash, size).
    Store {
        /// The store pathname's 20-byte path hash.
        path_hash: [u8; 20],
        /// File size in bytes.
        size: u64,
    },
}

impl Fingerprint {
    /// Stamp `path`.
    ///
    /// A file that cannot be stated yields a zeroed stamp of its kind, so a stamp
    /// tracks creation and deletion instead of failing a whole digest over a file
    /// that may legitimately appear later — and a file the process cannot read
    /// fails the hash pass on its own, where the error belongs.
    pub fn of(path: &Path) -> Self {
        let path_hash = store_path_hash(path);
        let Ok(meta) = std::fs::metadata(path) else {
            return path_hash.map_or(
                Self::Stat {
                    mtime_ns: 0,
                    size: 0,
                },
                |path_hash| Self::Store { path_hash, size: 0 },
            );
        };
        let size = meta.len();
        if let Some(path_hash) = path_hash {
            return Self::Store { path_hash, size };
        }
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |since| since.as_nanos());
        Self::Stat { mtime_ns, size }
    }
}

impl Display for Fingerprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stat { mtime_ns, size } => write!(formatter, "{STAT_TAG}:{mtime_ns}:{size}"),
            Self::Store { path_hash, size } => {
                write!(formatter, "{STORE_TAG}:{}:{size}", hex(path_hash))
            }
        }
    }
}

impl FromStr for Fingerprint {
    type Err = MalformedFingerprint;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut parts = text.split(':');
        let (tag, first, second) = (parts.next(), parts.next(), parts.next());
        if parts.next().is_some() {
            return Err(MalformedFingerprint(text.to_owned()));
        }
        let (Some(tag), Some(first), Some(second)) = (tag, first, second) else {
            return Err(MalformedFingerprint(text.to_owned()));
        };
        let size = second
            .parse()
            .map_err(|_| MalformedFingerprint(text.to_owned()))?;
        match tag {
            "s" => Ok(Self::Stat {
                mtime_ns: first
                    .parse()
                    .map_err(|_| MalformedFingerprint(text.to_owned()))?,
                size,
            }),
            "n" => Ok(Self::Store {
                path_hash: unhex(first).ok_or_else(|| MalformedFingerprint(text.to_owned()))?,
                size,
            }),
            _ => Err(MalformedFingerprint(text.to_owned())),
        }
    }
}

/// Text that is not a fingerprint.
#[derive(Debug, Clone, PartialEq, Eq, derive_more::Display)]
#[display("not a fingerprint: {_0}")]
pub struct MalformedFingerprint(String);

/// The stamps of every path, in order.
#[must_use]
pub fn of_paths(paths: &[PathBuf]) -> Vec<Fingerprint> {
    paths.iter().map(|path| Fingerprint::of(path)).collect()
}

/// Lowercase hex of a byte slice.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    bytes
        .iter()
        .fold(String::with_capacity(40), |mut out, byte| {
            write!(out, "{byte:02x}").expect("writing to a String never fails");
            out
        })
}

/// The bytes lowercase hex spells, or `None` when it is not hex.
fn unhex(text: &str) -> Option<[u8; 20]> {
    if text.len() != 40 {
        return None;
    }
    let mut out = [0u8; 20];
    for (index, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(text.get(index * 2..index * 2 + 2)?, 16).ok()?;
    }
    Some(out)
}

/// The Nix store path hash of `path`, or `None` when `path` does not name an
/// entry directly inside a store directory.
#[must_use]
pub fn store_path_hash(path: &Path) -> Option<[u8; 20]> {
    if path.parent()? != store_dir().as_path() {
        return None;
    }
    let name = path.file_name()?.to_str()?;
    let (hash, rest) = name.split_at_checked(32)?;
    if !rest.starts_with('-') || rest.len() == 1 {
        return None;
    }
    nix_base32_decode(hash)
}

/// The store directory: `$NIX_STORE_DIR` when set and non-empty, else
/// `/nix/store`.
#[must_use]
pub fn store_dir() -> PathBuf {
    match std::env::var_os("NIX_STORE_DIR") {
        Some(dir) if !dir.is_empty() => PathBuf::from(dir),
        _ => PathBuf::from(DEFAULT_STORE_DIR),
    }
}

/// Decode a 32-character `nix-base32` hash into its 20 bytes.
///
/// The encoding is little-endian in 5-bit groups: the character at position `i`
/// (from the left) sits at bit offset `5 × (31 - i)`, so the leftmost character
/// holds the low five bits of byte 0.
#[must_use]
pub fn nix_base32_decode(text: &str) -> Option<[u8; 20]> {
    if text.len() != 32 {
        return None;
    }
    let mut out = [0u8; 20];
    for (position, byte) in text.bytes().enumerate() {
        let value = NIX_BASE32.iter().position(|alpha| *alpha == byte)?;
        let bits = (31 - position) * 5;
        let index = bits / 8;
        let shift = bits % 8;
        out[index] |= u8::try_from((value << shift) & 0xff).ok()?;
        if shift > 3 {
            out[index + 1] |= u8::try_from((value >> (8 - shift)) & 0xff).ok()?;
        }
    }
    Some(out)
}

/// The digest of a file's contents, streamed so a large file is not held in
/// memory.
///
/// # Errors
///
/// Returns the I/O failure when the file cannot be read.
pub fn content_hash(path: &Path) -> std::io::Result<[u8; 32]> {
    use std::io::Read as _;

    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(buffer.get(..read).unwrap_or_default());
    }
    Ok(hasher.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stamp_round_trips_through_its_text_form() {
        let stat = Fingerprint::Stat {
            mtime_ns: 1_700_000_000_123_456_789,
            size: 42,
        };
        assert_eq!(Fingerprint::from_str(&stat.to_string()), Ok(stat));

        let store = Fingerprint::Store {
            path_hash: [7; 20],
            size: 9,
        };
        assert_eq!(Fingerprint::from_str(&store.to_string()), Ok(store));
        assert!(Fingerprint::from_str("x:1:2").is_err());
        assert!(Fingerprint::from_str("s:1").is_err());
    }

    #[test]
    fn nix_base32_pins_a_real_store_hash() {
        assert_eq!(
            nix_base32_decode("ddqhyjfds78z7ppsbbripigs0r2d7q0d"),
            Some(*b"\x0d\xe0\xd3\x44\x06\xfa\xc5\x1b\xf3\x5a\xfa\xde\xf3\xd1\xd1\xcd\x49\x0f\x71\x6b")
        );
        assert!(nix_base32_decode("ddqhyjfds78z7ppsbbripigs0r2d7q0").is_none());
        assert!(nix_base32_decode("edqhyjfds78z7ppsbbripigs0r2d7q0d").is_none());
    }

    #[test]
    fn a_store_path_names_its_hash_only_inside_a_store() {
        let name = "ddqhyjfds78z7ppsbbripigs0r2d7q0d-a.csv";
        assert!(store_path_hash(&store_dir().join(name)).is_some());
        assert!(store_path_hash(Path::new("/tmp").join(name).as_path()).is_none());
        assert!(store_path_hash(&store_dir().join("short-a.csv")).is_none());
    }

    #[test]
    fn a_missing_file_stamps_as_absent() {
        let path = std::env::temp_dir().join("tickdata-fingerprint-absent");
        let stamp = Fingerprint::of(&path);
        assert_eq!(
            stamp,
            Fingerprint::Stat {
                mtime_ns: 0,
                size: 0
            }
        );
    }
}
