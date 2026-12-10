//! The write half of the cache: hand one entry to the Nix daemon.
//!
//! A cache entry is an *input-addressed* store path — its name is the cache's
//! key, not a hash of its contents — and no CLI command can create one:
//! `nix store add` and `nix-store --import` can only compute content addresses,
//! and neither takes a path the caller names.  The daemon's worker protocol is
//! the only interface that takes a path and its contents separately, so this
//! module speaks that protocol and nothing else.
//!
//! Exactly one operation is implemented: `AddToStoreNar`.  A hit reads the store
//! file directly (see [`Store::read`](super::Store::read)), so a reader never
//! opens a socket, and this client runs once per aggregation.
//!
//! The protocol is pinned at minor 18.  At that version the NAR travels over the
//! socket unframed, the stderr channel carries nothing but log lines and errors,
//! and `ultimate`, signatures and the content address are already part of the
//! request.  Later versions add a framed data tunnel and activity messages —
//! machinery for multiplexing a NAR through one channel, which a single unframed
//! write does not need.
//!
//! The NAR is streamed, not built: an entry is tens of megabytes, and the
//! archive's bytes are already a contiguous buffer the socket can take as they
//! are.

use std::{
    io::{self, Read as _, Write},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use sha2::{Digest, Sha256};
use tracing::debug;

use super::StoreError;
use crate::cache;

/// First magic number of the handshake, sent by the client.
const WORKER_MAGIC_1: u64 = 0x6e69_7863;
/// Second magic number of the handshake, answered by the daemon.
const WORKER_MAGIC_2: u64 = 0x6478_696f;
/// Minor version of the worker protocol this client speaks.
const PROTOCOL_MINOR: u64 = 18;
/// Wire form of a protocol version: `(major << 8) | minor`.
const PROTOCOL_WIRE: u64 = (1 << 8) | PROTOCOL_MINOR;
/// `WorkerProto::Op::AddToStoreNar`.
const OP_ADD_TO_STORE_NAR: u64 = 39;
/// A plain log line from the daemon.
const STDERR_NEXT: u64 = 0x6f6c_6d67;
/// End of a successful request.
const STDERR_LAST: u64 = 0x616c_7473;
/// Structured failure; at protocol 1.18 the payload is a message and a status.
const STDERR_ERROR: u64 = 0x6378_7470;
/// State directory Nix uses when `NIX_STATE_DIR` is unset.
const DEFAULT_STATE_DIR: &str = "/nix/var/nix";
/// Upper bound for one string field, so a broken peer cannot make us allocate
/// wildly.
const MAX_FIELD_LEN: u64 = 64 * 1024 * 1024;
/// Give up rather than block a caller forever on a wedged daemon.
const IO_TIMEOUT: Duration = Duration::from_secs(120);

/// Add `contents` as one regular file at `store_path` in the store the daemon
/// serves.
///
/// The path is already the address the cache derived for this entry; the daemon
/// checks that it is a syntactically valid store path, restores the NAR and
/// compares the hash and size we announce, then registers it.  An
/// input-addressed path carries no content hash, so that NAR check is the only
/// content check the store performs.
///
/// A path that already exists is not an error: two processes may miss on the
/// same key, and the second write has nothing to do.
pub(super) fn add_file(store_path: &Path, contents: &[u8]) -> Result<(), StoreError> {
    if store_path.is_file() {
        return Ok(());
    }
    let path = store_path.to_str().ok_or_else(|| StoreError::Rejected {
        path: store_path.display().to_string(),
        message: "the store path is not UTF-8".to_owned(),
    })?;
    let archive = Archive::of(contents);

    let mut stream = connect()?;
    let mut request = Vec::with_capacity(path.len() + 192);
    archive.write_request(&mut request, path, registration_time());
    stream
        .write_all(&request)
        .map_err(|source| StoreError::Daemon { source })?;
    stream
        .flush()
        .map_err(|source| StoreError::Daemon { source })?;
    match finish(&mut stream) {
        // A concurrent writer may have registered the very path we asked for,
        // which is success for us either way.
        Err(Failure::Rejected { .. }) if store_path.is_file() => Ok(()),
        Err(Failure::Rejected { message }) => Err(StoreError::Rejected {
            path: path.to_owned(),
            message,
        }),
        Err(other) => Err(other.into_error()),
        Ok(()) => Ok(()),
    }
}

/// A NAR holding one non-executable regular file, as the three pieces the socket
/// sends: the header strings, the payload, and the closing strings.
///
/// Every field is a length-prefixed string padded with zeroes to a multiple of
/// eight bytes, so the archive is a fixed header around the contents and the
/// whole thing can be hashed without building it.
struct Archive<'a> {
    /// Everything before the contents.
    head: Vec<u8>,
    /// The file's bytes, sent as they are.
    contents: &'a [u8],
    /// Everything after the contents.
    tail: Vec<u8>,
}

impl<'a> Archive<'a> {
    /// The archive of one file.
    fn of(contents: &'a [u8]) -> Self {
        let mut head = Vec::with_capacity(96);
        for field in [
            b"nix-archive-1".as_slice(),
            b"(",
            b"type",
            b"regular",
            b"contents",
        ] {
            push_string(&mut head, field);
        }
        // The contents are a length-prefixed string too; only the prefix goes in
        // the head, so the bytes themselves are never copied.
        push_u64(&mut head, contents.len() as u64);
        let mut tail = Vec::with_capacity(24);
        tail.extend(std::iter::repeat_n(0_u8, padding(contents.len())));
        push_string(&mut tail, b")");
        Self {
            head,
            contents,
            tail,
        }
    }

    /// The archive's length in bytes, padding included.
    const fn len(&self) -> u64 {
        (self.head.len() + self.contents.len() + self.tail.len()) as u64
    }

    /// The SHA-256 of the whole archive, as the request announces it.
    fn hash(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(&self.head);
        hasher.update(self.contents);
        hasher.update(&self.tail);
        cache::hex_digest(&hasher.finalize().into())
    }

    /// Append the `AddToStoreNar` request — its fields, then the archive — to
    /// `out`.
    fn write_request(&self, out: &mut Vec<u8>, path: &str, registered: u64) {
        let hash = self.hash();
        push_u64(out, OP_ADD_TO_STORE_NAR);
        push_string(out, path.as_bytes());
        // No deriver: the entry is not the output of a derivation.
        push_string(out, b"");
        push_string(out, hash.as_bytes());
        // No references: an entry holds plain data, never store paths.
        push_u64(out, 0);
        push_u64(out, registered);
        push_u64(out, self.len());
        // Not ultimate: the collector may drop the entry.
        push_u64(out, 0);
        // No signatures: a trusted client may skip the signature check.
        push_u64(out, 0);
        // No content address: the path is input-addressed.
        push_string(out, b"");
        // No repair: repairing is for a path that exists and is wrong.
        push_u64(out, 0);
        // `dontCheckSigs`.  An untrusted client has the daemon clear this flag
        // and then fail the add, which `add_file` reports.
        push_u64(out, 1);
        out.extend_from_slice(&self.head);
        out.extend_from_slice(self.contents);
        out.extend_from_slice(&self.tail);
    }
}

/// Why a write did not happen.
enum Failure {
    /// The connection or a message exchange failed.
    Io(io::Error),
    /// The daemon does not speak protocol 1.18.
    Protocol,
    /// The daemon answered the request with an error.
    Rejected { message: String },
}

impl Failure {
    /// Turn the failure into a caller-facing error.
    fn into_error(self) -> StoreError {
        match self {
            Self::Io(source) => StoreError::Daemon { source },
            Self::Protocol => StoreError::Protocol,
            Self::Rejected { message } => StoreError::Rejected {
                path: "the cache entry".to_owned(),
                message,
            },
        }
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Path of the daemon's socket, honouring `NIX_STATE_DIR`.
fn socket_path() -> PathBuf {
    let state_dir = std::env::var_os("NIX_STATE_DIR")
        .map_or_else(|| PathBuf::from(DEFAULT_STATE_DIR), PathBuf::from);
    state_dir.join("daemon-socket").join("socket")
}

/// Open a connection and complete the handshake.
fn connect() -> Result<UnixStream, StoreError> {
    let socket = socket_path();
    let mut stream = UnixStream::connect(&socket).map_err(|source| StoreError::Connect {
        socket: socket.display().to_string(),
        source,
    })?;
    // A wedged daemon must not hang a command forever.
    stream
        .set_read_timeout(Some(IO_TIMEOUT))
        .map_err(|source| StoreError::Connect {
            socket: socket.display().to_string(),
            source,
        })?;
    stream
        .set_write_timeout(Some(IO_TIMEOUT))
        .map_err(|source| StoreError::Connect {
            socket: socket.display().to_string(),
            source,
        })?;
    handshake(&mut stream).map_err(Failure::into_error)?;
    Ok(stream)
}

/// Negotiate the protocol version, then consume the daemon's opening
/// `STDERR_LAST`.
fn handshake(stream: &mut UnixStream) -> Result<(), Failure> {
    let mut greeting = Vec::with_capacity(40);
    push_u64(&mut greeting, WORKER_MAGIC_1);
    push_u64(&mut greeting, PROTOCOL_WIRE);
    // Two obsolete fields the daemon still reads after the version: CPU affinity
    // (1.14) and reserved space (1.11).
    push_u64(&mut greeting, 0);
    push_u64(&mut greeting, 0);
    stream.write_all(&greeting)?;
    stream.flush()?;

    if read_u64(stream)? != WORKER_MAGIC_2 {
        return Err(Failure::Protocol);
    }
    let version = read_u64(stream)?;
    if version >> 8 != 1 || version & 0xff < PROTOCOL_MINOR {
        return Err(Failure::Protocol);
    }
    // The daemon brackets its request loop with a first `stopWork`, so exactly
    // one `STDERR_LAST` arrives before it reads any request.  Consume it here, or
    // the answer to the request below would be this greeting.
    finish(stream)
}

/// Read the daemon's stderr channel until the request finishes.
fn finish(stream: &mut UnixStream) -> Result<(), Failure> {
    loop {
        match read_u64(stream)? {
            STDERR_NEXT => {
                let line = read_string(stream)?;
                debug!("nix: {}", String::from_utf8_lossy(&line));
            }
            STDERR_LAST => return Ok(()),
            STDERR_ERROR => {
                let message = read_string(stream)?;
                let _status = read_u64(stream)?;
                return Err(Failure::Rejected {
                    message: String::from_utf8_lossy(&message).into_owned(),
                });
            }
            // Activity messages and the data tunnel only appear at protocol 1.20
            // and later, so anything else means the peer ignored the version we
            // negotiated.
            _ => return Err(Failure::Protocol),
        }
    }
}

/// Seconds since the Unix epoch, the registration time the store records.
fn registration_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// Append one protocol integer.
fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

/// The zero bytes that pad `len` to a multiple of eight.
const fn padding(len: usize) -> usize {
    (8 - len % 8) % 8
}

/// Append one length-prefixed string with the protocol's eight-byte padding.
fn push_string(out: &mut Vec<u8>, value: &[u8]) {
    push_u64(out, value.len() as u64);
    out.extend_from_slice(value);
    out.extend(std::iter::repeat_n(0_u8, padding(value.len())));
}

/// Read one protocol integer.
fn read_u64(stream: &mut UnixStream) -> Result<u64, Failure> {
    let mut buffer = [0_u8; 8];
    stream.read_exact(&mut buffer)?;
    Ok(u64::from_le_bytes(buffer))
}

/// Read one length-prefixed string, discarding its padding.
fn read_string(stream: &mut UnixStream) -> Result<Vec<u8>, Failure> {
    let len = read_u64(stream)?;
    if len > MAX_FIELD_LEN {
        return Err(Failure::Protocol);
    }
    let len = usize::try_from(len).map_err(|_| Failure::Protocol)?;
    let mut value = vec![0_u8; len];
    stream.read_exact(&mut value)?;
    let padding = padding(len);
    if padding > 0 {
        let mut discard = [0_u8; 8];
        stream.read_exact(&mut discard[..padding])?;
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use sha2::Digest as _;

    use super::{Archive, OP_ADD_TO_STORE_NAR, add_file, push_string};

    /// Lower-case hex of `bytes`; test-only convenience for contract values.
    fn hex(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        bytes.iter().fold(String::new(), |mut out, byte| {
            write!(out, "{byte:02x}").expect("writing to a String never fails");
            out
        })
    }

    #[test]
    fn the_archive_matches_a_nix_store_dump() {
        // Contract value: `nix-store --dump` of a file containing
        // "hello nix-cache".  The daemon restores this archive and compares its
        // hash and size with what the request announces, so the bytes are part
        // of the wire contract.
        let archive = Archive::of(b"hello nix-cache");
        let mut nar = archive.head.clone();
        nar.extend_from_slice(archive.contents);
        nar.extend_from_slice(&archive.tail);
        assert_eq!(
            hex(&nar),
            concat!(
                "0d000000000000006e69782d617263686976652d310000000100000000000000",
                "2800000000000000040000000000000074797065000000000700000000000000",
                "726567756c6172000800000000000000636f6e74656e74730f00000000000000",
                "68656c6c6f206e69782d63616368650001000000000000002900000000000000",
            )
        );
        assert_eq!(archive.len(), 128);
    }

    #[test]
    fn request_fields_are_in_wire_order() {
        let path = "/nix/store/abc-tickdata-ohlcv-1m";
        let archive = Archive::of(b"nar");
        let mut request = Vec::new();
        archive.write_request(&mut request, path, 7);

        let mut expected = Vec::new();
        expected.extend_from_slice(&OP_ADD_TO_STORE_NAR.to_le_bytes());
        push_string(&mut expected, path.as_bytes());
        // No deriver.
        push_string(&mut expected, b"");
        push_string(&mut expected, archive.hash().as_bytes());
        // References, registration time, NAR size, ultimate, signatures.
        for value in [0, 7, archive.len(), 0, 0] {
            expected.extend_from_slice(&value.to_le_bytes());
        }
        // No content address, no repair, skip the signature check, then the
        // archive itself.
        push_string(&mut expected, b"");
        expected.extend_from_slice(&0_u64.to_le_bytes());
        expected.extend_from_slice(&1_u64.to_le_bytes());
        expected.extend_from_slice(&archive.head);
        expected.extend_from_slice(archive.contents);
        expected.extend_from_slice(&archive.tail);
        assert_eq!(request, expected);
    }

    /// A real round trip, off by default: it writes into the machine's store.
    ///
    /// `Store::nix` hands a unit test a scratch store that writes directly, so a
    /// test that goes through it would never open a socket.  This one builds the
    /// path itself and talks to the daemon, which is the code under test.
    #[test]
    fn a_live_write_registers_the_path() {
        if std::env::var_os("TICKDATA_STORE_LIVE_TEST").is_none() {
            eprintln!("skipping: set TICKDATA_STORE_LIVE_TEST to write through the daemon");
            return;
        }
        let root = std::path::Path::new(super::super::DEFAULT_STORE_DIR);
        if crate::store::store_dir() != root {
            eprintln!(
                "skipping: NIX_STORE_DIR points away from {}",
                root.display()
            );
            return;
        }
        let store = crate::store::Store::at(root);
        let digest: [u8; 32] = sha2::Sha256::digest(std::process::id().to_le_bytes()).into();
        let key = crate::cache::hex_digest(&digest);
        let path = store.path(&key, "tickdata-write-probe");
        add_file(&path, b"tickdata probe").expect("the daemon accepts a trusted write");
        assert!(
            path.is_file(),
            "the entry is readable at {}",
            path.display()
        );
        // A second write of the same path is a no-op, not an error.
        add_file(&path, b"tickdata probe").expect("a duplicate write is fine");
    }
}
