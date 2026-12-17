//! Build script: resolve the source identity for [`crate::program_id`].

use std::{
    fs,
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

fn main() {
    println!("cargo:rerun-if-env-changed=TICKDATA_GIT_REV");
    // `rerun-if-changed` paths resolve against the package directory; watch the
    // source tree and inputs so every edit moves the source digest.
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=Cargo.toml");
    if let Some(lock) = workspace_lock() {
        let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let relative = lock.strip_prefix(&manifest).unwrap_or(&lock);
        println!("cargo:rerun-if-changed={}", relative.display());
    }

    // `PROFILE` is set for a build script, not for the crate's own compilation.
    let profile = std::env::var("PROFILE").unwrap_or_else(|_| "unknown".to_owned());
    println!("cargo:rustc-env=TICKDATA_PROFILE={profile}");

    if let Some(rev) = std::env::var_os("TICKDATA_GIT_REV")
        && !rev.is_empty()
    {
        println!("cargo:rustc-env=TICKDATA_GIT_REV={}", rev.to_string_lossy());
        return;
    }

    let rev = format!("{}-{}", env!("CARGO_PKG_VERSION"), source_digest());
    println!("cargo:rustc-env=TICKDATA_GIT_REV={rev}");
}

/// SHA-256 over the crate's sources, manifest, build script and workspace
/// lockfile, keyed by relative path so the path does not enter the digest.
fn source_digest() -> String {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    collect_files(&manifest.join("src"), &manifest, &mut files);
    for relative in ["Cargo.toml", "build.rs"] {
        let path = manifest.join(relative);
        if path.is_file() {
            files.push((PathBuf::from(relative), path));
        }
    }
    if let Some(lock) = workspace_lock() {
        files.push((PathBuf::from("Cargo.lock"), lock));
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut hasher = Sha256::new();
    for (relative, path) in files {
        let name = relative.to_string_lossy();
        hasher.update(name.as_bytes());
        hasher.update([0]);
        if let Ok(bytes) = fs::read(path) {
            hasher.update(bytes);
        }
        hasher.update([0]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

fn collect_files(directory: &Path, root: &Path, out: &mut Vec<(PathBuf, PathBuf)>) {
    let Ok(entries) = fs::read_dir(directory) else {
        return;
    };
    let mut entries: Vec<_> = entries.filter_map(Result::ok).collect();
    entries.sort_by_key(std::fs::DirEntry::file_name);
    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, root, out);
        } else if path.is_file() {
            let relative = path.strip_prefix(root).unwrap_or(&path).to_path_buf();
            out.push((relative, path));
        }
    }
}

/// The workspace lockfile, found by walking up from the crate directory.
fn workspace_lock() -> Option<PathBuf> {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest
        .ancestors()
        .map(|directory| directory.join("Cargo.lock"))
        .find(|lock| lock.is_file())
}
