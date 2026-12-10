//! Build script: resolve the git revision for [`crate::program_id`].

use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=TICKDATA_GIT_REV");
    // `rerun-if-changed` paths resolve against the package directory, so a bare
    // `.git/HEAD` names a file that never exists and the script would run once
    // and keep its first answer across every later commit.  The whole source
    // tree is watched as well, so an uncommitted edit moves the dirty marker.
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=build.rs");
    if let Some(directory) = git_dir() {
        println!("cargo:rerun-if-changed={}/HEAD", directory.display());
        println!("cargo:rerun-if-changed={}/refs/heads", directory.display());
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

    let rev = git_rev().unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string());
    println!("cargo:rustc-env=TICKDATA_GIT_REV={rev}");
}

/// The absolute git directory, when the source sits in a work tree.
fn git_dir() -> Option<std::path::PathBuf> {
    let output = Command::new("git")
        .args(["rev-parse", "--absolute-git-dir"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let path = String::from_utf8(output.stdout).ok()?;
    let path = path.trim();
    (!path.is_empty()).then(|| std::path::PathBuf::from(path))
}

/// The short HEAD revision plus a `+dirty` marker for uncommitted changes.
fn git_rev() -> Option<String> {
    let short = String::from_utf8(
        Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .ok()?
            .stdout,
    )
    .ok()?;
    let short = short.trim().to_string();
    if short.is_empty() {
        return None;
    }
    let dirty = Command::new("git")
        .args(["status", "--porcelain"])
        .output()
        .is_ok_and(|o| !o.stdout.is_empty());
    Some(if dirty {
        format!("{short}+dirty")
    } else {
        short
    })
}
