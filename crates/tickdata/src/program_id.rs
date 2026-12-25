//! Build-time program identity.
//!
//! The build bakes the program id into every cache key, so a program change
//! invalidates cached bars. The id carries the source identity (from
//! [`GIT_REV`], resolved by `build.rs`), the build profile, the target
//! architecture, and a manual epoch.

use std::fmt::Write as _;

/// The source identity baked in at build time.
///
/// Set by `build.rs` (the package version and a digest of the library's own
/// sources and lockfile) or overridden via `TICKDATA_GIT_REV`.
pub const GIT_REV: &str = env!("TICKDATA_GIT_REV");

/// Manual cache epoch.
///
/// Bump to invalidate every cached bar series without a new commit.
/// Epoch 5: the bar archive moved its symbol and scales to the archive root and
/// dropped the derived `ts_close` column.
/// Epoch 4: cache storage moved to `common-nix-store`; the key framing and the
/// file-digest stamps changed, so old entries cannot be read.
/// Epoch 3: a tick carries no size, so a bar's volume is zero, and a tick
/// series has an entry of its own.
/// Epoch 2: the archive carries the source's skipped-row count.
/// Epoch 1: the first bar archive layout.
pub const CACHE_EPOCH: u32 = 5;

/// The identity every cache key starts with.
///
/// Any change to the program source, build configuration, or target changes
/// this string and therefore every derived cache key.
#[must_use]
pub fn program_id() -> String {
    let profile = env!("TICKDATA_PROFILE");
    let mut id = String::with_capacity(GIT_REV.len() + 32);
    write!(
        &mut id,
        "{GIT_REV}|{profile}|{}|{CACHE_EPOCH}",
        std::env::consts::ARCH
    )
    .expect("writing to a String never fails");
    id
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_id_names_the_revision_and_the_epoch() {
        let id = super::program_id();
        assert!(id.starts_with(super::GIT_REV), "{id}");
        assert!(id.ends_with(&format!("|{}", super::CACHE_EPOCH)), "{id}");
    }
}
