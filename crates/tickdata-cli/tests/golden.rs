//! Golden end-to-end check: the real binary, real files, byte-compared output.
//!
//! Two sources cover both halves of the library. `demo` pins the synthetic feed
//! and the aggregator; `es` reads the committed tick CSV through the file kind,
//! so the parser, the sort, the merge and the bar shape all have to keep
//! producing the bytes the snapshots hold.
//!
//! The snapshots are committed output, not hand-written expectations: when a
//! change is meant to move the output, regenerate them and read the diff, which
//! is the whole point of holding them. See `testdata/README.md`.
//!
//! Ticks are compared as counts and a few fields rather than as a snapshot: two
//! hundred lines of JSON per run would pin the timestamp format twice over for no
//! extra signal.

use std::{fs, path::PathBuf, process::Command};

/// The crate's own `testdata` directory.
fn testdata() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testdata")
}

/// The command under test, with the ambient cache and log filter cleared so the
/// host's environment cannot change the bytes.
fn tickdata(config: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tickdata"));
    command
        .arg("--config")
        .arg(config)
        .env_remove("TICKDATA_DISABLE_CACHE")
        .env_remove("TICKDATA_DIGEST_STORE")
        .env_remove("RUST_LOG");
    command
}

/// A config with the two fixture sources, written into `directory`.
fn config(directory: &std::path::Path) -> PathBuf {
    let ticks = testdata().join("ticks.csv");
    let path = directory.join("config.toml");
    fs::write(
        &path,
        format!(
            r#"
[sources.demo]
kind = "demo"
symbol = "ES"
count = 200
interval_ms = 1000

[sources.es]
kind = "files"
path = "{}"
"#,
            ticks.display()
        ),
    )
    .expect("a written config");
    path
}

/// Run one command and return its stdout, asserting it succeeded.
fn output(config: &std::path::Path, arguments: &[&str]) -> String {
    let result = tickdata(config)
        .args(arguments)
        .output()
        .expect("the binary runs");
    assert!(
        result.status.success(),
        "{arguments:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).expect("utf-8 output")
}

#[test]
fn the_file_kind_renders_the_snapshot() {
    let directory = tempfile::tempdir().expect("a temp dir");
    let config = config(directory.path());
    let rendered = output(
        &config,
        &[
            "bars",
            "--source",
            "es",
            "--timeframe",
            "1m",
            "--format",
            "csv",
        ],
    );
    let golden = fs::read_to_string(testdata().join("golden-es-bars.csv")).expect("a snapshot");
    assert_eq!(
        rendered, golden,
        "regenerate the snapshot if this is intended"
    );
}

#[test]
fn the_demo_source_renders_the_snapshot() {
    let directory = tempfile::tempdir().expect("a temp dir");
    let config = config(directory.path());
    let rendered = output(
        &config,
        &[
            "bars",
            "--source",
            "demo",
            "--timeframe",
            "15m",
            "--format",
            "csv",
        ],
    );
    let golden = fs::read_to_string(testdata().join("golden-demo-bars.csv")).expect("a snapshot");
    assert_eq!(
        rendered, golden,
        "regenerate the snapshot if this is intended"
    );
}

#[test]
fn the_demo_source_renders_its_ticks_as_json() {
    // The tick shape is what every binding mirrors, so its JSON spelling is
    // pinned field by field.
    let directory = tempfile::tempdir().expect("a temp dir");
    let config = config(directory.path());
    let rendered = output(
        &config,
        &["ticks", "--source", "demo", "--limit", "3", "--json"],
    );
    let lines: Vec<&str> = rendered.lines().collect();
    assert_eq!(lines.len(), 3, "stdout: {rendered}");

    let tick: serde_json::Value = serde_json::from_str(lines[0]).expect("a JSON line");
    assert_eq!(tick["source"], "demo");
    assert_eq!(tick["symbol"], "ES");
    assert_eq!(tick["timestamp"], "2024-01-01T00:00:00Z");
    assert_eq!(tick["price"], 100.0);
    assert!(
        tick.get("size").is_none(),
        "a tick carries the instant and the price: {tick}"
    );
    assert!(tick.get("side").is_none(), "a tick names no side: {tick}");

    let second: serde_json::Value = serde_json::from_str(lines[1]).expect("a JSON line");
    assert_eq!(second["timestamp"], "2024-01-01T00:00:01Z");
    assert_eq!(second["price"], 100.25);
}
