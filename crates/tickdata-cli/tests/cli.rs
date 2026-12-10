//! End-to-end checks of the `tickdata` binary.

use std::{fs, process::Command};

#[test]
fn ticks_prints_one_json_object_per_tick() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        r#"
[sources.demo]
kind = "demo"
symbol = "CLI"
count = 3
"#,
    )
    .expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args([
            "--config",
            config.to_str().expect("utf-8 path"),
            "ticks",
            "--limit",
            "2",
        ])
        .output()
        .expect("run tickdata");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf-8 output");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 2, "stdout: {stdout}");

    let tick: serde_json::Value = serde_json::from_str(lines[0]).expect("json line");
    assert_eq!(tick["source"], "demo");
    assert_eq!(tick["symbol"], "CLI");
    assert!(tick["price"].is_number());
    assert!(tick["timestamp"].is_string());
}

#[test]
fn sources_lists_the_configured_name() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(&config, "[sources.demo]\nkind = \"demo\"\n").expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args(["--config", config.to_str().expect("utf-8 path"), "sources"])
        .output()
        .expect("run tickdata");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "demo\tdemo");
}

#[test]
fn a_missing_explicit_config_fails() {
    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args(["--config", "/nonexistent/tickdata.toml", "sources"])
        .output()
        .expect("run tickdata");

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("cannot read config file"));
}

#[cfg(target_os = "linux")]
#[test]
fn a_failed_stdout_write_is_reported() {
    use std::process::Stdio;

    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(&config, "[sources.demo]\nkind = \"demo\"\ncount = 1\n").expect("write config");
    let dev_full = fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .expect("/dev/full");

    let status = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args(["--config", config.to_str().expect("utf-8 path"), "ticks"])
        .stdout(Stdio::from(dev_full))
        .status()
        .expect("run tickdata");

    assert!(!status.success(), "a lost write must not exit successfully");
}

#[test]
fn sources_json_includes_the_kind() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(&config, "[sources.demo]\nkind = \"demo\"\n").expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args([
            "--config",
            config.to_str().expect("utf-8 path"),
            "sources",
            "--json",
        ])
        .output()
        .expect("run tickdata");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let sources: serde_json::Value = serde_json::from_slice(&output.stdout).expect("json array");
    assert_eq!(sources[0]["name"], "demo");
    assert_eq!(sources[0]["kind"], "demo");
}

#[test]
fn config_reports_the_default_source() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        "[sources.demo]\nkind = \"demo\"\n[sources.other]\nkind = \"demo\"\n",
    )
    .expect("write config");

    let run = |json: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickdata"));
        command
            .args(["--config", config.to_str().expect("utf-8 path"), "config"])
            .env("TICKDATA_DEFAULT_SOURCE", "other");
        if json {
            command.arg("--json");
        }
        command.output().expect("run tickdata")
    };

    let rendered = run(false);
    assert!(
        rendered.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&rendered.stderr)
    );
    let stdout = String::from_utf8(rendered.stdout).expect("utf-8 output");
    assert!(
        stdout.starts_with("# default_source = \"other\""),
        "stdout: {stdout}"
    );

    let effective = run(true);
    assert!(
        effective.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&effective.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&effective.stdout).expect("json");
    assert_eq!(value["default_source"], "other");
}

#[test]
fn table_has_a_header_and_one_row_per_tick() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        "[sources.demo]\nkind = \"demo\"\ncount = 1\nsymbol = \"T\"\n",
    )
    .expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args([
            "--config",
            config.to_str().expect("utf-8 path"),
            "ticks",
            "--format",
            "table",
        ])
        .output()
        .expect("run tickdata");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf-8 output");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 2, "stdout: {stdout}");
    assert!(lines[0].starts_with("SOURCE\tSYMBOL\tTIMESTAMP"));
    assert!(lines[1].starts_with("demo\tT\t"));
}
