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
            "--json",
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
    assert_eq!(
        lines[0], "SOURCE  SYMBOL  TIMESTAMP             PRICE",
        "stdout: {stdout}"
    );
    assert_eq!(
        lines[1], "demo    T       2024-01-01T00:00:00Z    100",
        "stdout: {stdout}"
    );
}

#[test]
fn ticks_print_csv_when_stdout_is_not_a_terminal() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        "[sources.demo]\nkind = \"demo\"\ncount = 1\nsymbol = \"T\"\n",
    )
    .expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args(["--config", config.to_str().expect("utf-8 path"), "ticks"])
        .output()
        .expect("run tickdata");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "source,symbol,timestamp,price\ndemo,T,2024-01-01T00:00:00Z,100\n"
    );
}

#[test]
fn ticks_render_exact_decimal_prices() {
    let directory = tempfile::tempdir().expect("temp dir");
    let source = directory.path().join("ticks.csv");
    let config = directory.path().join("config.toml");
    fs::write(
        &source,
        "timestamp,price,symbol\n2024-01-01T00:00:00Z,1234567890.123456789,ES\n",
    )
    .expect("write ticks");
    fs::write(
        &config,
        format!(
            "[sources.es]\nkind = \"files\"\npath = \"{}\"\n",
            source.display()
        ),
    )
    .expect("write config");

    let run = |arguments: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_tickdata"))
            .arg("--config")
            .arg(&config)
            .args(arguments)
            .env_clear()
            .output()
            .expect("run tickdata")
    };

    let csv = run(&["ticks", "--source", "es", "--format", "csv"]);
    assert!(
        csv.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&csv.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&csv.stdout),
        "source,symbol,timestamp,price\nes,ES,2024-01-01T00:00:00Z,1234567890.123456789\n"
    );

    let json = run(&["ticks", "--source", "es", "--json"]);
    assert!(
        json.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&json.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&json.stdout),
        "{\"source\":\"es\",\"symbol\":\"ES\",\"timestamp\":\"2024-01-01T00:00:00Z\",\"price\":\
         1234567890.123456789}\n"
    );
}

#[test]
fn json_flag_aliases_format_json() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(&config, "[sources.demo]\nkind = \"demo\"\ncount = 1\n").expect("write config");

    let run = |arguments: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_tickdata"))
            .args(["--config", config.to_str().expect("utf-8 path")])
            .args(arguments)
            .output()
            .expect("run tickdata")
    };
    let alias = run(&["ticks", "--json"]);
    let format = run(&["ticks", "--format", "json"]);
    assert!(alias.status.success());
    assert!(format.status.success());
    assert_eq!(alias.stdout, format.stdout);
}

#[test]
fn completions_emit_a_script_for_tickdata_without_loading_config() {
    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args(["completions", "bash"])
        .env("TICKDATA_CONFIG", "/nonexistent/tickdata.toml")
        .output()
        .expect("run tickdata");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf-8 output");
    assert!(
        stdout.contains("_clap_complete_tickdata"),
        "stdout: {stdout}"
    );
    assert!(
        stdout
            .lines()
            .any(|line| line.contains("tickdata") && line.starts_with("    complete")),
        "stdout: {stdout}"
    );
}

#[test]
fn dynamic_completion_lists_configured_sources_and_timeframes() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        "[sources.demo]\nkind = \"demo\"\n[sources.es]\nkind = \"demo\"\n",
    )
    .expect("write config");

    let source_output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args(["--", "tickdata", "ticks", "--source", ""])
        .env("COMPLETE", "bash")
        .env("_CLAP_COMPLETE_INDEX", "3")
        .env("TICKDATA_CONFIG", &config)
        .output()
        .expect("run tickdata");
    assert!(
        source_output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&source_output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&source_output.stdout).trim(),
        "demo\nes"
    );

    let timeframe_output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .args(["--", "tickdata", "bars", "--timeframe", "M"])
        .env("COMPLETE", "bash")
        .env("_CLAP_COMPLETE_INDEX", "3")
        .output()
        .expect("run tickdata");
    assert!(
        timeframe_output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&timeframe_output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&timeframe_output.stdout).trim(),
        "M15"
    );
}

/// Run `tickdata` with `arguments` and the given config file.
fn run(config: &std::path::Path, arguments: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .arg("--config")
        .arg(config)
        .args(arguments)
        .env_remove("TICKDATA_DISABLE_CACHE")
        .output()
        .expect("run tickdata")
}

#[test]
fn bars_prints_one_json_object_per_bar() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        r#"
[sources.demo]
kind = "demo"
symbol = "CLI"
count = 200
interval_ms = 1000
"#,
    )
    .expect("write config");

    let output = run(
        &config,
        &["bars", "--timeframe", "1m", "--no-cache", "--json"],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf-8 output");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 4, "stdout: {stdout}");

    let bar: serde_json::Value = serde_json::from_str(lines[0]).expect("json line");
    assert_eq!(bar["source"], "demo");
    assert_eq!(bar["symbol"], "CLI");
    assert_eq!(bar["open_time"], "2024-01-01T00:00:00Z");
    assert_eq!(bar["close_time"], "2024-01-01T00:01:00Z");
    assert!(bar["open"].is_string(), "a decimal keeps its scale");
    assert_eq!(bar["ticks"], 60);
}

#[test]
fn bars_reads_back_what_the_scratch_store_wrote() {
    let directory = tempfile::tempdir().expect("temp dir");
    let store = directory.path().join("store");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        r#"
[sources.demo]
kind = "demo"
symbol = "CLI"
count = 120
"#,
    )
    .expect("write config");

    let first = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .arg("--config")
        .arg(&config)
        .args(["bars", "--timeframe", "5m"])
        .env("NIX_STORE_DIR", &store)
        .env_remove("TICKDATA_DISABLE_CACHE")
        .output()
        .expect("run tickdata");
    assert!(
        first.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&first.stderr)
    );

    let entries = fs::read_dir(&store)
        .expect("the scratch store exists")
        .count();
    assert!(entries > 0, "a cold run writes its entry");

    let second = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .arg("--config")
        .arg(&config)
        .args(["bars", "--timeframe", "5m"])
        .env("NIX_STORE_DIR", &store)
        .env_remove("TICKDATA_DISABLE_CACHE")
        .output()
        .expect("run tickdata");
    assert!(second.status.success());
    assert_eq!(first.stdout, second.stdout, "a hit returns the same bars");
}

#[test]
fn the_cache_switch_also_skips_the_digest() {
    // Keying an entry the run will never read or write costs a full read of
    // every input file, which is the cost the switch exists to avoid.
    let directory = tempfile::tempdir().expect("temp dir");
    let ticks = directory.path().join("ticks.csv");
    fs::write(
        &ticks,
        "timestamp,price,symbol\n2024-01-01T00:00:00Z,100,ES\n",
    )
    .expect("write ticks");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        format!(
            "[sources.es]\nkind = \"files\"\npath = \"{}\"\n",
            ticks.display()
        ),
    )
    .expect("write config");
    let digests = directory.path().join("digests");

    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .arg("--config")
        .arg(&config)
        .args(["bars", "--timeframe", "1m"])
        .env("TICKDATA_DISABLE_CACHE", "1")
        .env("TICKDATA_DIGEST_STORE", &digests)
        .output()
        .expect("run tickdata");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!digests.exists(), "a cache-off run has no digest to file");
}

#[test]
fn a_warm_run_reports_the_rows_the_cold_one_skipped() {
    // The count lives in the cache entry, so a hit warns like the read that
    // wrote it; the store is per-process scratch, so the two runs are the only
    // ones using it.
    let directory = tempfile::tempdir().expect("temp dir");
    let store = directory.path().join("store");
    let ticks = directory.path().join("ticks.csv");
    let csv = "timestamp,price,symbol
2024-01-01T00:00:00Z,100,ES
2024-01-01T00:00:30Z,not-a-price,ES
2024-01-01T00:01:10Z,101,ES
";
    fs::write(&ticks, csv).expect("write ticks");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        format!(
            "[sources.es]\nkind = \"files\"\npath = \"{}\"\n",
            ticks.display()
        ),
    )
    .expect("write config");

    let mut first_stdout = Vec::new();
    for run_number in 0..2 {
        let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
            .arg("--config")
            .arg(&config)
            .args(["bars", "--timeframe", "1m"])
            .env("NIX_STORE_DIR", &store)
            .env_remove("TICKDATA_DISABLE_CACHE")
            .output()
            .expect("run tickdata");
        assert!(
            output.status.success(),
            "run {run_number}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("1 input row(s) skipped"),
            "run {run_number} stderr: {stderr}"
        );
        if run_number == 0 {
            first_stdout = output.stdout;
            assert!(
                fs::read_dir(&store).expect("the scratch store").count() > 0,
                "a cold run writes its entry"
            );
        } else {
            assert_eq!(output.stdout, first_stdout, "the second run is a hit");
        }
    }
}

#[test]
fn a_bad_timeframe_is_named() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(&config, "[sources.demo]\nkind = \"demo\"\n").expect("write config");

    let output = run(&config, &["bars", "--timeframe", "1y"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("invalid timeframe"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn a_cache_hit_renders_the_same_decimals() {
    // Ticks quoted at eight decimals next to whole ones make each price column
    // mix scales; the archive stores the widest, so a hit pads the narrower
    // values. Rendering trims trailing zeros, which keeps both runs identical.
    let directory = tempfile::tempdir().expect("temp dir");
    let store = directory.path().join("store");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        r#"
[sources.demo]
kind = "demo"
symbol = "BTCUSD"
count = 20
start_price = 98000.5
step = 0.00000001
"#,
    )
    .expect("write config");

    let run = || {
        Command::new(env!("CARGO_BIN_EXE_tickdata"))
            .arg("--config")
            .arg(&config)
            .args(["bars", "--timeframe", "1m", "--format", "csv"])
            .env("NIX_STORE_DIR", &store)
            .env_remove("TICKDATA_DISABLE_CACHE")
            .output()
            .expect("run tickdata")
    };

    let cold = run();
    assert!(
        cold.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&cold.stderr)
    );
    // One bar entry: a bar load no longer writes the parsed tick series too.
    let entries: Vec<_> = fs::read_dir(&store)
        .expect("store")
        .map(|entry| entry.expect("a readable entry").file_name())
        .collect();
    assert_eq!(entries.len(), 1, "one bar entry, no tick entry");
    assert!(
        entries[0].to_string_lossy().ends_with("-tickdata-ohlcv-1m"),
        "{entries:?}"
    );
    let warm = run();
    assert!(warm.status.success());
    assert_eq!(
        String::from_utf8_lossy(&cold.stdout),
        String::from_utf8_lossy(&warm.stdout)
    );
}

#[test]
fn extent_reads_the_entry_the_bars_run_wrote() {
    let directory = tempfile::tempdir().expect("temp dir");
    let store = directory.path().join("store");
    let config = directory.path().join("config.toml");
    fs::write(
        &config,
        r#"
[sources.demo]
kind = "demo"
symbol = "CLI"
count = 120
"#,
    )
    .expect("write config");

    let run = |arguments: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_tickdata"))
            .arg("--config")
            .arg(&config)
            .args(arguments)
            .env("NIX_STORE_DIR", &store)
            .env_remove("TICKDATA_DISABLE_CACHE")
            .output()
            .expect("run tickdata")
    };

    let bars = run(&["bars", "--timeframe", "1m"]);
    assert!(
        bars.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&bars.stderr)
    );

    let extent = run(&["extent", "--timeframe", "1m", "--json"]);
    assert!(
        extent.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&extent.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&extent.stdout).expect("json");
    assert_eq!(value["source"], "demo");
    assert_eq!(value["open_time"], "2024-01-01T00:00:00Z");
    assert_eq!(value["close_time"], "2024-01-01T00:02:00Z");
}

#[test]
fn extent_on_a_miss_names_the_command_that_populates_it() {
    let directory = tempfile::tempdir().expect("temp dir");
    let store = directory.path().join("store");
    let config = directory.path().join("config.toml");
    fs::write(&config, "[sources.demo]\nkind = \"demo\"\n").expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .arg("--config")
        .arg(&config)
        .args(["extent", "--timeframe", "1m"])
        .env("NIX_STORE_DIR", &store)
        .env_remove("TICKDATA_DISABLE_CACHE")
        .output()
        .expect("run tickdata");

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("no cached extent"), "stderr: {stderr}");
    assert!(stderr.contains("tickdata bars"), "stderr: {stderr}");
}

#[test]
fn extent_with_the_cache_off_names_the_switch() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = directory.path().join("config.toml");
    fs::write(&config, "[sources.demo]\nkind = \"demo\"\n").expect("write config");

    let output = Command::new(env!("CARGO_BIN_EXE_tickdata"))
        .arg("--config")
        .arg(&config)
        .args(["extent", "--timeframe", "1m"])
        .env("TICKDATA_DISABLE_CACHE", "1")
        .output()
        .expect("run tickdata");

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("bar cache is disabled"), "stderr: {stderr}");
    assert!(
        stderr.contains("TICKDATA_DISABLE_CACHE"),
        "stderr: {stderr}"
    );
}
