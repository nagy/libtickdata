//! `tickdata`, the command-line front end to configured tick data sources.
//!
//! Diagnostics go to stderr through `tracing`; tick data goes to stdout.

#![deny(unsafe_code)]

mod complete;

use std::{
    collections::BTreeMap,
    io::{self, IsTerminal, Write},
    path::PathBuf,
    process::ExitCode,
};

use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use clap_complete::Shell;
use tickdata::{
    Config, ConfigError, ExtentError, LoadError, OhlcvBar, SourceConfig, SourceError, Tick,
    TickSource, bars_extent_result, load_bars, load_bars_uncached, parse_timeframe,
};

#[derive(Debug, Parser)]
#[command(
    name = "tickdata",
    version,
    about = "Read ticks from the sources configured in TICKDATA_CONFIG or the XDG config file"
)]
struct Cli {
    /// Config file to read instead of the resolved default.
    #[arg(long, global = true, value_name = "PATH")]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// List the configured tick sources.
    Sources {
        /// Emit a JSON array instead of one `name<TAB>kind` line per source.
        #[arg(long)]
        json: bool,
    },

    /// Read ticks from one source and print them.
    Ticks {
        /// Source to read; defaults to `TICKDATA_DEFAULT_SOURCE` or the first source.
        #[arg(
            long,
            value_name = "NAME",
            add = clap_complete::ArgValueCompleter::new(complete::source_completer)
        )]
        source: Option<String>,

        /// Stop after this many ticks.
        #[arg(long, value_name = "N")]
        limit: Option<usize>,

        /// Output format.
        #[arg(long, value_enum, default_value_t = Format::Json)]
        format: Format,
    },

    /// Print the cached edges of one bar series without decoding it.
    Extent {
        /// Source to read; defaults to `TICKDATA_DEFAULT_SOURCE` or the first source.
        #[arg(
            long,
            value_name = "NAME",
            add = clap_complete::ArgValueCompleter::new(complete::source_completer)
        )]
        source: Option<String>,

        /// Bar timeframe: `30s`, `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `1w`, or `M15`, `H1`, `D1`, `W1`.
        #[arg(
            long,
            default_value = "1m",
            value_name = "TIMEFRAME",
            add = clap_complete::ArgValueCompleter::new(complete::timeframe_completer)
        )]
        timeframe: String,

        /// Output format.
        #[arg(long, value_enum, default_value_t = Format::Json)]
        format: Format,
    },

    /// Read one bar series from a source and print it.
    Bars {
        /// Source to read; defaults to `TICKDATA_DEFAULT_SOURCE` or the first source.
        #[arg(
            long,
            value_name = "NAME",
            add = clap_complete::ArgValueCompleter::new(complete::source_completer)
        )]
        source: Option<String>,

        /// Bar timeframe: `30s`, `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `1w`, or `M15`, `H1`, `D1`, `W1`.
        #[arg(
            long,
            default_value = "1m",
            value_name = "TIMEFRAME",
            add = clap_complete::ArgValueCompleter::new(complete::timeframe_completer)
        )]
        timeframe: String,

        /// Output format.
        #[arg(long, value_enum, default_value_t = Format::Json)]
        format: Format,

        /// Aggregate from ticks and read and write no cache.
        #[arg(long)]
        no_cache: bool,
    },

    /// Print the effective configuration.
    Config {
        /// Emit JSON instead of TOML.
        #[arg(long)]
        json: bool,
    },

    /// Generate shell completions
    Completions {
        /// The shell to generate completions for
        #[arg(value_enum)]
        shell: Shell,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Format {
    /// One JSON object per line.
    Json,
    /// Aligned columns for a terminal.
    Table,
    /// Comma-separated rows with a header.
    Csv,
}

/// Everything the command line can fail with.
#[derive(Debug, derive_more::Display, derive_more::Error, derive_more::From)]
enum CliError {
    /// Configuration could not be loaded or a source built.
    #[display("configuration failed")]
    Config(#[from] ConfigError),

    /// The source failed while producing ticks.
    #[display("tick source failed")]
    Source(#[from] SourceError),

    /// A bar series could not be loaded.
    #[display("{_0}")]
    Bars(#[from] LoadError),

    /// The cached extent could not be read.
    #[display("{message}")]
    #[from(ignore)]
    NoExtent {
        /// What went wrong and how to fix it.
        #[error(ignore)]
        message: String,
    },

    /// The timeframe is not a count and a unit.
    #[display("invalid timeframe `{text}` (expected e.g. `1m`, `M15`, `4h`, `1d`)")]
    Timeframe {
        /// What the caller wrote.
        text: String,
    },

    /// Writing to stdout failed.
    #[display("cannot write output")]
    Write(#[from] io::Error),

    /// JSON encoding failed.
    #[display("cannot encode JSON")]
    Json(#[from] serde_json::Error),

    /// TOML encoding failed.
    #[display("cannot encode TOML")]
    Toml(#[from] toml::ser::Error),

    /// Completion script generation failed.
    #[display("cannot generate shell completions: {message}")]
    #[from(ignore)]
    Completion {
        /// What went wrong.
        #[error(ignore)]
        message: String,
    },
}

fn main() -> ExitCode {
    clap_complete::CompleteEnv::with_factory(Cli::command).complete();
    init_tracing();
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        // A reader that stops early (`tickdata ticks | head`) closes the pipe;
        // the stream ended where it was told to.
        Err(error) if is_broken_pipe(&error) => ExitCode::SUCCESS,
        Err(error) => {
            report(&error);
            ExitCode::FAILURE
        }
    }
}

/// Whether the failure is a reader that closed the pipe, not a lost write.
fn is_broken_pipe(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(inner) = cause {
        if let Some(failure) = inner.downcast_ref::<io::Error>()
            && failure.kind() == io::ErrorKind::BrokenPipe
        {
            return true;
        }
        cause = inner.source();
    }
    false
}

fn run() -> Result<(), CliError> {
    let cli = Cli::parse();
    if let Command::Completions { shell } = &cli.command {
        return emit_completions(*shell);
    }
    let config = Config::load_from(cli.config.as_deref())?;

    match cli.command {
        Command::Sources { json } => list_sources(&config, json),
        Command::Ticks {
            source,
            limit,
            format,
        } => read_ticks(&config, source.as_deref(), limit, format),
        Command::Extent {
            source,
            timeframe,
            format,
        } => read_extent(&config, source.as_deref(), &timeframe, format),
        Command::Bars {
            source,
            timeframe,
            format,
            no_cache,
        } => read_bars(&config, source.as_deref(), &timeframe, format, no_cache),
        Command::Config { json } => print_config(&config, json),
        Command::Completions { .. } => unreachable!("handled before configuration loading"),
    }
}

/// Emit the dynamic-completion registration script for `shell`.
///
/// The child process runs the same binary with `COMPLETE` set, which the hook
/// at the top of `main` answers before tracing or configuration loading.
fn emit_completions(shell: Shell) -> Result<(), CliError> {
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("tickdata"));
    let status = std::process::Command::new(&exe)
        .env("COMPLETE", shell.to_string())
        .status()
        .map_err(|error| CliError::Completion {
            message: format!("cannot run {}: {error}", exe.display()),
        })?;
    if !status.success() {
        return Err(CliError::Completion {
            message: format!("{} exited with {status}", exe.display()),
        });
    }
    Ok(())
}

fn list_sources(config: &Config, json: bool) -> Result<(), CliError> {
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());

    if json {
        let sources: Vec<SourceSummary<'_>> = config
            .sources
            .iter()
            .map(|(name, source)| SourceSummary {
                name,
                kind: &source.kind,
            })
            .collect();
        serde_json::to_writer_pretty(&mut out, &sources).map_err(json_error)?;
        writeln!(out)?;
    } else {
        for (name, source) in &config.sources {
            writeln!(out, "{name}\t{}", source.kind)?;
        }
    }
    out.flush()?;
    Ok(())
}

fn read_ticks(
    config: &Config,
    source: Option<&str>,
    limit: Option<usize>,
    format: Format,
) -> Result<(), CliError> {
    let Some(name) = config.select_source(source).map(str::to_owned) else {
        return Err(ConfigError::NoSources.into());
    };
    let mut source = config.build_source(&name)?;

    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    match format {
        Format::Json => for_each_tick(source.as_mut(), limit, |tick| {
            serde_json::to_writer(&mut out, &TickOutput::new(&name, tick)).map_err(json_error)?;
            writeln!(out)?;
            Ok(())
        })?,
        Format::Table => {
            write_table_header(&mut out)?;
            for_each_tick(source.as_mut(), limit, |tick| {
                write_table_row(&mut out, &name, tick)
            })?;
        }
        Format::Csv => {
            writeln!(out, "source,symbol,timestamp,price")?;
            for_each_tick(source.as_mut(), limit, |tick| {
                writeln!(
                    out,
                    "{name},{},{},{}",
                    tick.symbol.as_str(),
                    tick.timestamp,
                    tick.price.as_f64(),
                )?;
                Ok(())
            })?;
        }
    }
    out.flush()?;
    Ok(())
}

/// Print the cached edges of one bar series, or the hint that fills them.
fn read_extent(
    config: &Config,
    source: Option<&str>,
    timeframe: &str,
    format: Format,
) -> Result<(), CliError> {
    let Some(name) = config.select_source(source).map(str::to_owned) else {
        return Err(ConfigError::NoSources.into());
    };
    if !config.sources.contains_key(&name) {
        return Err(ConfigError::UnknownSource { name }.into());
    }
    let timeframe = parse_timeframe(timeframe).ok_or_else(|| CliError::Timeframe {
        text: timeframe.to_owned(),
    })?;
    let (open, close) = match bars_extent_result(config, &name, timeframe) {
        Ok(edges) => edges,
        Err(error) => {
            return Err(extent_error(error, &name, &timeframe.to_string()));
        }
    };

    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    match format {
        Format::Json => {
            serde_json::to_writer(
                &mut out,
                &ExtentOutput {
                    source: &name,
                    open_time: open.to_string(),
                    close_time: close.to_string(),
                },
            )
            .map_err(json_error)?;
            writeln!(out)?;
        }
        Format::Table => {
            writeln!(out, "SOURCE\tOPEN_TIME\tCLOSE_TIME")?;
            writeln!(out, "{name}\t{open}\t{close}")?;
        }
        Format::Csv => {
            writeln!(out, "source,open_time,close_time")?;
            writeln!(out, "{name},{open},{close}")?;
        }
    }
    out.flush()?;
    Ok(())
}

/// Name the cause of a missing cached extent and the command that fills it.
fn extent_error(error: ExtentError, source: &str, timeframe: &str) -> CliError {
    let command = format!("tickdata bars --source {source} --timeframe {timeframe}");
    let message = match error {
        ExtentError::CacheDisabled => format!(
            "the bar cache is disabled; unset TICKDATA_DISABLE_CACHE and run `{command}` to \
             populate it"
        ),
        ExtentError::NoStore => {
            "no Nix store is available; install Nix to cache an extent".to_owned()
        }
        ExtentError::UnknownSource => format!("unknown tick source `{source}`"),
        ExtentError::NoKey => format!(
            "the source has no cache key; check its `path`/`paths` and run `{command}` to \
             populate it"
        ),
        ExtentError::NoEntry => format!(
            "no cached extent for `{source}` at {timeframe}; run `{command}` to populate it (an \
             empty series is not cached)"
        ),
    };
    CliError::NoExtent { message }
}

/// Read one bar series and print it, one row per bar.
fn read_bars(
    config: &Config,
    source: Option<&str>,
    timeframe: &str,
    format: Format,
    no_cache: bool,
) -> Result<(), CliError> {
    let Some(name) = config.select_source(source).map(str::to_owned) else {
        return Err(ConfigError::NoSources.into());
    };
    let timeframe = parse_timeframe(timeframe).ok_or_else(|| CliError::Timeframe {
        text: timeframe.to_owned(),
    })?;
    let bars = if no_cache {
        load_bars_uncached(config, &name, timeframe)?
    } else {
        load_bars(config, &name, timeframe)?
    };
    if bars.skipped > 0 {
        tracing::warn!("{} input row(s) skipped", bars.skipped);
    }

    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    match format {
        Format::Json => {
            for bar in &bars {
                serde_json::to_writer(&mut out, &BarOutput::new(&name, bar))?;
                writeln!(out)?;
            }
        }
        Format::Table => {
            writeln!(
                out,
                "SOURCE\tSYMBOL\tOPEN_TIME\tCLOSE_TIME\tOPEN\tHIGH\tLOW\tCLOSE\tVOLUME\tTICKS"
            )?;
            for bar in &bars {
                writeln!(
                    out,
                    "{name}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                    bar.symbol.as_str(),
                    bar.ts_open,
                    bar.ts_close,
                    bar.open.value().normalize(),
                    bar.high.value().normalize(),
                    bar.low.value().normalize(),
                    bar.close.value().normalize(),
                    bar.volume.value().normalize(),
                    bar.tick_count,
                )?;
            }
        }
        Format::Csv => {
            writeln!(
                out,
                "source,symbol,open_time,close_time,open,high,low,close,volume,ticks"
            )?;
            for bar in &bars {
                writeln!(
                    out,
                    "{name},{},{},{},{},{},{},{},{},{}",
                    bar.symbol.as_str(),
                    bar.ts_open,
                    bar.ts_close,
                    bar.open.value().normalize(),
                    bar.high.value().normalize(),
                    bar.low.value().normalize(),
                    bar.close.value().normalize(),
                    bar.volume.value().normalize(),
                    bar.tick_count,
                )?;
            }
        }
    }
    out.flush()?;
    Ok(())
}

/// An instant in nanoseconds as an RFC 3339 string, or the raw number when the
/// instant is outside the calendar's range.
fn print_config(config: &Config, json: bool) -> Result<(), CliError> {
    if let Some(path) = &config.path {
        tracing::info!(path = %path.display(), "config file");
    }

    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    if json {
        let effective = EffectiveConfig {
            sources: &config.sources,
            default_source: config.default_source_name(),
        };
        serde_json::to_writer_pretty(&mut out, &effective).map_err(json_error)?;
        writeln!(out)?;
    } else {
        // The file format has no field for the selection the environment made,
        // so name it in a comment and keep the text loadable as a config file.
        if let Some(name) = config.default_source_name() {
            writeln!(out, "# default_source = {name:?}")?;
        }
        out.write_all(toml::to_string_pretty(config)?.as_bytes())?;
    }
    out.flush()?;
    Ok(())
}

/// Write ticks one at a time, so a large source never lands in memory.
fn for_each_tick(
    source: &mut dyn TickSource,
    limit: Option<usize>,
    mut emit: impl FnMut(&Tick) -> Result<(), CliError>,
) -> Result<(), CliError> {
    for tick in source.take(limit.unwrap_or(usize::MAX)) {
        emit(&tick?)?;
    }
    Ok(())
}

fn write_table_header(out: &mut impl Write) -> Result<(), CliError> {
    writeln!(out, "SOURCE\tSYMBOL\tTIMESTAMP\tPRICE")?;
    Ok(())
}

fn write_table_row(out: &mut impl Write, source: &str, tick: &Tick) -> Result<(), CliError> {
    writeln!(
        out,
        "{source}\t{}\t{}\t{}",
        tick.symbol.as_str(),
        tick.timestamp,
        tick.price.as_f64(),
    )?;
    Ok(())
}

#[derive(Debug, serde::Serialize)]
struct BarOutput<'a> {
    source: &'a str,
    symbol: &'a str,
    open_time: String,
    close_time: String,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    ticks: u64,
}

impl<'a> BarOutput<'a> {
    fn new(source: &'a str, bar: &'a OhlcvBar) -> Self {
        Self {
            source,
            symbol: bar.symbol.as_str(),
            open_time: bar.ts_open.to_string(),
            close_time: bar.ts_close.to_string(),
            open: bar.open.value().normalize().to_string(),
            high: bar.high.value().normalize().to_string(),
            low: bar.low.value().normalize().to_string(),
            close: bar.close.value().normalize().to_string(),
            volume: bar.volume.value().normalize().to_string(),
            ticks: bar.tick_count,
        }
    }
}

#[derive(Debug, serde::Serialize)]
struct ExtentOutput<'a> {
    source: &'a str,
    open_time: String,
    close_time: String,
}

#[derive(Debug, serde::Serialize)]
struct SourceSummary<'a> {
    name: &'a str,
    kind: &'a str,
}

/// The configuration as the process sees it: the source tables plus the
/// selection the environment made, which the file format cannot hold.
#[derive(Debug, serde::Serialize)]
struct EffectiveConfig<'a> {
    sources: &'a BTreeMap<String, SourceConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_source: Option<&'a str>,
}

#[derive(Debug, serde::Serialize)]
struct TickOutput<'a> {
    source: &'a str,
    symbol: &'a str,
    timestamp: tickdata::Timestamp,
    price: f64,
}

impl<'a> TickOutput<'a> {
    fn new(source: &'a str, tick: &'a Tick) -> Self {
        Self {
            source,
            symbol: tick.symbol.as_str(),
            timestamp: tick.timestamp,
            price: tick.price.as_f64(),
        }
    }
}

/// A writer failure surfaces inside `serde_json::Error`; report it as the I/O
/// failure it is instead of blaming JSON encoding.
fn json_error(error: serde_json::Error) -> CliError {
    match error.io_error_kind() {
        Some(kind) => CliError::Write(io::Error::new(kind, error)),
        None => CliError::Json(error),
    }
}

fn init_tracing() {
    use tracing_subscriber::EnvFilter;

    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("tickdata=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        // Escape codes written into a redirected stderr end up in log files.
        .with_ansi(io::stderr().is_terminal())
        .with_writer(io::stderr)
        .init();
}

/// Log an error and its causes, so a wrapped parse failure still names the
/// line a user has to edit.
fn report(error: &dyn std::error::Error) {
    tracing::error!("{error}");
    let mut cause = error.source();
    while let Some(inner) = cause {
        tracing::error!("  caused by: {inner}");
        cause = inner.source();
    }
}
