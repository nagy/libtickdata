//! `tickdata`, the command-line front end to configured tick data sources.
//!
//! Diagnostics go to stderr through `tracing`; tick data goes to stdout.

#![deny(unsafe_code)]

use std::{
    collections::BTreeMap,
    io::{self, IsTerminal, Write},
    path::PathBuf,
    process::ExitCode,
};

use clap::{Parser, Subcommand, ValueEnum};
use tickdata::{Config, ConfigError, SourceConfig, SourceError, Tick, TickSource};

#[derive(Debug, Parser)]
#[command(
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
        #[arg(long, value_name = "NAME")]
        source: Option<String>,

        /// Stop after this many ticks.
        #[arg(long, value_name = "N")]
        limit: Option<usize>,

        /// Output format.
        #[arg(long, value_enum, default_value_t = Format::Json)]
        format: Format,
    },

    /// Print the effective configuration.
    Config {
        /// Emit JSON instead of TOML.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Format {
    /// One JSON object per line.
    Json,
    /// Aligned columns for a terminal.
    Table,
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

    /// Writing to stdout failed.
    #[display("cannot write output")]
    Write(#[from] io::Error),

    /// JSON encoding failed.
    #[display("cannot encode JSON")]
    Json(#[from] serde_json::Error),

    /// TOML encoding failed.
    #[display("cannot encode TOML")]
    Toml(#[from] toml::ser::Error),
}

fn main() -> ExitCode {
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
    let config = Config::load_from(cli.config.as_deref())?;

    match cli.command {
        Command::Sources { json } => list_sources(&config, json),
        Command::Ticks {
            source,
            limit,
            format,
        } => read_ticks(&config, source.as_deref(), limit, format),
        Command::Config { json } => print_config(&config, json),
    }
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
    }
    out.flush()?;
    Ok(())
}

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
    let mut emitted = 0;
    while limit.is_none_or(|limit| emitted < limit) {
        let Some(tick) = source.next_tick()? else {
            break;
        };
        emit(&tick)?;
        emitted += 1;
    }
    Ok(())
}

fn write_table_header(out: &mut impl Write) -> Result<(), CliError> {
    writeln!(out, "SOURCE\tSYMBOL\tTIMESTAMP\tPRICE\tSIZE")?;
    Ok(())
}

fn write_table_row(out: &mut impl Write, source: &str, tick: &Tick) -> Result<(), CliError> {
    writeln!(
        out,
        "{source}\t{}\t{}\t{}\t{}",
        tick.symbol.as_str(),
        tick.timestamp,
        tick.price.as_f64(),
        tick.size.as_f64(),
    )?;
    Ok(())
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
    size: f64,
}

impl<'a> TickOutput<'a> {
    const fn new(source: &'a str, tick: &'a Tick) -> Self {
        Self {
            source,
            symbol: tick.symbol.as_str(),
            timestamp: tick.timestamp,
            price: tick.price.as_f64(),
            size: tick.size.as_f64(),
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
