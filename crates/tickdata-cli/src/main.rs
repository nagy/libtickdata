//! `tickdata`, the command-line front end to configured tick data sources.
//!
//! Diagnostics go to stderr through `tracing`; tick data goes to stdout.

#![deny(unsafe_code)]

mod complete;

use std::{
    collections::BTreeMap,
    fmt::{self, Write as _},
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

        /// Output format; defaults to table on a terminal and csv otherwise.
        #[arg(long, value_enum, conflicts_with = "json")]
        format: Option<Format>,

        /// Alias for `--format json`.
        #[arg(long)]
        json: bool,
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

        /// Output format; defaults to table on a terminal and csv otherwise.
        #[arg(long, value_enum, conflicts_with = "json")]
        format: Option<Format>,

        /// Alias for `--format json`.
        #[arg(long)]
        json: bool,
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

        /// Output format; defaults to table on a terminal and csv otherwise.
        #[arg(long, value_enum, conflicts_with = "json")]
        format: Option<Format>,

        /// Alias for `--format json`.
        #[arg(long)]
        json: bool,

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
            json,
        } => read_ticks(
            &config,
            source.as_deref(),
            limit,
            resolve_format(format, json),
        ),
        Command::Extent {
            source,
            timeframe,
            format,
            json,
        } => read_extent(
            &config,
            source.as_deref(),
            &timeframe,
            resolve_format(format, json),
        ),
        Command::Bars {
            source,
            timeframe,
            format,
            json,
            no_cache,
        } => read_bars(
            &config,
            source.as_deref(),
            &timeframe,
            resolve_format(format, json),
            no_cache,
        ),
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

/// Pick the explicit format, the `--json` alias, or the stdout default.
fn resolve_format(format: Option<Format>, json: bool) -> Format {
    if json {
        Format::Json
    } else {
        format.unwrap_or_else(|| default_format(io::stdout().is_terminal()))
    }
}

const fn default_format(is_terminal: bool) -> Format {
    if is_terminal {
        Format::Table
    } else {
        Format::Csv
    }
}

/// Bulk output buffer; larger than the 8 KiB default to cut write syscalls.
const OUTPUT_BUFFER_BYTES: usize = 64 * 1024;

fn buffered_stdout() -> io::BufWriter<io::StdoutLock<'static>> {
    io::BufWriter::with_capacity(OUTPUT_BUFFER_BYTES, io::stdout().lock())
}

fn list_sources(config: &Config, json: bool) -> Result<(), CliError> {
    let mut out = buffered_stdout();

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

    let mut out = buffered_stdout();
    match format {
        Format::Json => {
            let source_json = json_string(&name);
            let mut symbol_json = String::new();
            let mut last_symbol = String::new();
            let mut line = String::with_capacity(128);
            for_each_tick(source.as_mut(), limit, |tick| {
                if last_symbol.as_str() != tick.symbol.as_str() {
                    last_symbol.clear();
                    last_symbol.push_str(tick.symbol.as_str());
                    symbol_json.clear();
                    write_json_string(&mut symbol_json, tick.symbol.as_str());
                }
                line.clear();
                line.push_str("{\"source\":");
                line.push_str(&source_json);
                line.push_str(",\"symbol\":");
                line.push_str(&symbol_json);
                line.push_str(",\"timestamp\":\"");
                write!(&mut line, "{}", tick.timestamp)
                    .expect("formatting into a String cannot fail");
                line.push_str("\",\"price\":");
                write!(&mut line, "{}", tick.price.value().normalize())
                    .expect("formatting into a String cannot fail");
                line.push_str("}\n");
                out.write_all(line.as_bytes())?;
                Ok(())
            })?;
        }
        Format::Table => {
            let mut table = Table::new(
                &mut out,
                &["SOURCE", "SYMBOL", "TIMESTAMP", "PRICE"],
                &[Align::Left, Align::Left, Align::Left, Align::Right],
            );
            for_each_tick(source.as_mut(), limit, |tick| {
                table.push(&[
                    &name,
                    &tick.symbol,
                    &tick.timestamp,
                    &tick.price.value().normalize(),
                ])?;
                Ok(())
            })?;
            table.finish()?;
        }
        Format::Csv => {
            writeln!(out, "source,symbol,timestamp,price")?;
            for_each_tick(source.as_mut(), limit, |tick| {
                writeln!(
                    out,
                    "{name},{},{},{}",
                    tick.symbol.as_str(),
                    tick.timestamp,
                    tick.price.value().normalize(),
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

    let mut out = buffered_stdout();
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
            let mut table = Table::new(
                &mut out,
                &["SOURCE", "OPEN_TIME", "CLOSE_TIME"],
                &[Align::Left, Align::Left, Align::Left],
            );
            table.push(&[&name, &open, &close])?;
            table.finish()?;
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

    let mut out = buffered_stdout();
    match format {
        Format::Json => {
            for bar in &bars {
                serde_json::to_writer(&mut out, &BarOutput::new(&name, bar))?;
                writeln!(out)?;
            }
        }
        Format::Table => {
            let mut table = Table::new(
                &mut out,
                &[
                    "SOURCE",
                    "SYMBOL",
                    "OPEN_TIME",
                    "CLOSE_TIME",
                    "OPEN",
                    "HIGH",
                    "LOW",
                    "CLOSE",
                    "VOLUME",
                    "TICKS",
                ],
                &[
                    Align::Left,
                    Align::Left,
                    Align::Left,
                    Align::Left,
                    Align::Right,
                    Align::Right,
                    Align::Right,
                    Align::Right,
                    Align::Right,
                    Align::Right,
                ],
            );
            for bar in &bars {
                table.push(&[
                    &name,
                    &bar.symbol,
                    &bar.ts_open,
                    &bar.ts_close,
                    &bar.open.value().normalize(),
                    &bar.high.value().normalize(),
                    &bar.low.value().normalize(),
                    &bar.close.value().normalize(),
                    &bar.volume.value().normalize(),
                    &bar.tick_count,
                ])?;
            }
            table.finish()?;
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

    let mut out = buffered_stdout();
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

/// Stream ticks one at a time; only the table renderer buffers rows to size its columns.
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

#[derive(Debug, Clone, Copy)]
enum Align {
    Left,
    Right,
}

/// A borderless terminal table whose columns are padded to their widest cell.
///
/// The first chunk is buffered to size the columns for the header; later rows
/// stream through a reusable scratch buffer, with widths only ever growing.
struct Table<'a, W: Write> {
    out: &'a mut W,
    headers: Vec<&'static str>,
    aligns: Vec<Align>,
    widths: Vec<usize>,
    cells: String,
    cell_ends: Vec<usize>,
    cell_chars: Vec<usize>,
    rows: usize,
    cell: String,
    scratch: String,
    header_written: bool,
}

/// Rows buffered before the table header and first chunk are written.
const TABLE_CHUNK_ROWS: usize = 256;

const SPACES: &str = "                                                                ";

impl<'a, W: Write> Table<'a, W> {
    fn new(out: &'a mut W, headers: &[&'static str], aligns: &[Align]) -> Self {
        debug_assert_eq!(headers.len(), aligns.len());
        Self {
            out,
            headers: headers.to_vec(),
            aligns: aligns.to_vec(),
            widths: headers.iter().map(|header| header.len()).collect(),
            cells: String::new(),
            cell_ends: Vec::new(),
            cell_chars: Vec::new(),
            rows: 0,
            cell: String::new(),
            scratch: String::new(),
            header_written: false,
        }
    }

    fn push(&mut self, cells: &[&dyn fmt::Display]) -> Result<(), CliError> {
        debug_assert_eq!(cells.len(), self.headers.len());
        if self.header_written {
            self.push_streamed(cells);
            if self.scratch.len() >= OUTPUT_BUFFER_BYTES {
                self.write_scratch()?;
            }
            return Ok(());
        }
        for (width, &cell) in self.widths.iter_mut().zip(cells) {
            let start = self.cells.len();
            write!(&mut self.cells, "{cell}").expect("formatting into a String cannot fail");
            let chars = char_count(&self.cells[start..]);
            *width = (*width).max(chars);
            self.cell_chars.push(chars);
            self.cell_ends.push(self.cells.len());
        }
        self.rows += 1;
        if self.rows >= TABLE_CHUNK_ROWS {
            self.flush_initial()?;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<(), CliError> {
        if self.header_written {
            if !self.scratch.is_empty() {
                self.write_scratch()?;
            }
        } else {
            self.flush_initial()?;
        }
        Ok(())
    }

    fn push_streamed(&mut self, cells: &[&dyn fmt::Display]) {
        let cols = cells.len();
        for (col, &cell) in cells.iter().enumerate() {
            if col > 0 {
                self.scratch.push_str("  ");
            }
            match self.aligns[col] {
                Align::Left => {
                    let start = self.scratch.len();
                    write!(&mut self.scratch, "{cell}")
                        .expect("formatting into a String cannot fail");
                    let chars = char_count(&self.scratch[start..]);
                    self.widths[col] = self.widths[col].max(chars);
                    if col + 1 < cols {
                        let padding = self.widths[col].saturating_sub(chars);
                        if padding > 0 {
                            push_spaces(&mut self.scratch, padding);
                        }
                    }
                }
                Align::Right => {
                    self.cell.clear();
                    write!(&mut self.cell, "{cell}").expect("formatting into a String cannot fail");
                    let chars = char_count(&self.cell);
                    self.widths[col] = self.widths[col].max(chars);
                    let padding = self.widths[col].saturating_sub(chars);
                    if padding > 0 {
                        push_spaces(&mut self.scratch, padding);
                    }
                    self.scratch.push_str(&self.cell);
                }
            }
        }
        self.scratch.push('\n');
    }

    fn flush_initial(&mut self) -> Result<(), CliError> {
        self.scratch.clear();
        self.render_header();
        self.render_rows();
        self.write_scratch()?;
        self.cells.clear();
        self.cell_ends.clear();
        self.cell_chars.clear();
        self.rows = 0;
        self.header_written = true;
        Ok(())
    }

    fn write_scratch(&mut self) -> Result<(), CliError> {
        self.out.write_all(self.scratch.as_bytes())?;
        self.scratch.clear();
        Ok(())
    }

    fn render_header(&mut self) {
        let Self {
            scratch,
            headers,
            aligns,
            widths,
            ..
        } = self;
        for (index, header) in headers.iter().enumerate() {
            if index > 0 {
                scratch.push_str("  ");
            }
            write_cell(
                scratch,
                header,
                char_count(header),
                widths[index],
                aligns[index],
                index + 1 == headers.len(),
            );
        }
        scratch.push('\n');
    }

    fn render_rows(&mut self) {
        let Self {
            scratch,
            aligns,
            widths,
            cells,
            cell_ends,
            cell_chars,
            rows,
            ..
        } = self;
        let cols = widths.len();
        let mut start = 0;
        let mut index = 0;
        for _ in 0..*rows {
            for col in 0..cols {
                let end = cell_ends[index];
                let chars = cell_chars[index];
                let cell = &cells[start..end];
                if col > 0 {
                    scratch.push_str("  ");
                }
                write_cell(
                    scratch,
                    cell,
                    chars,
                    widths[col],
                    aligns[col],
                    col + 1 == cols,
                );
                start = end;
                index += 1;
            }
            scratch.push('\n');
        }
    }
}

fn write_cell(out: &mut String, cell: &str, chars: usize, width: usize, align: Align, last: bool) {
    let padding = width.saturating_sub(chars);
    match align {
        Align::Left => {
            out.push_str(cell);
            if !last && padding > 0 {
                push_spaces(out, padding);
            }
        }
        Align::Right => {
            push_spaces(out, padding);
            out.push_str(cell);
        }
    }
}

fn push_spaces(out: &mut String, mut count: usize) {
    while count > 0 {
        let chunk = count.min(SPACES.len());
        out.push_str(&SPACES[..chunk]);
        count -= chunk;
    }
}

fn char_count(text: &str) -> usize {
    if text.is_ascii() {
        text.len()
    } else {
        text.chars().count()
    }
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

fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    write_json_string(&mut out, text);
    out
}

fn write_json_string(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if ch < ' ' => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                let code = ch as u32;
                out.push_str("\\u00");
                out.push(HEX[((code >> 4) & 0xf) as usize] as char);
                out.push(HEX[(code & 0xf) as usize] as char);
            }
            ch => out.push(ch),
        }
    }
    out.push('"');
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_format_follows_the_terminal() {
        assert!(matches!(default_format(true), Format::Table));
        assert!(matches!(default_format(false), Format::Csv));
    }

    #[test]
    fn json_string_escapes_special_characters() {
        assert_eq!(json_string("a\"b\\c\n\u{1}"), "\"a\\\"b\\\\c\\n\\u0001\"");
    }

    #[test]
    fn table_aligns_headers_and_numbers() {
        let mut out = Vec::new();
        {
            let mut table =
                Table::new(&mut out, &["SOURCE", "PRICE"], &[Align::Left, Align::Right]);
            table.push(&[&"demo", &"100.0"]).expect("row pushes");
            table.push(&[&"es", &"99.25"]).expect("row pushes");
            table.finish().expect("table writes");
        }
        assert_eq!(
            String::from_utf8(out).expect("utf-8"),
            "SOURCE  PRICE\ndemo    100.0\nes      99.25\n"
        );
    }

    #[test]
    fn table_streams_rows_across_chunk_boundaries() {
        let mut out = Vec::new();
        {
            let mut table =
                Table::new(&mut out, &["SOURCE", "PRICE"], &[Align::Left, Align::Right]);
            for index in 0..=TABLE_CHUNK_ROWS {
                let price = format!("{index}");
                table.push(&[&"demo", &price]).expect("row pushes");
            }
            table.finish().expect("table writes");
        }
        let rendered = String::from_utf8(out).expect("utf-8");
        assert_eq!(rendered.lines().count(), TABLE_CHUNK_ROWS + 2);
        assert!(rendered.starts_with("SOURCE  PRICE\n"));
    }
}
