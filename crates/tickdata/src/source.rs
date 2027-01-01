//! The source interface every tick producer implements.

use crate::{tick::Tick, tick_column::TickSlice};

/// A named stream of ticks.
///
/// Implementations are constructed from a [`SourceConfig`](crate::SourceConfig)
/// by [`Config::build_source`](crate::Config::build_source). The stream ends by
/// returning `None`, which is a normal end, not a failure. A failure is
/// reported once as `Some(Err(_))`, usually followed by `None`.
pub trait TickSource: Iterator<Item = Result<Tick, SourceError>> {
    /// Name this source was configured under.
    fn name(&self) -> &str;

    /// Rows the source could not read.
    ///
    /// A file-backed source skips a malformed row instead of failing the whole
    /// read, so the caller can report what was dropped.  A source that cannot
    /// produce a malformed row answers zero.
    fn skipped(&self) -> u64 {
        0
    }

    /// The whole series as columns, when the source already holds it.
    ///
    /// A caller that has the columns aggregates without building a [`Tick`] per
    /// row; a streaming source answers `None` and the aggregator collects the
    /// iterator instead.
    fn columns(&self) -> Option<TickSlice<'_>> {
        None
    }
}

/// A source could not be built or could not produce a tick.
#[derive(Debug, derive_more::Display, derive_more::Error)]
pub enum SourceError {
    /// A per-kind option has a value the kind cannot use.
    #[display("invalid option `{name}`: {message}")]
    InvalidOption {
        /// Option key as written in the config table.
        name: String,
        /// What the kind expected.
        message: String,
    },

    /// A file the source reads could not be used.
    #[display("{path}: {message}")]
    File {
        /// The file, as the source named it.
        path: String,
        /// What went wrong.
        message: String,
    },

    /// A file names an instrument other than the series'.
    #[display("{path}: symbol '{found}' does not match '{expected}'")]
    SymbolMismatch {
        /// The file, as the source named it.
        path: String,
        /// The instrument the series started with.
        expected: String,
        /// The instrument this file carried instead.
        found: String,
    },
}

impl SourceError {
    /// Build an [`SourceError::InvalidOption`].
    #[must_use]
    pub fn invalid_option(name: impl Into<String>, message: impl Into<String>) -> Self {
        Self::InvalidOption {
            name: name.into(),
            message: message.into(),
        }
    }

    /// Build a [`SourceError::File`].
    #[must_use]
    pub fn file(path: impl std::fmt::Display, message: impl Into<String>) -> Self {
        Self::File {
            path: path.to_string(),
            message: message.into(),
        }
    }

    /// Build a [`SourceError::SymbolMismatch`].
    #[must_use]
    pub fn symbol_mismatch(
        path: impl std::fmt::Display,
        expected: impl Into<String>,
        found: impl Into<String>,
    ) -> Self {
        Self::SymbolMismatch {
            path: path.to_string(),
            expected: expected.into(),
            found: found.into(),
        }
    }
}
