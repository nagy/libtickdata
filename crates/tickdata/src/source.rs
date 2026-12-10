//! The source interface every tick producer implements.

use crate::tick::Tick;

/// A named stream of ticks.
///
/// Implementations are constructed from a [`SourceConfig`](crate::SourceConfig)
/// by [`Config::build_source`](crate::Config::build_source). The stream ends by
/// returning `None`, which is a normal end, not a failure. A failure is
/// reported once as `Some(Err(_))`, usually followed by `None`.
pub trait TickSource: Iterator<Item = Result<Tick, SourceError>> {
    /// Name this source was configured under.
    fn name(&self) -> &str;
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
}
