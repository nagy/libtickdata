//! The source interface every tick producer implements.

use crate::tick::Tick;

/// A stream of ticks with a stable name.
///
/// Implementations are constructed from a [`SourceConfig`](crate::SourceConfig)
/// by [`Config::build_source`](crate::Config::build_source). `next_tick`
/// returns `Ok(None)` at end of stream, which is a normal end, not a failure.
pub trait TickSource {
    /// Name this source was configured under.
    fn name(&self) -> &str;

    /// Produce the next tick, or `Ok(None)` when the stream is exhausted.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError`] when the underlying feed fails while producing
    /// the next tick.
    fn next_tick(&mut self) -> Result<Option<Tick>, SourceError>;

    /// Collect at most `limit` ticks, or all remaining ticks when it is `None`.
    ///
    /// # Errors
    ///
    /// Returns the first [`SourceError`] from [`TickSource::next_tick`].
    fn collect(&mut self, limit: Option<usize>) -> Result<Vec<Tick>, SourceError> {
        let mut ticks = Vec::new();
        while limit.is_none_or(|limit| ticks.len() < limit) {
            let Some(tick) = self.next_tick()? else {
                break;
            };
            ticks.push(tick);
        }
        Ok(ticks)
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
