//! The error a source or a sink reports to the pipeline.
use std::{error::Error as StdError, fmt};

type Cause = Box<dyn StdError + Send + Sync + 'static>;

/// An error of a source or a sink, classified by the implementation that knows its cause.
/// The pipeline only asks whether starting again can help; the text and the chain of causes
/// are those of the wrapped error.
#[derive(Debug)]
pub struct Error {
    transient: bool,
    cause: Cause,
}

impl Error {
    /// Starting again can help: a lost connection, a server that is restarting.
    pub fn transient(cause: impl Into<Cause>) -> Self {
        Self {
            transient: true,
            cause: cause.into(),
        }
    }

    /// Starting again fails the same way: bad data, a missing or invalidated slot.
    pub fn fatal(cause: impl Into<Cause>) -> Self {
        Self {
            transient: false,
            cause: cause.into(),
        }
    }

    pub fn is_transient(&self) -> bool {
        self.transient
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.cause.fmt(f)
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.cause.source()
    }
}
