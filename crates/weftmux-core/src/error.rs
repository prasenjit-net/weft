//! Errors returned by the public API (DESIGN.md section 9).

use weftmux_proto::ErrorCode;

/// A boxed error from the application, such as a failing body.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Which timer fired.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeoutKind {
    /// Preface and SETTINGS did not arrive in time.
    Handshake,
    /// Nothing arrived after a keepalive PING.
    Ping,
    /// The transport accepted no bytes while data was waiting.
    Write,
    /// No stream slot freed up in time (reported as [`Error::Overloaded`]).
    Open,
    /// Streams were still open when the drain timeout ran out.
    Drain,
}

/// An error from a connection or one of its streams.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The transport failed.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    /// The peer broke the protocol; the connection was closed with this code.
    #[error("peer violated the protocol: {0:?}")]
    Protocol(ErrorCode),
    /// The stream was reset.
    #[error("stream reset: {code:?} (by peer: {by_peer})")]
    Reset {
        /// The code.
        code: ErrorCode,
        /// True if the peer sent the RST_STREAM.
        by_peer: bool,
    },
    /// The peer sent GOAWAY and did not process this stream.
    #[error("peer sent GOAWAY {code:?}, last stream {last_stream_id}")]
    GoAway {
        /// The highest stream of ours the peer processed.
        last_stream_id: u32,
        /// The GOAWAY code.
        code: ErrorCode,
    },
    /// The connection is closed.
    #[error("connection closed")]
    Closed {
        /// True if the request was never written, so it is safe to retry.
        retryable: bool,
    },
    /// A head or trailers exceeded the size limit.
    #[error("head or trailers too large")]
    HeadTooLarge,
    /// The message cannot be sent as it is.
    #[error("invalid message: {0}")]
    InvalidMessage(&'static str),
    /// A feature that is not supported here.
    #[error("unsupported: {0}")]
    Unsupported(&'static str),
    /// A timer fired.
    #[error("timeout: {0:?}")]
    Timeout(TimeoutKind),
    /// No stream slot: the pending queue was full, or `open_timeout` passed.
    #[error("no stream slot: pending queue full or open_timeout")]
    Overloaded,
    /// The application's own body failed, or did not match its Content-Length.
    #[error("body error: {0}")]
    Body(BoxError),
}

impl Error {
    /// True only if the peer cannot have acted on the request: refused
    /// streams, streams above a GOAWAY's `last_stream_id`, `Overloaded`, and
    /// requests whose head was never written.
    pub fn is_retryable(&self) -> bool {
        match self {
            Error::Reset { code, .. } => *code == ErrorCode::REFUSED_STREAM,
            Error::GoAway { .. } | Error::Overloaded => true,
            Error::Closed { retryable } => *retryable,
            _ => false,
        }
    }

    /// The protocol error code, if the error carries one.
    pub fn code(&self) -> Option<ErrorCode> {
        match self {
            Error::Protocol(code) | Error::Reset { code, .. } | Error::GoAway { code, .. } => {
                Some(*code)
            }
            _ => None,
        }
    }

    /// A copy of this error, for reporting one failure to several waiters.
    /// I/O and body errors are reduced to their message.
    pub(crate) fn duplicate(&self) -> Self {
        match self {
            Error::Io(e) => Error::Io(std::io::Error::new(e.kind(), e.to_string())),
            Error::Protocol(c) => Error::Protocol(*c),
            Error::Reset { code, by_peer } => Error::Reset {
                code: *code,
                by_peer: *by_peer,
            },
            Error::GoAway {
                last_stream_id,
                code,
            } => Error::GoAway {
                last_stream_id: *last_stream_id,
                code: *code,
            },
            Error::Closed { retryable } => Error::Closed {
                retryable: *retryable,
            },
            Error::HeadTooLarge => Error::HeadTooLarge,
            Error::InvalidMessage(m) => Error::InvalidMessage(m),
            Error::Unsupported(m) => Error::Unsupported(m),
            Error::Timeout(k) => Error::Timeout(*k),
            Error::Overloaded => Error::Overloaded,
            Error::Body(e) => Error::Body(e.to_string().into()),
        }
    }
}

/// The error from [`Handle::send_request`](crate::Handle::send_request).
///
/// When the error is retryable, it also hands back the request head, so the
/// caller can send the request again without having cloned it. The body
/// comes from [`Rewind::rewind`](crate::Rewind::rewind).
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct SendError {
    error: Error,
    head: Option<Box<http::request::Parts>>,
}

impl SendError {
    pub(crate) fn new(error: Error, head: Option<http::request::Parts>) -> Self {
        let head = if error.is_retryable() {
            head.map(Box::new)
        } else {
            None
        };
        Self { error, head }
    }

    /// The underlying error.
    pub fn error(&self) -> &Error {
        &self.error
    }

    /// Same as `error().is_retryable()`.
    pub fn is_retryable(&self) -> bool {
        self.error.is_retryable()
    }

    /// The request head; `Some` only when the error is retryable.
    pub fn into_head(self) -> Option<http::request::Parts> {
        self.head.map(|h| *h)
    }

    /// The underlying error, dropping the head.
    pub fn into_error(self) -> Error {
        self.error
    }
}

impl From<SendError> for Error {
    fn from(e: SendError) -> Self {
        e.error
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryability() {
        assert!(
            Error::Reset {
                code: ErrorCode::REFUSED_STREAM,
                by_peer: true
            }
            .is_retryable()
        );
        assert!(
            !Error::Reset {
                code: ErrorCode::CANCEL,
                by_peer: true
            }
            .is_retryable()
        );
        assert!(Error::Overloaded.is_retryable());
        assert!(Error::Closed { retryable: true }.is_retryable());
        assert!(!Error::Closed { retryable: false }.is_retryable());
        let parts = http::Request::new(()).into_parts().0;
        assert!(
            SendError::new(Error::HeadTooLarge, Some(parts))
                .into_head()
                .is_none()
        );
    }
}
