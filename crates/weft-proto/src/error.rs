//! Error codes (DESIGN.md section 5) and the error type every codec returns.

use std::fmt;

use crate::frame::StreamId;

/// A WEFT/1 error code, as carried in RST_STREAM and GOAWAY.
///
/// Codes the receiver does not know are kept as their raw value; they are
/// treated like `INTERNAL_ERROR` by callers but never rejected (W-ERR-02).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ErrorCode(pub u32);

impl ErrorCode {
    /// Graceful close; on RST_STREAM after a complete response, "stop sending".
    pub const NO_ERROR: Self = Self(0);
    /// The peer broke a rule of the specification.
    pub const PROTOCOL_ERROR: Self = Self(1);
    /// Local failure, not the peer's fault.
    pub const INTERNAL_ERROR: Self = Self(2);
    /// The peer sent more than its window allowed.
    pub const FLOW_CONTROL_ERROR: Self = Self(3);
    /// Frame received on a half the peer had already ended.
    pub const STREAM_CLOSED: Self = Self(4);
    /// Frame too large, or the wrong size for its type.
    pub const FRAME_SIZE_ERROR: Self = Self(5);
    /// The stream was not processed; safe to retry.
    pub const REFUSED_STREAM: Self = Self(6);
    /// The result is no longer wanted.
    pub const CANCEL: Self = Self(7);
    /// HPACK or body-codec failure.
    pub const COMPRESSION_ERROR: Self = Self(8);
    /// Decoded header list or trailers exceed the limit.
    pub const HEAD_TOO_LARGE: Self = Self(9);
    /// The peer hit a rate or abuse limit.
    pub const ENHANCE_YOUR_CALM: Self = Self(10);
    /// An Upgrade or CONNECT tunnel failed.
    pub const TUNNEL_ERROR: Self = Self(11);
    /// A feature that was not negotiated.
    pub const UNSUPPORTED: Self = Self(12);
    /// A cluster node refused a client.
    pub const ADMISSION_FAILED: Self = Self(13);
    /// A newer session with the same client ID replaced this one.
    pub const SESSION_DISPLACED: Self = Self(14);

    /// The code's name from the specification, or `None` for an unknown code.
    pub fn name(self) -> Option<&'static str> {
        Some(match self.0 {
            0 => "NO_ERROR",
            1 => "PROTOCOL_ERROR",
            2 => "INTERNAL_ERROR",
            3 => "FLOW_CONTROL_ERROR",
            4 => "STREAM_CLOSED",
            5 => "FRAME_SIZE_ERROR",
            6 => "REFUSED_STREAM",
            7 => "CANCEL",
            8 => "COMPRESSION_ERROR",
            9 => "HEAD_TOO_LARGE",
            10 => "ENHANCE_YOUR_CALM",
            11 => "TUNNEL_ERROR",
            12 => "UNSUPPORTED",
            13 => "ADMISSION_FAILED",
            14 => "SESSION_DISPLACED",
            _ => return None,
        })
    }
}

impl fmt::Debug for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            Some(name) => f.write_str(name),
            None => write!(f, "UNKNOWN({})", self.0),
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl From<u32> for ErrorCode {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

/// Whether an error ends the whole connection or only one stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    /// GOAWAY with the code, then close (DESIGN.md section 3, "Errors").
    Connection,
    /// RST_STREAM on this stream only.
    Stream(StreamId),
    /// A stream-level failure detected before the stream ID is known to the
    /// caller, for example while validating a head. The caller resets the
    /// stream it was processing.
    CurrentStream,
}

/// An error from a codec in this crate.
///
/// Carries the code to send, its scope, and a static reason for logs. The
/// reason is never derived from peer bytes, so it is always safe to log.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{code} ({scope:?}): {reason}")]
pub struct Error {
    /// The code to put on the wire.
    pub code: ErrorCode,
    /// Connection or stream.
    pub scope: Scope,
    /// Human-readable reason; static text only.
    pub reason: &'static str,
}

impl Error {
    /// A connection error.
    pub const fn connection(code: ErrorCode, reason: &'static str) -> Self {
        Self {
            code,
            scope: Scope::Connection,
            reason,
        }
    }

    /// A stream error on a known stream.
    pub const fn stream(id: StreamId, code: ErrorCode, reason: &'static str) -> Self {
        Self {
            code,
            scope: Scope::Stream(id),
            reason,
        }
    }

    /// A stream error on whichever stream the caller is processing.
    pub const fn current_stream(code: ErrorCode, reason: &'static str) -> Self {
        Self {
            code,
            scope: Scope::CurrentStream,
            reason,
        }
    }

    /// True if this error ends the connection.
    pub fn is_connection_error(&self) -> bool {
        matches!(self.scope, Scope::Connection)
    }

    /// Attaches a stream ID to a [`Scope::CurrentStream`] error.
    #[must_use]
    pub fn on_stream(mut self, id: StreamId) -> Self {
        if matches!(self.scope, Scope::CurrentStream) {
            self.scope = Scope::Stream(id);
        }
        self
    }
}

/// Result alias for this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn w_err_01_names_match_the_table() {
        for (code, name) in [
            (0, "NO_ERROR"),
            (6, "REFUSED_STREAM"),
            (13, "ADMISSION_FAILED"),
            (14, "SESSION_DISPLACED"),
        ] {
            assert_eq!(ErrorCode(code).name(), Some(name));
        }
    }

    #[test]
    fn w_err_02_unknown_codes_are_kept() {
        let code = ErrorCode::from(0xdead_beef);
        assert_eq!(code.name(), None);
        assert_eq!(code.0, 0xdead_beef);
        assert_eq!(format!("{code}"), "UNKNOWN(3735928559)");
    }
}
