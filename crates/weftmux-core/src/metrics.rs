//! Metrics callbacks (DESIGN.md section 10, "Observability").
//!
//! Implement [`Observer`] to bridge to Prometheus or any other system; every
//! method has a no-op default, so an implementation picks what it needs.
//! Callbacks run on the connection's driver task and must be cheap.

use std::time::Duration;

use weftmux_proto::ErrorCode;

/// How a stream ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamOutcome {
    /// Both halves ended normally.
    Complete,
    /// Reset by this side.
    ResetLocally(ErrorCode),
    /// Reset by the peer.
    ResetByPeer(ErrorCode),
    /// Refused before the application saw it.
    Refused,
    /// The connection ended first.
    ConnectionClosed,
}

/// Connection and stream events.
#[allow(unused_variables)]
pub trait Observer: Send + Sync + 'static {
    /// A frame was written.
    fn frame_sent(&self, frame_type: u8, payload_len: usize) {}
    /// A frame was read.
    fn frame_received(&self, frame_type: u8, payload_len: usize) {}
    /// A stream opened; `local` if this side opened it.
    fn stream_opened(&self, local: bool) {}
    /// A stream ended.
    fn stream_closed(&self, outcome: StreamOutcome) {}
    /// GOAWAY sent or received.
    fn goaway(&self, code: ErrorCode, by_peer: bool) {}
    /// A keepalive PING's round trip.
    fn ping_rtt(&self, rtt: Duration) {}
    /// Credit reclaim reset a stream holding `bytes` unread.
    fn credit_reclaimed(&self, bytes: u32) {}
    /// Bytes discarded and refunded (closed, reset, or refused streams).
    fn data_discarded(&self, bytes: u32) {}
    /// A stream waited `waited` for flow-control credit.
    fn credit_blocked(&self, waited: Duration) {}
    /// A local request found no stream slot.
    fn overloaded(&self) {}
    /// The connection began draining (either side started shutdown).
    fn draining(&self) {}
}

/// The default observer, which ignores everything.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopObserver;

impl Observer for NoopObserver {}
