//! Flow-control windows and credit decisions (DESIGN.md section 8).
//!
//! Windows count DATA payload bytes on the wire, compressed or not
//! (W-FLOW-01). These types do the arithmetic and the checks; the driver
//! decides when to call them.

use std::time::Duration;

use crate::error::{Error, ErrorCode, Result};
use crate::frame::StreamId;
use crate::settings::MAX_WINDOW;

/// Validates a WINDOW_UPDATE increment: 0 is a `FLOW_CONTROL_ERROR`
/// (W-FLOW-02). The caller sets the scope: stream error for a stream window,
/// connection error for stream 0.
pub fn check_increment(increment: u32) -> std::result::Result<(), &'static str> {
    if increment == 0 {
        Err("WINDOW_UPDATE increment of 0")
    } else {
        Ok(())
    }
}

/// Credit the local side may still spend sending DATA.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SendWindow(i64);

impl SendWindow {
    /// A window starting at `initial` bytes.
    pub fn new(initial: u32) -> Self {
        Self(i64::from(initial))
    }

    /// Bytes that may be sent now.
    pub fn available(&self) -> u32 {
        u32::try_from(self.0.clamp(0, i64::from(MAX_WINDOW))).unwrap_or(0)
    }

    /// Spends `n` bytes. The caller never sends more than [`Self::available`].
    pub fn consume(&mut self, n: u32) {
        self.0 -= i64::from(n);
    }

    /// Adds credit from a WINDOW_UPDATE. Pushing the window above 2^31 - 1
    /// is an error (W-FLOW-02).
    pub fn grant(&mut self, increment: u32) -> std::result::Result<(), &'static str> {
        check_increment(increment)?;
        let next = self.0 + i64::from(increment);
        if next > i64::from(MAX_WINDOW) {
            return Err("window above 2^31 - 1");
        }
        self.0 = next;
        Ok(())
    }
}

/// The receiving side of a window: what the peer may still send, and how
/// much consumed credit is waiting to be returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecvWindow {
    capacity: u32,
    remaining: i64,
    pending: u32,
}

impl RecvWindow {
    /// A window the peer starts with `initial` bytes of credit for.
    pub fn new(initial: u32) -> Self {
        Self {
            capacity: initial,
            remaining: i64::from(initial),
            pending: 0,
        }
    }

    /// The window size the receiver aims to keep available.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Credit the peer holds right now.
    pub fn remaining(&self) -> u32 {
        u32::try_from(self.remaining.max(0)).unwrap_or(u32::MAX)
    }

    /// Credit released but not yet returned in a WINDOW_UPDATE.
    pub fn pending(&self) -> u32 {
        self.pending
    }

    /// Credit that is neither held by the peer nor waiting to be returned:
    /// bytes received and still buffered, unread.
    pub fn in_use(&self) -> u32 {
        let used = i64::from(self.capacity) - self.remaining - i64::from(self.pending);
        u32::try_from(used.max(0)).unwrap_or(u32::MAX)
    }

    /// Records `n` received bytes. More than the peer's credit is a
    /// `FLOW_CONTROL_ERROR` (W-FLOW-03).
    pub fn receive(&mut self, n: u32) -> std::result::Result<(), &'static str> {
        if i64::from(n) > self.remaining {
            return Err("DATA exceeds the flow-control window");
        }
        self.remaining -= i64::from(n);
        Ok(())
    }

    /// Releases `n` bytes the application consumed, or that were discarded
    /// (W-FLOW-04). They go out in a later WINDOW_UPDATE.
    pub fn release(&mut self, n: u32) {
        self.pending = self.pending.saturating_add(n);
    }

    /// Raises the capacity by `n`, to be granted in the next update. Used
    /// for the initial connection window and memory-budget growth.
    pub fn grow(&mut self, n: u32) {
        self.capacity = self.capacity.saturating_add(n);
        self.pending = self.pending.saturating_add(n);
    }

    /// The increment to send, if at least `threshold` bytes are pending
    /// (normally half the capacity, W-FLOW-05). Marks it as granted.
    pub fn take_update(&mut self, threshold: u32) -> Option<u32> {
        if self.pending == 0 || self.pending < threshold {
            return None;
        }
        let n = self.pending.min(MAX_WINDOW);
        self.pending -= n;
        self.remaining += i64::from(n);
        Some(n)
    }
}

/// A stream eligible for credit reclaim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReclaimCandidate {
    /// The stream.
    pub id: StreamId,
    /// Received bytes the application has not read.
    pub unread: u32,
    /// Time since the application last read from it.
    pub idle_for: Duration,
}

/// Credit reclaim (W-FLOW-06): when the peer's connection credit falls
/// below a quarter of the window, pick the stream holding the most unread
/// bytes among those not read for `reclaim_after`. The caller resets it with
/// `CANCEL` and refunds its credit, and repeats while still below a quarter.
pub fn pick_reclaim(
    conn: &RecvWindow,
    reclaim_after: Duration,
    candidates: impl IntoIterator<Item = ReclaimCandidate>,
) -> Option<StreamId> {
    let available = u64::from(conn.remaining()) + u64::from(conn.pending());
    if available * 4 >= u64::from(conn.capacity()) {
        return None;
    }
    candidates
        .into_iter()
        .filter(|c| c.unread > 0 && c.idle_for >= reclaim_after)
        .max_by_key(|c| (c.unread, std::cmp::Reverse(c.id)))
        .map(|c| c.id)
}

/// Maps a window failure to the error the protocol requires.
pub fn flow_error(stream: StreamId, reason: &'static str) -> Error {
    if stream.is_zero() {
        Error::connection(ErrorCode::FLOW_CONTROL_ERROR, reason)
    } else {
        Error::stream(stream, ErrorCode::FLOW_CONTROL_ERROR, reason)
    }
}

/// Convenience: `Result` of a window operation, with the protocol error.
pub fn checked(stream: StreamId, r: std::result::Result<(), &'static str>) -> Result<()> {
    r.map_err(|reason| flow_error(stream, reason))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn w_flow_02_increments() {
        let mut w = SendWindow::new(65_535);
        assert!(w.grant(0).is_err());
        assert!(w.grant(MAX_WINDOW).is_err(), "overflow");
        w.consume(65_535);
        assert_eq!(w.available(), 0);
        w.grant(10).unwrap();
        assert_eq!(w.available(), 10);
        let err = checked(StreamId::ZERO, Err("x")).unwrap_err();
        assert!(err.is_connection_error());
        let err = checked(StreamId::new(3).unwrap(), Err("x")).unwrap_err();
        assert!(!err.is_connection_error());
    }

    #[test]
    fn w_flow_03_overrun() {
        let mut w = RecvWindow::new(100);
        w.receive(60).unwrap();
        assert!(w.receive(41).is_err());
        w.receive(40).unwrap();
        assert_eq!(w.remaining(), 0);
        assert_eq!(w.in_use(), 100);
    }

    #[test]
    fn w_flow_05_updates_at_half_a_window() {
        let mut w = RecvWindow::new(100);
        w.receive(100).unwrap();
        w.release(40);
        assert_eq!(w.take_update(50), None);
        w.release(10);
        assert_eq!(w.take_update(50), Some(50));
        assert_eq!(w.remaining(), 50);
        assert_eq!(w.in_use(), 50);
    }

    #[test]
    fn w_flow_06_reclaim_picks_the_largest_idle_reader() {
        let mut conn = RecvWindow::new(1000);
        let id = |n| StreamId::new(n).unwrap();
        let c = |n, unread, secs| ReclaimCandidate {
            id: id(n),
            unread,
            idle_for: Duration::from_secs(secs),
        };
        conn.receive(700).unwrap();
        let after = Duration::from_secs(30);
        assert_eq!(
            pick_reclaim(&conn, after, [c(1, 700, 60)]),
            None,
            "still above a quarter"
        );
        conn.receive(100).unwrap();
        assert_eq!(
            pick_reclaim(&conn, after, [c(1, 300, 60), c(3, 500, 10), c(5, 200, 31)]),
            Some(id(1))
        );
        assert_eq!(
            pick_reclaim(&conn, after, [c(3, 500, 10)]),
            None,
            "not idle long enough"
        );
    }
}
