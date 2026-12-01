//! Stream identifiers and the per-half frame grammar (DESIGN.md section 5).

use crate::error::{Error, ErrorCode, Result};
use crate::frame::StreamId;
use crate::head::HeadKind;

/// Most informational heads a responder may send on one stream (W-STREAM-04).
pub const MAX_INFORMATIONAL: u8 = 16;

/// A connection retires once its next local ID passes this, well before IDs
/// run out (W-STREAM-02).
pub const RETIRE_AFTER: u32 = StreamId::MAX.get() - (1 << 24);

/// Which side of the connection this is. Servers open odd stream IDs,
/// clients even ones (W-STREAM-01).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Side {
    /// The side that accepted the transport (opens odd IDs).
    Server,
    /// The side that dialed (opens even IDs).
    Client,
}

/// Stream ID bookkeeping for one connection.
#[derive(Clone, Debug)]
pub struct StreamIds {
    side: Side,
    next_local: u32,
    last_peer: u32,
}

/// What an incoming frame's stream ID refers to, when the stream is not in
/// the caller's table of open streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unknown {
    /// A peer ID never used before; only request HEADERS may open it.
    PeerIdle,
    /// An ID that was used and has closed, or that the peer skipped. Frames
    /// for it are absorbed quietly (W-STREAM-05).
    Closed,
    /// A local ID never used; any frame for it is a connection error.
    LocalIdle,
}

impl StreamIds {
    /// IDs for `side`, starting at the first legal ID.
    pub fn new(side: Side) -> Self {
        Self::starting_at(side, if side == Side::Server { 1 } else { 2 })
    }

    /// IDs starting at `first` (tests use a value near 2^31 to exercise
    /// retirement). `first` is adjusted to the side's parity.
    pub fn starting_at(side: Side, first: u32) -> Self {
        let odd = side == Side::Server;
        let first = first.max(1);
        let first = if (first % 2 == 1) == odd {
            first
        } else {
            first + 1
        };
        Self {
            side,
            next_local: first,
            last_peer: 0,
        }
    }

    /// This side.
    pub fn side(&self) -> Side {
        self.side
    }

    /// True if `id` has this side's parity.
    pub fn is_local(&self, id: StreamId) -> bool {
        !id.is_zero() && (id.get() % 2 == 1) == (self.side == Side::Server)
    }

    /// Assigns the next local ID, at the moment its HEADERS frame is written
    /// (W-STREAM-01). `None` once IDs have run out.
    pub fn next_local(&mut self) -> Option<StreamId> {
        let id = StreamId::new(self.next_local)?;
        self.next_local = self.next_local.saturating_add(2);
        Some(id)
    }

    /// The ID the next local stream would get, without assigning it.
    pub fn peek_local(&self) -> u32 {
        self.next_local
    }

    /// True once the connection should retire (W-STREAM-02).
    pub fn should_retire(&self) -> bool {
        self.next_local > RETIRE_AFTER
    }

    /// The highest peer-initiated stream seen, for GOAWAY.
    pub fn last_peer(&self) -> StreamId {
        StreamId::from_wire(self.last_peer)
    }

    /// Opens a peer stream for request HEADERS. Its ID must have the peer's
    /// parity and be higher than every earlier one (W-STREAM-03).
    pub fn open_peer(&mut self, id: StreamId) -> Result<()> {
        if self.is_local(id) || id.is_zero() {
            return Err(Error::connection(
                ErrorCode::PROTOCOL_ERROR,
                "request on a stream ID of the wrong parity",
            ));
        }
        if id.get() <= self.last_peer {
            return Err(Error::connection(
                ErrorCode::PROTOCOL_ERROR,
                "stream ID not higher than the last one",
            ));
        }
        self.last_peer = id.get();
        Ok(())
    }

    /// Classifies an ID that is not in the table of open streams.
    pub fn classify(&self, id: StreamId) -> Unknown {
        if self.is_local(id) {
            if id.get() < self.next_local {
                Unknown::Closed
            } else {
                Unknown::LocalIdle
            }
        } else if id.get() <= self.last_peer {
            Unknown::Closed
        } else {
            Unknown::PeerIdle
        }
    }
}

/// One frame of a half, as the grammar sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HalfFrame {
    /// HEADERS of this kind.
    Headers {
        /// The head's kind.
        kind: HeadKind,
        /// `END_STREAM` set.
        end_stream: bool,
    },
    /// DATA.
    Data {
        /// `END_STREAM` set.
        end_stream: bool,
    },
    /// TRAILERS.
    Trailers {
        /// `END_STREAM` set.
        end_stream: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Head,
    Body,
    Ended,
}

/// The frame grammar of one half of a stream (W-STREAM-04):
///
/// - initiator: `HEADERS(request) DATA* TRAILERS?`
/// - responder: `HEADERS(informational)* HEADERS(response) DATA* TRAILERS?`
/// - after a tunnel is accepted: `DATA*`, with no trailers.
///
/// A frame out of sequence is a stream error (`PROTOCOL_ERROR`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Half {
    responder: bool,
    phase: Phase,
    informational: u8,
    tunnel: bool,
}

fn out_of_sequence(reason: &'static str) -> Error {
    Error::current_stream(ErrorCode::PROTOCOL_ERROR, reason)
}

impl Half {
    /// The initiator's half (the request).
    pub fn initiator() -> Self {
        Self {
            responder: false,
            phase: Phase::Head,
            informational: 0,
            tunnel: false,
        }
    }

    /// The responder's half (the response).
    pub fn responder() -> Self {
        Self {
            responder: true,
            phase: Phase::Head,
            informational: 0,
            tunnel: false,
        }
    }

    /// True once the half has ended.
    pub fn is_ended(&self) -> bool {
        self.phase == Phase::Ended
    }

    /// True once the head (final head, for a responder) has been seen.
    pub fn has_head(&self) -> bool {
        self.phase != Phase::Head
    }

    /// Switches to tunnel mode: only DATA follows, and no trailers.
    pub fn set_tunnel(&mut self) {
        self.tunnel = true;
    }

    /// Advances the grammar, or fails if the frame is out of sequence.
    pub fn on_frame(&mut self, frame: HalfFrame) -> Result<()> {
        let end = match (self.phase, frame) {
            (Phase::Ended, _) => {
                return Err(Error::current_stream(
                    ErrorCode::STREAM_CLOSED,
                    "frame after the half ended",
                ));
            }
            (
                Phase::Head,
                HalfFrame::Headers {
                    kind: HeadKind::Request,
                    end_stream,
                },
            ) if !self.responder => end_stream,
            (
                Phase::Head,
                HalfFrame::Headers {
                    kind: HeadKind::Informational,
                    end_stream,
                },
            ) if self.responder => {
                if end_stream {
                    return Err(out_of_sequence("informational head with END_STREAM"));
                }
                self.informational += 1;
                if self.informational > MAX_INFORMATIONAL {
                    return Err(Error::current_stream(
                        ErrorCode::ENHANCE_YOUR_CALM,
                        "too many informational heads",
                    ));
                }
                return Ok(());
            }
            (
                Phase::Head,
                HalfFrame::Headers {
                    kind: HeadKind::Response,
                    end_stream,
                },
            ) if self.responder => end_stream,
            (Phase::Head, _) => return Err(out_of_sequence("frame before the head")),
            (Phase::Body, HalfFrame::Data { end_stream }) => end_stream,
            (Phase::Body, HalfFrame::Trailers { end_stream }) => {
                if self.tunnel {
                    return Err(out_of_sequence("trailers on a tunnel"));
                }
                if !end_stream {
                    return Err(out_of_sequence("TRAILERS without END_STREAM"));
                }
                true
            }
            (Phase::Body, HalfFrame::Headers { .. }) => return Err(out_of_sequence("second head")),
        };
        self.phase = if end { Phase::Ended } else { Phase::Body };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u32) -> StreamId {
        StreamId::new(n).unwrap()
    }

    #[test]
    fn w_stream_01_parity_and_order() {
        let mut server = StreamIds::new(Side::Server);
        assert_eq!(server.next_local(), Some(id(1)));
        assert_eq!(server.next_local(), Some(id(3)));
        assert!(server.open_peer(id(3)).is_err(), "server's own parity");
        server.open_peer(id(4)).unwrap();
        assert!(server.open_peer(id(2)).is_err(), "lower than last");
        assert!(server.open_peer(id(4)).is_err(), "reused");
        assert_eq!(
            server.classify(id(2)),
            Unknown::Closed,
            "skipped IDs are closed"
        );
        assert_eq!(server.classify(id(6)), Unknown::PeerIdle);
        assert_eq!(server.classify(id(5)), Unknown::LocalIdle);
        assert_eq!(server.classify(id(1)), Unknown::Closed);
    }

    #[test]
    fn w_stream_02_retirement() {
        let mut ids = StreamIds::starting_at(Side::Client, RETIRE_AFTER - 2);
        assert!(!ids.should_retire());
        ids.next_local();
        ids.next_local();
        assert!(ids.should_retire());
        let mut last = StreamIds::starting_at(Side::Server, StreamId::MAX.get());
        assert_eq!(last.next_local(), Some(StreamId::MAX));
        assert_eq!(last.next_local(), None);
    }

    #[test]
    fn w_stream_04_responder_grammar() {
        use HalfFrame::*;
        let mut h = Half::responder();
        assert!(h.clone().on_frame(Data { end_stream: false }).is_err());
        h.on_frame(Headers {
            kind: HeadKind::Informational,
            end_stream: false,
        })
        .unwrap();
        h.on_frame(Headers {
            kind: HeadKind::Response,
            end_stream: false,
        })
        .unwrap();
        h.on_frame(Data { end_stream: false }).unwrap();
        assert!(
            h.clone()
                .on_frame(Headers {
                    kind: HeadKind::Response,
                    end_stream: false
                })
                .is_err()
        );
        assert!(h.clone().on_frame(Trailers { end_stream: false }).is_err());
        h.on_frame(Trailers { end_stream: true }).unwrap();
        assert!(h.is_ended());
        assert_eq!(
            h.on_frame(Data { end_stream: true }).unwrap_err().code,
            ErrorCode::STREAM_CLOSED
        );

        let mut many = Half::responder();
        for _ in 0..MAX_INFORMATIONAL {
            many.on_frame(Headers {
                kind: HeadKind::Informational,
                end_stream: false,
            })
            .unwrap();
        }
        let err = many
            .on_frame(Headers {
                kind: HeadKind::Informational,
                end_stream: false,
            })
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ENHANCE_YOUR_CALM);
    }

    #[test]
    fn w_stream_04_initiator_grammar() {
        use HalfFrame::*;
        let mut h = Half::initiator();
        assert!(
            h.clone()
                .on_frame(Headers {
                    kind: HeadKind::Response,
                    end_stream: false
                })
                .is_err()
        );
        h.on_frame(Headers {
            kind: HeadKind::Request,
            end_stream: true,
        })
        .unwrap();
        assert!(h.is_ended());
        let mut t = Half::initiator();
        t.on_frame(Headers {
            kind: HeadKind::Request,
            end_stream: false,
        })
        .unwrap();
        t.set_tunnel();
        t.on_frame(Data { end_stream: false }).unwrap();
        assert!(t.on_frame(Trailers { end_stream: true }).is_err());
    }
}
