//! Frame header, frame types, and the incremental frame codec (DESIGN.md section 4).
//!
//! The decoder checks everything that can be checked from one frame alone:
//! sizes, which stream IDs a type may use, and payload structure. Rules that
//! need connection or stream state (stream ID order, half grammars, windows)
//! belong to the state machine.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::admission::{Hello, Placement};
use crate::error::{Error, ErrorCode, Result};
use crate::settings::Settings;

/// The connection preface each peer writes first: `WEFT/1\r\n` (W-CONN-01).
pub const PREFACE: [u8; 8] = *b"WEFT/1\r\n";

/// Length of the frame header.
pub const HEADER_LEN: usize = 9;

/// The largest payload the 24-bit length field can express.
pub const MAX_PAYLOAD_LEN: u32 = 0x00ff_ffff;

/// Length of the HEADERS payload prefix (`kind`, `http_version`, `body_codec`, reserved).
pub const HEADERS_PREFIX_LEN: usize = 4;

/// A 31-bit stream identifier. 0 is the connection itself.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId(u32);

impl StreamId {
    /// The connection (stream 0).
    pub const ZERO: Self = Self(0);
    /// The largest stream ID, 2^31 - 1. Also the GOAWAY "notice" value.
    pub const MAX: Self = Self(0x7fff_ffff);

    /// A stream ID, or `None` if `id` does not fit in 31 bits.
    pub const fn new(id: u32) -> Option<Self> {
        if id <= Self::MAX.0 {
            Some(Self(id))
        } else {
            None
        }
    }

    /// A stream ID from 32 bits on the wire, ignoring the reserved bit.
    pub const fn from_wire(raw: u32) -> Self {
        Self(raw & Self::MAX.0)
    }

    /// The numeric value.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// True for stream 0.
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// True for odd IDs, which the server side opens (W-STREAM-01).
    pub const fn is_server_initiated(self) -> bool {
        !self.0.is_multiple_of(2)
    }

    /// True for even, non-zero IDs, which the client side opens.
    pub const fn is_client_initiated(self) -> bool {
        self.0 != 0 && self.0.is_multiple_of(2)
    }
}

impl std::fmt::Display for StreamId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Frame type codes.
#[allow(missing_docs)]
pub mod kind {
    pub const DATA: u8 = 0x0;
    pub const HEADERS: u8 = 0x1;
    pub const TRAILERS: u8 = 0x2;
    pub const RST_STREAM: u8 = 0x3;
    pub const SETTINGS: u8 = 0x4;
    pub const PING: u8 = 0x5;
    pub const GOAWAY: u8 = 0x6;
    pub const WINDOW_UPDATE: u8 = 0x7;
    pub const HELLO: u8 = 0x8;
    pub const PLACEMENT: u8 = 0x9;
}

/// Frame flag bits. Unknown flags are ignored on receipt (W-FRAME-02).
pub mod flags {
    /// DATA, HEADERS, TRAILERS: last frame of the half.
    pub const END_STREAM: u8 = 0x1;
    /// HEADERS: the stream is an Upgrade or CONNECT tunnel.
    pub const TUNNEL: u8 = 0x2;
    /// PING: this is the echo.
    pub const ACK: u8 = 0x1;
    /// PLACEMENT: the connection carrying the frame is temporary.
    pub const RELEASE: u8 = 0x1;
}

/// The 9-byte frame header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    /// Payload length, not counting the header.
    pub length: u32,
    /// Frame type code.
    pub frame_type: u8,
    /// Flag bits.
    pub flags: u8,
    /// Stream ID; the reserved bit is already cleared.
    pub stream: StreamId,
}

impl FrameHeader {
    /// Parses the header from its 9 bytes.
    pub fn parse(bytes: [u8; HEADER_LEN]) -> Self {
        let [l0, l1, l2, frame_type, flags, s0, s1, s2, s3] = bytes;
        Self {
            length: u32::from_be_bytes([0, l0, l1, l2]),
            frame_type,
            flags,
            stream: StreamId::from_wire(u32::from_be_bytes([s0, s1, s2, s3])),
        }
    }

    /// Writes the header. The reserved bit is always sent as 0.
    pub fn encode(&self, dst: &mut BytesMut) -> Result<()> {
        if self.length > MAX_PAYLOAD_LEN {
            return Err(Error::connection(
                ErrorCode::INTERNAL_ERROR,
                "frame payload too long to encode",
            ));
        }
        let [_, l0, l1, l2] = self.length.to_be_bytes();
        dst.reserve(HEADER_LEN);
        dst.put_slice(&[l0, l1, l2, self.frame_type, self.flags]);
        dst.put_u32(self.stream.get());
        Ok(())
    }
}

/// The 4-byte HEADERS prefix, exactly as received. [`crate::head`] gives the
/// fields meaning; values it does not accept are stream errors, not
/// connection errors, so they are not rejected here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HeadersPrefix {
    /// 0 request, 1 informational, 2 final response.
    pub kind: u8,
    /// 0 unknown, 1 HTTP/1.0, 2 HTTP/1.1, 3 HTTP/2, 4 HTTP/3.
    pub http_version: u8,
    /// 0 none, 1 zstd.
    pub body_codec: u8,
}

/// One frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    /// A slice of a half's body byte stream.
    Data {
        /// Stream.
        stream: StreamId,
        /// Last frame of the half.
        end_stream: bool,
        /// Bytes on the wire, compressed or not; flow control counts these.
        payload: Bytes,
    },
    /// A request, informational, or response head.
    Headers {
        /// Stream.
        stream: StreamId,
        /// The half has no body.
        end_stream: bool,
        /// Upgrade or CONNECT tunnel.
        tunnel: bool,
        /// The 4-byte prefix.
        prefix: HeadersPrefix,
        /// The HPACK block.
        block: Bytes,
    },
    /// Trailers; `END_STREAM` must be set (checked by the stream layer).
    Trailers {
        /// Stream.
        stream: StreamId,
        /// Whether `END_STREAM` was set.
        end_stream: bool,
        /// The HPACK block.
        block: Bytes,
    },
    /// Abort one stream.
    RstStream {
        /// Stream.
        stream: StreamId,
        /// Reason.
        code: ErrorCode,
    },
    /// This side's settings.
    Settings(Settings),
    /// Liveness check, or its echo.
    Ping {
        /// This is the echo.
        ack: bool,
        /// Opaque bytes, echoed back.
        payload: [u8; 8],
    },
    /// Graceful or error shutdown.
    GoAway {
        /// Highest peer-initiated stream processed, or 2^31 - 1 for a notice.
        last_stream_id: StreamId,
        /// Reason.
        code: ErrorCode,
        /// Opaque debug bytes. Log only escaped and truncated.
        debug: Bytes,
    },
    /// Flow-control credit.
    WindowUpdate {
        /// Stream, or 0 for the connection window.
        stream: StreamId,
        /// Credit added. 0 is checked by the flow-control layer, because its
        /// scope depends on the stream.
        increment: u32,
    },
    /// Cluster admission request (client to node).
    Hello(Hello),
    /// Cluster placement (node to client).
    Placement {
        /// The carrying connection is temporary.
        release: bool,
        /// Nodes and join token.
        placement: Placement,
    },
    /// A frame of an unknown type. Its payload is skipped as it arrives,
    /// without being buffered (W-FRAME-04).
    Unknown {
        /// Type code.
        frame_type: u8,
        /// Flag bits.
        flags: u8,
        /// Stream.
        stream: StreamId,
        /// Payload length being skipped.
        length: u32,
    },
}

impl Frame {
    /// The frame's stream ID.
    pub fn stream(&self) -> StreamId {
        match self {
            Frame::Data { stream, .. }
            | Frame::Headers { stream, .. }
            | Frame::Trailers { stream, .. }
            | Frame::RstStream { stream, .. }
            | Frame::WindowUpdate { stream, .. }
            | Frame::Unknown { stream, .. } => *stream,
            Frame::Settings(_)
            | Frame::Ping { .. }
            | Frame::GoAway { .. }
            | Frame::Hello(_)
            | Frame::Placement { .. } => StreamId::ZERO,
        }
    }

    /// Writes the frame. Fails only if the payload exceeds 2^24 - 1 bytes;
    /// callers keep frames within the peer's `MAX_FRAME_SIZE` themselves.
    pub fn encode(&self, dst: &mut BytesMut) -> Result<()> {
        let flag = |set: bool, bit: u8| if set { bit } else { 0 };
        match self {
            Frame::Data {
                stream,
                end_stream,
                payload,
            } => {
                header(
                    dst,
                    payload.len(),
                    kind::DATA,
                    flag(*end_stream, flags::END_STREAM),
                    *stream,
                )?;
                dst.put_slice(payload);
            }
            Frame::Headers {
                stream,
                end_stream,
                tunnel,
                prefix,
                block,
            } => {
                let f = flag(*end_stream, flags::END_STREAM) | flag(*tunnel, flags::TUNNEL);
                header(
                    dst,
                    HEADERS_PREFIX_LEN + block.len(),
                    kind::HEADERS,
                    f,
                    *stream,
                )?;
                dst.put_slice(&[prefix.kind, prefix.http_version, prefix.body_codec, 0]);
                dst.put_slice(block);
            }
            Frame::Trailers {
                stream,
                end_stream,
                block,
            } => {
                header(
                    dst,
                    block.len(),
                    kind::TRAILERS,
                    flag(*end_stream, flags::END_STREAM),
                    *stream,
                )?;
                dst.put_slice(block);
            }
            Frame::RstStream { stream, code } => {
                header(dst, 4, kind::RST_STREAM, 0, *stream)?;
                dst.put_u32(code.0);
            }
            Frame::Settings(settings) => {
                header(
                    dst,
                    settings.encoded_len(),
                    kind::SETTINGS,
                    0,
                    StreamId::ZERO,
                )?;
                settings.encode(dst);
            }
            Frame::Ping { ack, payload } => {
                header(dst, 8, kind::PING, flag(*ack, flags::ACK), StreamId::ZERO)?;
                dst.put_slice(payload);
            }
            Frame::GoAway {
                last_stream_id,
                code,
                debug,
            } => {
                header(dst, 8 + debug.len(), kind::GOAWAY, 0, StreamId::ZERO)?;
                dst.put_u32(last_stream_id.get());
                dst.put_u32(code.0);
                dst.put_slice(debug);
            }
            Frame::WindowUpdate { stream, increment } => {
                header(dst, 4, kind::WINDOW_UPDATE, 0, *stream)?;
                dst.put_u32(increment & StreamId::MAX.get());
            }
            Frame::Hello(hello) => {
                header(dst, hello.encoded_len(), kind::HELLO, 0, StreamId::ZERO)?;
                hello.encode(dst);
            }
            Frame::Placement { release, placement } => {
                let len = placement.encoded_len();
                header(
                    dst,
                    len,
                    kind::PLACEMENT,
                    flag(*release, flags::RELEASE),
                    StreamId::ZERO,
                )?;
                placement.encode(dst);
            }
            Frame::Unknown {
                frame_type,
                flags,
                stream,
                length,
            } => {
                FrameHeader {
                    length: *length,
                    frame_type: *frame_type,
                    flags: *flags,
                    stream: *stream,
                }
                .encode(dst)?;
                dst.put_bytes(0, *length as usize);
            }
        }
        Ok(())
    }
}

fn header(
    dst: &mut BytesMut,
    len: usize,
    frame_type: u8,
    flags: u8,
    stream: StreamId,
) -> Result<()> {
    let length = u32::try_from(len).map_err(|_| {
        Error::connection(
            ErrorCode::INTERNAL_ERROR,
            "frame payload too long to encode",
        )
    })?;
    dst.reserve(HEADER_LEN + len);
    FrameHeader {
        length,
        frame_type,
        flags,
        stream,
    }
    .encode(dst)
}

/// Checks the connection preface (W-CONN-01).
///
/// Returns `Ok(true)` and consumes the 8 bytes once they have all arrived,
/// `Ok(false)` while more bytes are needed. Any mismatch is an error, and the
/// caller closes the transport without sending a frame.
pub fn read_preface(buf: &mut BytesMut) -> Result<bool> {
    let n = buf.len().min(PREFACE.len());
    if buf.get(..n) != PREFACE.get(..n) {
        return Err(Error::connection(
            ErrorCode::PROTOCOL_ERROR,
            "bad connection preface",
        ));
    }
    if n < PREFACE.len() {
        return Ok(false);
    }
    buf.advance(PREFACE.len());
    Ok(true)
}

/// Incremental frame decoder.
///
/// Feed it whatever bytes have arrived; it returns complete frames and leaves
/// partial ones in the buffer. It never panics, whatever the input.
#[derive(Debug)]
pub struct Decoder {
    max_frame_size: u32,
    skip: usize,
}

impl Decoder {
    /// A decoder enforcing this side's `MAX_FRAME_SIZE`.
    pub fn new(max_frame_size: u32) -> Self {
        Self {
            max_frame_size,
            skip: 0,
        }
    }

    /// Bytes of an unknown frame's payload still to be skipped.
    pub fn skipping(&self) -> usize {
        self.skip
    }

    /// Decodes the next frame, if a whole one is buffered.
    ///
    /// Returns `Ok(None)` when more input is needed. Errors are connection
    /// errors; after one, the caller sends GOAWAY and stops decoding.
    pub fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Frame>> {
        if self.skip > 0 {
            let n = self.skip.min(buf.len());
            buf.advance(n);
            self.skip -= n;
            if self.skip > 0 {
                return Ok(None);
            }
        }
        let Some(head) = buf
            .get(..HEADER_LEN)
            .and_then(|h| <[u8; HEADER_LEN]>::try_from(h).ok())
        else {
            return Ok(None);
        };
        let head = FrameHeader::parse(head);
        if head.length > self.max_frame_size {
            return Err(Error::connection(
                ErrorCode::FRAME_SIZE_ERROR,
                "frame larger than MAX_FRAME_SIZE",
            ));
        }
        let len = head.length as usize;
        if head.frame_type > kind::PLACEMENT {
            buf.advance(HEADER_LEN);
            self.skip = len;
            let skipped = self.skip.min(buf.len());
            buf.advance(skipped);
            self.skip -= skipped;
            return Ok(Some(Frame::Unknown {
                frame_type: head.frame_type,
                flags: head.flags,
                stream: head.stream,
                length: head.length,
            }));
        }
        check_stream(&head)?;
        check_length(&head)?;
        if buf.len() < HEADER_LEN + len {
            buf.reserve(HEADER_LEN + len - buf.len());
            return Ok(None);
        }
        buf.advance(HEADER_LEN);
        let payload = buf.split_to(len).freeze();
        parse_payload(head, payload).map(Some)
    }
}

/// Which stream IDs each type may use (W-FRAME-05).
fn check_stream(head: &FrameHeader) -> Result<()> {
    let ok = match head.frame_type {
        kind::SETTINGS | kind::PING | kind::GOAWAY | kind::HELLO | kind::PLACEMENT => {
            head.stream.is_zero()
        }
        kind::DATA | kind::HEADERS | kind::TRAILERS | kind::RST_STREAM => !head.stream.is_zero(),
        _ => true,
    };
    if ok {
        Ok(())
    } else {
        Err(Error::connection(
            ErrorCode::PROTOCOL_ERROR,
            "frame type not allowed on this stream ID",
        ))
    }
}

/// Fixed and minimum payload lengths per type (W-FRAME-03).
fn check_length(head: &FrameHeader) -> Result<()> {
    let len = head.length;
    let ok = match head.frame_type {
        kind::PING => len == 8,
        kind::RST_STREAM | kind::WINDOW_UPDATE => len == 4,
        kind::GOAWAY => len >= 8,
        kind::HEADERS => len >= HEADERS_PREFIX_LEN as u32,
        kind::SETTINGS => len.is_multiple_of(6),
        _ => true,
    };
    if ok {
        Ok(())
    } else {
        Err(Error::connection(
            ErrorCode::FRAME_SIZE_ERROR,
            "wrong payload length for frame type",
        ))
    }
}

fn parse_payload(head: FrameHeader, mut payload: Bytes) -> Result<Frame> {
    let has = |bit: u8| head.flags & bit != 0;
    let stream = head.stream;
    Ok(match head.frame_type {
        kind::DATA => Frame::Data {
            stream,
            end_stream: has(flags::END_STREAM),
            payload,
        },
        kind::HEADERS => {
            let prefix = HeadersPrefix {
                kind: payload.get_u8(),
                http_version: payload.get_u8(),
                body_codec: payload.get_u8(),
            };
            payload.advance(1);
            Frame::Headers {
                stream,
                end_stream: has(flags::END_STREAM),
                tunnel: has(flags::TUNNEL),
                prefix,
                block: payload,
            }
        }
        kind::TRAILERS => Frame::Trailers {
            stream,
            end_stream: has(flags::END_STREAM),
            block: payload,
        },
        kind::RST_STREAM => Frame::RstStream {
            stream,
            code: ErrorCode(payload.get_u32()),
        },
        kind::SETTINGS => Frame::Settings(Settings::decode(&payload)?),
        kind::PING => {
            let mut data = [0u8; 8];
            payload.copy_to_slice(&mut data);
            Frame::Ping {
                ack: has(flags::ACK),
                payload: data,
            }
        }
        kind::GOAWAY => Frame::GoAway {
            last_stream_id: StreamId::from_wire(payload.get_u32()),
            code: ErrorCode(payload.get_u32()),
            debug: payload,
        },
        kind::WINDOW_UPDATE => Frame::WindowUpdate {
            stream,
            increment: payload.get_u32() & StreamId::MAX.get(),
        },
        kind::HELLO => Frame::Hello(Hello::decode(payload)?),
        _ => Frame::Placement {
            release: has(flags::RELEASE),
            placement: Placement::decode(payload)?,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_all(bytes: &[u8]) -> Result<Vec<Frame>> {
        let mut buf = BytesMut::from(bytes);
        let mut dec = Decoder::new(16_384);
        let mut out = Vec::new();
        while let Some(frame) = dec.decode(&mut buf)? {
            out.push(frame);
        }
        Ok(out)
    }

    #[test]
    fn w_conn_01_preface() {
        let mut buf = BytesMut::from(&b"WEFT/"[..]);
        assert!(!read_preface(&mut buf).unwrap());
        buf.extend_from_slice(b"1\r\nX");
        assert!(read_preface(&mut buf).unwrap());
        assert_eq!(&buf[..], b"X");
        let mut bad = BytesMut::from(&b"PRI * HTTP/2.0"[..]);
        assert!(read_preface(&mut bad).is_err());
    }

    #[test]
    fn w_frame_01_oversize_frame_is_a_connection_error() {
        let mut bytes = vec![0x00, 0x40, 0x01, kind::DATA, 0, 0, 0, 0, 1];
        bytes.resize(9 + 0x4001, 0);
        let err = decode_all(&bytes).unwrap_err();
        assert_eq!(err.code, ErrorCode::FRAME_SIZE_ERROR);
        assert!(err.is_connection_error());
    }

    #[test]
    fn w_frame_03_fixed_lengths() {
        for (frame_type, len) in [
            (kind::PING, 7u8),
            (kind::RST_STREAM, 3),
            (kind::WINDOW_UPDATE, 5),
            (kind::GOAWAY, 7),
            (kind::HEADERS, 3),
        ] {
            let stream = if frame_type == kind::PING || frame_type == kind::GOAWAY {
                0
            } else {
                1
            };
            let mut bytes = vec![0, 0, len, frame_type, 0, 0, 0, 0, stream];
            bytes.resize(9 + usize::from(len), 0);
            let err = decode_all(&bytes).unwrap_err();
            assert_eq!(err.code, ErrorCode::FRAME_SIZE_ERROR, "type {frame_type}");
        }
    }

    #[test]
    fn w_frame_04_unknown_types_are_skipped_without_buffering() {
        let mut dec = Decoder::new(16_384);
        let mut buf = BytesMut::from(&[0, 0x10, 0, 0x42, 0xff, 0, 0, 0, 7, 1, 2, 3][..]);
        let frame = dec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(
            frame,
            Frame::Unknown {
                frame_type: 0x42,
                flags: 0xff,
                stream: StreamId(7),
                length: 4096
            }
        );
        assert!(buf.is_empty());
        assert_eq!(dec.skipping(), 4093);
        buf.extend_from_slice(&[0u8; 4093]);
        buf.extend_from_slice(&[0, 0, 8, kind::PING, 1, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8]);
        let frame = dec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(
            frame,
            Frame::Ping {
                ack: true,
                payload: [1, 2, 3, 4, 5, 6, 7, 8]
            }
        );
    }

    #[test]
    fn w_frame_05_stream_id_rules() {
        let ping_on_stream = [0, 0, 8, kind::PING, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(
            decode_all(&ping_on_stream).unwrap_err().code,
            ErrorCode::PROTOCOL_ERROR
        );
        let data_on_zero = [0, 0, 0, kind::DATA, 0, 0, 0, 0, 0];
        assert_eq!(
            decode_all(&data_on_zero).unwrap_err().code,
            ErrorCode::PROTOCOL_ERROR
        );
        let window_update_on_zero = [0, 0, 4, kind::WINDOW_UPDATE, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        assert!(decode_all(&window_update_on_zero).is_ok());
    }

    #[test]
    fn w_frame_06_reserved_bit_is_ignored() {
        let frame = decode_all(&[0, 0, 0, kind::DATA, 0, 0x80, 0, 0, 3]).unwrap();
        assert_eq!(frame[0].stream(), StreamId(3));
    }

    #[test]
    fn partial_input_waits() {
        let bytes = [0, 0, 2, kind::DATA, 1, 0, 0, 0, 4, b'h', b'i'];
        let mut dec = Decoder::new(16_384);
        let mut buf = BytesMut::new();
        for (i, byte) in bytes.iter().enumerate() {
            buf.put_u8(*byte);
            let got = dec.decode(&mut buf).unwrap();
            assert_eq!(got.is_some(), i == bytes.len() - 1);
        }
    }
}
