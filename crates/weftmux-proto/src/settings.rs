//! The SETTINGS frame payload (DESIGN.md section 3).
//!
//! Settings are sent once per connection and never change (W-SET-04).

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, ErrorCode, Result};

/// Bit flags carried in the `FEATURES` setting.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Features(pub u32);

impl Features {
    /// Upgrade and CONNECT streams are accepted.
    pub const TUNNEL: Self = Self(1 << 0);
    /// This side takes part in cluster admission (DESIGN.md section 11).
    pub const ADMISSION: Self = Self(1 << 1);

    /// True if every bit of `other` is set.
    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Sets the bits of `other`.
    #[must_use]
    pub fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// Bit flags carried in the `BODY_CODECS` setting. Bit n accepts codec n.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct BodyCodecs(pub u32);

impl BodyCodecs {
    /// No body compression.
    pub const NONE: Self = Self(0);
    /// zstd (codec 1).
    pub const ZSTD: Self = Self(1 << 1);

    /// True if the peer accepts zstd bodies.
    pub fn accepts_zstd(self) -> bool {
        self.0 & Self::ZSTD.0 != 0
    }
}

/// Setting identifiers.
#[allow(missing_docs)]
pub mod id {
    pub const MAX_FRAME_SIZE: u16 = 1;
    pub const INITIAL_STREAM_WINDOW: u16 = 2;
    pub const MAX_CONCURRENT_STREAMS: u16 = 3;
    pub const MAX_HEAD_SIZE: u16 = 4;
    pub const HEADER_TABLE_SIZE: u16 = 5;
    pub const BODY_CODECS: u16 = 6;
    pub const MAX_BODY_WINDOW_LOG: u16 = 7;
    pub const FEATURES: u16 = 8;
    pub const MAX_COMPRESSED_STREAMS: u16 = 9;
}

/// The largest window and stream count expressible: 2^31 - 1.
pub const MAX_WINDOW: u32 = 0x7fff_ffff;

/// One side's settings. [`Settings::default`] gives the protocol defaults,
/// which apply to any ID absent from the frame (W-SET-02).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// Largest frame payload this side accepts. 16,384 to 16,777,215.
    pub max_frame_size: u32,
    /// Initial receive window for each stream. 1 to 2^31 - 1.
    pub initial_stream_window: u32,
    /// Peer-initiated streams this side keeps open at once. 0 to 2^31 - 1.
    pub max_concurrent_streams: u32,
    /// Largest decoded header list accepted. 1,024 to 16,777,215.
    pub max_head_size: u32,
    /// HPACK dynamic table size this side uses when decoding. 0 to 1,048,576.
    pub header_table_size: u32,
    /// Body codecs accepted.
    pub body_codecs: BodyCodecs,
    /// Largest zstd window log decoded. 10 to 27.
    pub max_body_window_log: u32,
    /// Optional capabilities.
    pub features: Features,
    /// Compressed halves decoded at once. 0 to 65,535.
    pub max_compressed_streams: u32,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_frame_size: 16_384,
            initial_stream_window: 65_535,
            max_concurrent_streams: 100,
            max_head_size: 16_384,
            header_table_size: 4_096,
            body_codecs: BodyCodecs::NONE,
            max_body_window_log: 17,
            features: Features(0),
            max_compressed_streams: 16,
        }
    }
}

fn range(id: u16) -> Option<(u32, u32)> {
    Some(match id {
        id::MAX_FRAME_SIZE => (16_384, 16_777_215),
        id::INITIAL_STREAM_WINDOW => (1, MAX_WINDOW),
        id::MAX_CONCURRENT_STREAMS => (0, MAX_WINDOW),
        id::MAX_HEAD_SIZE => (1_024, 16_777_215),
        id::HEADER_TABLE_SIZE => (0, 1_048_576),
        id::BODY_CODECS | id::FEATURES => (0, u32::MAX),
        id::MAX_BODY_WINDOW_LOG => (10, 27),
        id::MAX_COMPRESSED_STREAMS => (0, 65_535),
        _ => return None,
    })
}

impl Settings {
    fn entries(&self) -> [(u16, u32); 9] {
        [
            (id::MAX_FRAME_SIZE, self.max_frame_size),
            (id::INITIAL_STREAM_WINDOW, self.initial_stream_window),
            (id::MAX_CONCURRENT_STREAMS, self.max_concurrent_streams),
            (id::MAX_HEAD_SIZE, self.max_head_size),
            (id::HEADER_TABLE_SIZE, self.header_table_size),
            (id::BODY_CODECS, self.body_codecs.0),
            (id::MAX_BODY_WINDOW_LOG, self.max_body_window_log),
            (id::FEATURES, self.features.0),
            (id::MAX_COMPRESSED_STREAMS, self.max_compressed_streams),
        ]
    }

    /// Checks every value against its valid range, so a local config error is
    /// caught before it reaches the wire.
    pub fn validate(&self) -> Result<()> {
        for (id, value) in self.entries() {
            if let Some((lo, hi)) = range(id)
                && (value < lo || value > hi)
            {
                return Err(Error::connection(
                    ErrorCode::PROTOCOL_ERROR,
                    "setting value out of range",
                ));
            }
        }
        Ok(())
    }

    /// Length of the encoded payload.
    pub fn encoded_len(&self) -> usize {
        let defaults = Settings::default().entries();
        self.entries()
            .iter()
            .zip(defaults)
            .filter(|(e, d)| e.1 != d.1)
            .count()
            * 6
    }

    /// Writes the payload: one entry per value that differs from the
    /// protocol default, in ID order.
    pub fn encode(&self, dst: &mut BytesMut) {
        let defaults = Settings::default().entries();
        for ((id, value), (_, default)) in self.entries().into_iter().zip(defaults) {
            if value != default {
                dst.put_u16(id);
                dst.put_u32(value);
            }
        }
    }

    /// Parses a SETTINGS payload (W-SET-01 to W-SET-03).
    ///
    /// Unknown IDs are ignored. A length that is not a multiple of 6 is
    /// `FRAME_SIZE_ERROR`; an out-of-range value or a repeated ID is
    /// `PROTOCOL_ERROR`. Both are connection errors.
    pub fn decode(mut payload: &[u8]) -> Result<Self> {
        if !payload.len().is_multiple_of(6) {
            return Err(Error::connection(
                ErrorCode::FRAME_SIZE_ERROR,
                "SETTINGS length is not a multiple of 6",
            ));
        }
        let mut settings = Settings::default();
        let mut seen: u16 = 0;
        while payload.remaining() >= 6 {
            let id = payload.get_u16();
            let value = payload.get_u32();
            let Some((lo, hi)) = range(id) else { continue };
            let bit = 1u16 << id;
            if seen & bit != 0 {
                return Err(Error::connection(
                    ErrorCode::PROTOCOL_ERROR,
                    "repeated SETTINGS ID",
                ));
            }
            seen |= bit;
            if value < lo || value > hi {
                return Err(Error::connection(
                    ErrorCode::PROTOCOL_ERROR,
                    "SETTINGS value out of range",
                ));
            }
            match id {
                id::MAX_FRAME_SIZE => settings.max_frame_size = value,
                id::INITIAL_STREAM_WINDOW => settings.initial_stream_window = value,
                id::MAX_CONCURRENT_STREAMS => settings.max_concurrent_streams = value,
                id::MAX_HEAD_SIZE => settings.max_head_size = value,
                id::HEADER_TABLE_SIZE => settings.header_table_size = value,
                id::BODY_CODECS => settings.body_codecs = BodyCodecs(value),
                id::MAX_BODY_WINDOW_LOG => settings.max_body_window_log = value,
                id::FEATURES => settings.features = Features(value),
                _ => settings.max_compressed_streams = value,
            }
        }
        Ok(settings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn w_set_02_empty_payload_gives_defaults() {
        assert_eq!(Settings::decode(&[]).unwrap(), Settings::default());
    }

    #[test]
    fn w_set_01_unknown_ids_are_ignored() {
        let payload = [0x00, 0x63, 0, 0, 0, 1, 0x00, 0x03, 0, 0, 0x03, 0xe8];
        let s = Settings::decode(&payload).unwrap();
        assert_eq!(s.max_concurrent_streams, 1_000);
    }

    #[test]
    fn w_set_03_rejects_bad_payloads() {
        let err = Settings::decode(&[0, 1, 0, 0, 0x40]).unwrap_err();
        assert_eq!(err.code, ErrorCode::FRAME_SIZE_ERROR);
        let dup = [0, 3, 0, 0, 0, 1, 0, 3, 0, 0, 0, 2];
        assert_eq!(
            Settings::decode(&dup).unwrap_err().code,
            ErrorCode::PROTOCOL_ERROR
        );
        let small_frame = [0, 1, 0, 0, 0x10, 0];
        assert_eq!(
            Settings::decode(&small_frame).unwrap_err().code,
            ErrorCode::PROTOCOL_ERROR
        );
        let big_window = [0, 2, 0x80, 0, 0, 0];
        assert_eq!(
            Settings::decode(&big_window).unwrap_err().code,
            ErrorCode::PROTOCOL_ERROR
        );
        let window_log = [0, 7, 0, 0, 0, 28];
        assert_eq!(
            Settings::decode(&window_log).unwrap_err().code,
            ErrorCode::PROTOCOL_ERROR
        );
    }

    #[test]
    fn w_set_05_encode_only_writes_non_defaults() {
        let s = Settings {
            max_frame_size: 65_536,
            body_codecs: BodyCodecs::ZSTD,
            ..Settings::default()
        };
        let mut buf = BytesMut::new();
        s.encode(&mut buf);
        assert_eq!(&buf[..], &[0, 1, 0, 1, 0, 0, 0, 6, 0, 0, 0, 2]);
        assert_eq!(s.encoded_len(), 12);
        assert_eq!(Settings::decode(&buf).unwrap(), s);
    }
}
