//! Body compression (DESIGN.md section 7, "Bodies: zstd").
//!
//! When a half uses zstd, its DATA payloads, concatenated, form exactly one
//! zstd frame (W-BODY-01). DATA boundaries mean nothing, so the encoder's
//! output is cut into frames by the writer and the decoder accepts any
//! slicing (W-BODY-02). Decoding is lazy and bounded: at most `chunk`
//! decoded bytes per call, a window-log cap, and a ratio limit (W-BODY-04).

use http::HeaderMap;
use http::header;

use crate::head::BodyCodec;

/// Media types compressed by default (`text/*` matches any text type).
pub const DEFAULT_COMPRESSIBLE_TYPES: [&str; 6] = [
    "text/*",
    "application/json",
    "application/xml",
    "application/javascript",
    "image/svg+xml",
    "application/wasm",
];

/// Inputs to the per-half codec choice (W-BODY-05).
#[derive(Debug, Clone, Copy)]
pub struct PolicyInput<'a> {
    /// The peer's `BODY_CODECS` has the zstd bit.
    pub peer_accepts_zstd: bool,
    /// Compression is enabled in this side's config.
    pub enabled: bool,
    /// The half may carry a body: not a tunnel, not informational, not a
    /// response to HEAD and not 204 or 304, and not ended by its head.
    pub may_have_body: bool,
    /// Head fields of the message.
    pub headers: &'a HeaderMap,
    /// Compressible media types; `type/*` matches a whole top-level type.
    pub compressible_types: &'a [&'a str],
    /// Bodies with a known length below this are sent as they are.
    pub min_compress_size: u64,
    /// Halves toward this peer that are compressed right now.
    pub active_compressed: usize,
    /// `min(local max_compressed_streams, peer MAX_COMPRESSED_STREAMS)`.
    pub max_compressed: usize,
    /// The application's `should_compress` hook, if one is set.
    pub hook: Option<bool>,
}

/// Chooses the codec for a half, from head fields only.
pub fn choose_codec(input: &PolicyInput<'_>) -> BodyCodec {
    if !cfg!(feature = "zstd")
        || !input.peer_accepts_zstd
        || !input.enabled
        || !input.may_have_body
        || input.headers.contains_key(header::CONTENT_ENCODING)
        || input.active_compressed >= input.max_compressed
        || input.hook == Some(false)
    {
        return BodyCodec::None;
    }
    let length = input
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    if length.is_some_and(|len| len < input.min_compress_size) {
        return BodyCodec::None;
    }
    let Some(content_type) = input
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    else {
        return BodyCodec::None;
    };
    let media = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let matches = input
        .compressible_types
        .iter()
        .any(|pattern| match pattern.strip_suffix("/*") {
            Some(top) => media.split('/').next() == Some(top) && media.contains('/'),
            None => media == *pattern,
        });
    if matches {
        BodyCodec::Zstd
    } else {
        BodyCodec::None
    }
}

#[cfg(feature = "zstd")]
pub use codec::{BodyDecoder, BodyEncoder, DecodeLimits, Decoded};

#[cfg(feature = "zstd")]
mod codec {
    use std::collections::VecDeque;

    use bytes::{Buf, Bytes, BytesMut};
    use zstd::stream::raw::{
        CParameter, DParameter, Decoder, Encoder, InBuffer, Operation, OutBuffer,
    };

    use crate::error::{Error, ErrorCode, Result};

    const SCRATCH: usize = 16 * 1024;
    const ZSTD_MAGIC: u32 = 0xfd2f_b528;

    fn local(reason: &'static str) -> Error {
        Error::current_stream(ErrorCode::INTERNAL_ERROR, reason)
    }

    fn corrupt(reason: &'static str) -> Error {
        Error::current_stream(ErrorCode::COMPRESSION_ERROR, reason)
    }

    fn prefix(buf: &[u8], n: usize) -> &[u8] {
        buf.get(..n).unwrap_or_default()
    }

    /// Compresses one half's body into a single zstd frame.
    pub struct BodyEncoder {
        inner: Encoder<'static>,
        scratch: Vec<u8>,
        finished: bool,
    }

    impl std::fmt::Debug for BodyEncoder {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("BodyEncoder")
                .field("finished", &self.finished)
                .finish_non_exhaustive()
        }
    }

    impl BodyEncoder {
        /// An encoder at `level`, with a window of `2^window_log` bytes.
        /// Pass `min(local body_window_log, peer MAX_BODY_WINDOW_LOG)`.
        pub fn new(level: i32, window_log: u32) -> Result<Self> {
            let mut inner = Encoder::new(level).map_err(|_| local("zstd encoder init failed"))?;
            inner
                .set_parameter(CParameter::WindowLog(window_log))
                .map_err(|_| local("zstd window log rejected"))?;
            inner
                .set_parameter(CParameter::ChecksumFlag(false))
                .map_err(|_| local("zstd parameter rejected"))?;
            Ok(Self {
                inner,
                scratch: vec![0; SCRATCH],
                finished: false,
            })
        }

        /// Compresses `input`, appending whatever output is ready to `dst`.
        pub fn compress(&mut self, mut input: &[u8], dst: &mut BytesMut) -> Result<()> {
            if self.finished {
                return Err(local("zstd frame already finished"));
            }
            while !input.is_empty() {
                let mut inb = InBuffer::around(input);
                let mut out = OutBuffer::around(self.scratch.as_mut_slice());
                self.inner
                    .run(&mut inb, &mut out)
                    .map_err(|_| local("zstd compression failed"))?;
                let written = out.pos();
                let read = inb.pos();
                dst.extend_from_slice(prefix(&self.scratch, written));
                input = input.get(read..).unwrap_or_default();
            }
            Ok(())
        }

        /// Emits everything compressed so far, without ending the frame.
        /// The pump calls this when the application body has nothing ready.
        pub fn flush(&mut self, dst: &mut BytesMut) -> Result<()> {
            if self.finished {
                return Ok(());
            }
            loop {
                let mut out = OutBuffer::around(self.scratch.as_mut_slice());
                let remaining = self
                    .inner
                    .flush(&mut out)
                    .map_err(|_| local("zstd flush failed"))?;
                let written = out.pos();
                dst.extend_from_slice(prefix(&self.scratch, written));
                if remaining == 0 {
                    return Ok(());
                }
            }
        }

        /// Ends the zstd frame. Nothing may be compressed afterwards.
        pub fn finish(&mut self, dst: &mut BytesMut) -> Result<()> {
            if self.finished {
                return Ok(());
            }
            loop {
                let mut out = OutBuffer::around(self.scratch.as_mut_slice());
                let remaining = self
                    .inner
                    .finish(&mut out, true)
                    .map_err(|_| local("zstd end failed"))?;
                let written = out.pos();
                dst.extend_from_slice(prefix(&self.scratch, written));
                if remaining == 0 {
                    self.finished = true;
                    return Ok(());
                }
            }
        }
    }

    /// Limits a decoder enforces.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct DecodeLimits {
        /// Largest window log accepted (this side's `MAX_BODY_WINDOW_LOG`).
        pub max_window_log: u32,
        /// Most decoded bytes returned per [`BodyDecoder::decode`] call.
        pub chunk: usize,
        /// Decoded bytes may not exceed this many times the compressed bytes
        /// consumed, plus `grace`.
        pub max_ratio: u64,
        /// Allowance before the ratio applies.
        pub grace: u64,
    }

    impl Default for DecodeLimits {
        fn default() -> Self {
            Self {
                max_window_log: 17,
                chunk: 64 * 1024,
                max_ratio: 200,
                grace: 1024 * 1024,
            }
        }
    }

    /// What one [`BodyDecoder::decode`] call produced.
    #[derive(Debug, Default, PartialEq, Eq)]
    pub struct Decoded {
        /// Decoded bytes, at most `chunk`.
        pub data: Bytes,
        /// Compressed bytes taken in by this call. Flow-control credit for
        /// them goes back to the peer (DESIGN.md section 8).
        pub consumed: usize,
        /// The frame has ended and every decoded byte has been returned.
        pub done: bool,
    }

    /// Decodes one half's zstd frame, lazily and in bounded chunks.
    ///
    /// Push compressed bytes as DATA arrives, call
    /// [`BodyDecoder::end_of_input`] at the end of the half, and call
    /// [`BodyDecoder::decode`] as the application reads.
    pub struct BodyDecoder {
        inner: Decoder<'static>,
        limits: DecodeLimits,
        pending: VecDeque<Bytes>,
        head: Vec<u8>,
        header_checked: bool,
        frame_done: bool,
        end_of_input: bool,
        total_in: u64,
        total_out: u64,
        scratch: Vec<u8>,
    }

    impl std::fmt::Debug for BodyDecoder {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("BodyDecoder")
                .field("frame_done", &self.frame_done)
                .field("total_in", &self.total_in)
                .field("total_out", &self.total_out)
                .finish_non_exhaustive()
        }
    }

    impl BodyDecoder {
        /// A decoder with these limits.
        pub fn new(limits: DecodeLimits) -> Result<Self> {
            let mut inner = Decoder::new().map_err(|_| local("zstd decoder init failed"))?;
            inner
                .set_parameter(DParameter::WindowLogMax(limits.max_window_log))
                .map_err(|_| local("zstd window log rejected"))?;
            Ok(Self {
                inner,
                limits,
                pending: VecDeque::new(),
                head: Vec::new(),
                header_checked: false,
                frame_done: false,
                end_of_input: false,
                total_in: 0,
                total_out: 0,
                scratch: vec![0; limits.chunk.max(1)],
            })
        }

        /// Compressed bytes buffered but not yet decoded.
        pub fn buffered(&self) -> usize {
            self.pending.iter().map(Bytes::len).sum()
        }

        /// Adds compressed bytes from a DATA frame.
        pub fn push(&mut self, data: Bytes) -> Result<()> {
            if data.is_empty() {
                return Ok(());
            }
            if self.end_of_input {
                return Err(corrupt("body bytes after the end of the half"));
            }
            if self.frame_done {
                return Err(corrupt("bytes after the end of the zstd frame"));
            }
            if !self.header_checked {
                let need = 18usize.saturating_sub(self.head.len());
                self.head
                    .extend_from_slice(prefix(&data, need.min(data.len())));
            }
            self.pending.push_back(data);
            Ok(())
        }

        /// Marks the end of the half (`END_STREAM` or TRAILERS).
        pub fn end_of_input(&mut self) {
            self.end_of_input = true;
        }

        /// Checks the frame header once enough of it has arrived: zstd
        /// magic (no skippable or legacy frames) and no dictionary ID.
        fn check_header(&mut self) -> Result<()> {
            if self.header_checked {
                return Ok(());
            }
            let head = &self.head;
            let Some(magic) = head.get(..4).and_then(|m| <[u8; 4]>::try_from(m).ok()) else {
                return self.wait_for_header();
            };
            if u32::from_le_bytes(magic) != ZSTD_MAGIC {
                return Err(corrupt("body is not a zstd frame"));
            }
            let Some(&descriptor) = head.get(4) else {
                return self.wait_for_header();
            };
            let single_segment = descriptor & 0x20 != 0;
            let dict_len = [0usize, 1, 2, 4]
                .get(usize::from(descriptor & 0x03))
                .copied()
                .unwrap_or(0);
            let dict_start = 5 + usize::from(!single_segment);
            if dict_len > 0 {
                let Some(dict) = head.get(dict_start..dict_start + dict_len) else {
                    return self.wait_for_header();
                };
                if dict.iter().any(|&b| b != 0) {
                    return Err(corrupt("zstd frame references a dictionary"));
                }
            }
            self.header_checked = true;
            self.head = Vec::new();
            Ok(())
        }

        fn wait_for_header(&self) -> Result<()> {
            if self.end_of_input {
                Err(corrupt("zstd frame truncated in its header"))
            } else {
                Ok(())
            }
        }

        /// Decodes up to `chunk` bytes from what has been pushed.
        ///
        /// Errors are stream errors (`COMPRESSION_ERROR`): invalid data, a
        /// window above the limit, a dictionary, bytes after the frame, a
        /// frame still incomplete at the end of the half, or the ratio limit.
        pub fn decode(&mut self) -> Result<Decoded> {
            if self.total_in == 0 && self.pending.is_empty() && self.end_of_input {
                return Ok(Decoded {
                    done: true,
                    ..Decoded::default()
                });
            }
            self.check_header()?;
            if !self.header_checked {
                return Ok(Decoded::default());
            }
            let mut written = 0usize;
            let mut consumed = 0usize;
            while written < self.scratch.len() && !self.frame_done {
                let empty = Bytes::new();
                let front = self.pending.front().unwrap_or(&empty);
                let out_space = self.scratch.get_mut(written..).unwrap_or_default();
                let mut inb = InBuffer::around(front);
                let mut out = OutBuffer::around(out_space);
                let hint = self
                    .inner
                    .run(&mut inb, &mut out)
                    .map_err(|_| corrupt("invalid zstd data"))?;
                let (read, produced) = (inb.pos(), out.pos());
                written += produced;
                consumed += read;
                if let Some(front) = self.pending.front_mut() {
                    front.advance(read);
                    if front.is_empty() {
                        self.pending.pop_front();
                    }
                }
                if hint == 0 {
                    self.frame_done = true;
                    if self.pending.iter().any(|b| !b.is_empty()) {
                        return Err(corrupt("bytes after the end of the zstd frame"));
                    }
                    break;
                }
                if read == 0 && produced == 0 {
                    // Waiting for more input. With output space available,
                    // zstd always takes input it has, so this ends the call.
                    break;
                }
            }
            self.total_in += consumed as u64;
            self.total_out += written as u64;
            let allowed = self
                .limits
                .max_ratio
                .saturating_mul(self.total_in)
                .saturating_add(self.limits.grace);
            if self.total_out > allowed {
                return Err(corrupt("decompression ratio limit"));
            }
            if !self.frame_done && self.end_of_input && self.pending.is_empty() && written == 0 {
                return Err(corrupt("zstd frame incomplete at the end of the half"));
            }
            Ok(Decoded {
                data: Bytes::copy_from_slice(prefix(&self.scratch, written)),
                consumed,
                done: self.frame_done,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderValue;

    fn input<'a>(headers: &'a HeaderMap) -> PolicyInput<'a> {
        PolicyInput {
            peer_accepts_zstd: true,
            enabled: true,
            may_have_body: true,
            headers,
            compressible_types: &DEFAULT_COMPRESSIBLE_TYPES,
            min_compress_size: 256,
            active_compressed: 0,
            max_compressed: 16,
            hook: None,
        }
    }

    #[cfg(not(feature = "zstd"))]
    #[test]
    fn w_body_05_policy_without_zstd_never_compresses() {
        let mut h = HeaderMap::new();
        h.insert("content-type", HeaderValue::from_static("text/html"));
        assert_eq!(choose_codec(&input(&h)), BodyCodec::None);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn w_body_05_policy() {
        let mut h = HeaderMap::new();
        h.insert(
            "content-type",
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        assert_eq!(choose_codec(&input(&h)), BodyCodec::Zstd);
        assert_eq!(
            choose_codec(&PolicyInput {
                peer_accepts_zstd: false,
                ..input(&h)
            }),
            BodyCodec::None
        );
        assert_eq!(
            choose_codec(&PolicyInput {
                active_compressed: 16,
                ..input(&h)
            }),
            BodyCodec::None
        );
        assert_eq!(
            choose_codec(&PolicyInput {
                hook: Some(false),
                ..input(&h)
            }),
            BodyCodec::None
        );
        h.insert("content-length", HeaderValue::from_static("100"));
        assert_eq!(choose_codec(&input(&h)), BodyCodec::None, "short body");
        h.insert("content-length", HeaderValue::from_static("1000"));
        assert_eq!(choose_codec(&input(&h)), BodyCodec::Zstd);
        h.insert("content-encoding", HeaderValue::from_static("gzip"));
        assert_eq!(choose_codec(&input(&h)), BodyCodec::None, "already encoded");
        let mut img = HeaderMap::new();
        img.insert("content-type", HeaderValue::from_static("image/png"));
        assert_eq!(choose_codec(&input(&img)), BodyCodec::None);
        img.insert("content-type", HeaderValue::from_static("application/json"));
        assert_eq!(choose_codec(&input(&img)), BodyCodec::Zstd);
    }

    #[cfg(feature = "zstd")]
    mod codec {
        use bytes::{Bytes, BytesMut};

        use super::super::*;
        use crate::ErrorCode;

        fn compress(parts: &[&[u8]]) -> Bytes {
            let mut enc = BodyEncoder::new(3, 17).unwrap();
            let mut out = BytesMut::new();
            for p in parts {
                enc.compress(p, &mut out).unwrap();
                enc.flush(&mut out).unwrap();
            }
            enc.finish(&mut out).unwrap();
            out.freeze()
        }

        fn decode_all(wire: &[Bytes], limits: DecodeLimits) -> crate::Result<Vec<u8>> {
            let mut dec = BodyDecoder::new(limits)?;
            for piece in wire {
                dec.push(piece.clone())?;
            }
            dec.end_of_input();
            let mut out = Vec::new();
            loop {
                let d = dec.decode()?;
                assert!(d.data.len() <= limits.chunk);
                out.extend_from_slice(&d.data);
                if d.done {
                    return Ok(out);
                }
            }
        }

        #[test]
        fn w_body_01_round_trip_with_slicing() {
            let text: Vec<u8> = (0..200_000u32)
                .flat_map(|i| format!("line {i}\n").into_bytes())
                .collect();
            let wire = compress(&[&text[..1000], &text[1000..]]);
            for slice in [1usize, 7, 4096, wire.len()] {
                let pieces: Vec<Bytes> = wire.chunks(slice).map(Bytes::copy_from_slice).collect();
                assert_eq!(decode_all(&pieces, DecodeLimits::default()).unwrap(), text);
            }
        }

        #[test]
        fn empty_body_is_zero_bytes_or_an_empty_frame() {
            assert!(decode_all(&[], DecodeLimits::default()).unwrap().is_empty());
            let wire = compress(&[]);
            assert!(
                decode_all(&[wire], DecodeLimits::default())
                    .unwrap()
                    .is_empty()
            );
        }

        #[test]
        fn w_body_03_truncation_and_trailing_bytes() {
            let wire = compress(&[b"hello hello hello hello"]);
            let cut = wire.slice(..wire.len() - 1);
            let err = decode_all(&[cut], DecodeLimits::default()).unwrap_err();
            assert_eq!(err.code, ErrorCode::COMPRESSION_ERROR);
            let mut long = BytesMut::from(&wire[..]);
            long.extend_from_slice(b"x");
            let err = decode_all(&[long.freeze()], DecodeLimits::default()).unwrap_err();
            assert_eq!(err.code, ErrorCode::COMPRESSION_ERROR);
            let two = [wire.clone(), wire];
            assert!(
                decode_all(&two, DecodeLimits::default()).is_err(),
                "second frame"
            );
        }

        #[test]
        fn w_body_03_rejects_skippable_frames_and_dictionaries() {
            let skippable = Bytes::from_static(&[0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0]);
            assert!(decode_all(&[skippable], DecodeLimits::default()).is_err());
            // Magic, descriptor with a 1-byte dictionary ID (flag 1), window
            // descriptor, then dictionary ID 7.
            let dict = Bytes::from_static(&[0x28, 0xb5, 0x2f, 0xfd, 0x01, 0x58, 0x07, 0, 0, 0]);
            assert!(decode_all(&[dict], DecodeLimits::default()).is_err());
        }

        #[test]
        fn w_body_04_window_limit() {
            let mut enc = BodyEncoder::new(3, 20).unwrap();
            let mut out = BytesMut::new();
            let data: Vec<u8> = (0..3_000_000u32)
                .map(|i| (i % 251) as u8 ^ (i >> 13) as u8)
                .collect();
            enc.compress(&data, &mut out).unwrap();
            enc.finish(&mut out).unwrap();
            let err = decode_all(&[out.freeze()], DecodeLimits::default()).unwrap_err();
            assert_eq!(err.code, ErrorCode::COMPRESSION_ERROR);
        }

        #[test]
        fn w_body_04_ratio_limit() {
            let zeros = vec![0u8; 8 * 1024 * 1024];
            let wire = compress(&[&zeros]);
            let limits = DecodeLimits {
                max_ratio: 10,
                grace: 1024,
                ..DecodeLimits::default()
            };
            let err = decode_all(std::slice::from_ref(&wire), limits).unwrap_err();
            assert_eq!(err.code, ErrorCode::COMPRESSION_ERROR);
            let generous = DecodeLimits {
                max_ratio: 1_000_000,
                ..DecodeLimits::default()
            };
            assert_eq!(decode_all(&[wire], generous).unwrap().len(), zeros.len());
        }
    }
}
