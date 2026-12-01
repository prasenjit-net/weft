//! HPACK (RFC 7541), with the rules Weft adds in DESIGN.md section 7:
//!
//! - Huffman coding only when strictly shorter (W-HPACK-02), so an encoded
//!   block never exceeds its counted size.
//! - Never-indexed literals for fields the head layer marks sensitive
//!   (W-HPACK-04), preserved on decode.
//! - A running decoded-size count that stops building fields past the limit
//!   but keeps the table in sync (W-HPACK-05).
//!
//! One encoder and one decoder exist per direction of a connection. Blocks
//! must be decoded in the order they were encoded (W-HPACK-01).

mod decoder;
mod encoder;
mod huffman;
mod table;
mod tables;

use bytes::Bytes;

pub use decoder::{Decoded, Decoder};
pub use encoder::Encoder;
pub(crate) use table::ENTRY_OVERHEAD;

/// One header field as HPACK sees it: bytes, plus the never-indexed bit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    /// Field name, lowercase.
    pub name: Bytes,
    /// Field value.
    pub value: Bytes,
    /// Send as a never-indexed literal, and keep it never-indexed if
    /// forwarded (RFC 7541 section 7.1.3).
    pub never_index: bool,
}

impl Field {
    /// An ordinary field.
    pub fn new(name: impl Into<Bytes>, value: impl Into<Bytes>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            never_index: false,
        }
    }

    /// A never-indexed field.
    pub fn sensitive(name: impl Into<Bytes>, value: impl Into<Bytes>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            never_index: true,
        }
    }

    /// Size as counted for `MAX_HEAD_SIZE`: name + value + 32 (W-HEAD-12).
    pub fn counted_size(&self) -> usize {
        self.name.len() + self.value.len() + ENTRY_OVERHEAD
    }
}

/// Integer and string primitives (RFC 7541 section 5).
mod primitive {
    use bytes::{BufMut, BytesMut};

    use super::huffman;

    /// Writes an integer with an N-bit prefix; `first` holds the
    /// representation bits above the prefix.
    pub(super) fn encode_int(value: usize, prefix_bits: u8, first: u8, dst: &mut BytesMut) {
        let max = (1usize << prefix_bits) - 1;
        if value < max {
            dst.put_u8(first | value as u8);
            return;
        }
        dst.put_u8(first | max as u8);
        let mut rest = value - max;
        while rest >= 128 {
            dst.put_u8((rest % 128) as u8 | 0x80);
            rest /= 128;
        }
        dst.put_u8(rest as u8);
    }

    /// Writes a string literal, Huffman-coded only when strictly shorter.
    pub(super) fn encode_str(value: &[u8], allow_huffman: bool, dst: &mut BytesMut) {
        let huff_len = huffman::encoded_len(value);
        if allow_huffman && huff_len < value.len() {
            encode_int(huff_len, 7, 0x80, dst);
            huffman::encode(value, dst);
        } else {
            encode_int(value.len(), 7, 0, dst);
            dst.put_slice(value);
        }
    }

    /// Reads an integer with an N-bit prefix. `None` on truncation or a value
    /// above `u32::MAX`, which no legitimate block needs.
    pub(super) fn decode_int(src: &[u8], pos: &mut usize, prefix_bits: u8) -> Option<usize> {
        let max = (1usize << prefix_bits) - 1;
        let first = usize::from(*src.get(*pos)?) & max;
        *pos += 1;
        if first < max {
            return Some(first);
        }
        let mut value = max;
        let mut shift = 0u32;
        loop {
            let byte = *src.get(*pos)?;
            *pos += 1;
            value = value.checked_add(usize::from(byte & 0x7f).checked_shl(shift)?)?;
            if value > u32::MAX as usize {
                return None;
            }
            if byte & 0x80 == 0 {
                return Some(value);
            }
            shift += 7;
            if shift > 28 {
                return None;
            }
        }
    }
}
