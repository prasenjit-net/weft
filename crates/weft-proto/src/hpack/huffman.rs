//! The HPACK Huffman code (RFC 7541 section 5.2 and appendix B).

use std::sync::OnceLock;

use bytes::{BufMut, BytesMut};

use super::tables::HUFFMAN_CODES;

const EOS: u16 = 256;
const MAX_CODE_LEN: usize = 30;

/// Number of bytes `src` takes once Huffman-encoded.
pub(crate) fn encoded_len(src: &[u8]) -> usize {
    let bits: usize = src.iter().map(|&b| usize::from(code(b).1)).sum();
    bits.div_ceil(8)
}

fn code(byte: u8) -> (u32, u8) {
    HUFFMAN_CODES
        .get(usize::from(byte))
        .copied()
        .unwrap_or((0, 0))
}

/// Appends the Huffman encoding of `src`, padded with the high bits of EOS.
pub(crate) fn encode(src: &[u8], dst: &mut BytesMut) {
    let mut acc: u64 = 0;
    let mut bits: u32 = 0;
    for &byte in src {
        let (c, len) = code(byte);
        acc = (acc << len) | u64::from(c);
        bits += u32::from(len);
        while bits >= 8 {
            bits -= 8;
            dst.put_u8((acc >> bits) as u8);
        }
        acc &= (1u64 << bits) - 1;
    }
    if bits > 0 {
        let pad = 8 - bits;
        dst.put_u8(((acc << pad) | ((1u64 << pad) - 1)) as u8);
    }
}

/// Codes grouped by length, each group sorted by code, for decoding.
struct DecodeTable {
    by_len: Vec<Vec<(u32, u16)>>,
}

fn decode_table() -> &'static DecodeTable {
    static TABLE: OnceLock<DecodeTable> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut by_len = vec![Vec::new(); MAX_CODE_LEN + 1];
        for (symbol, &(c, len)) in HUFFMAN_CODES.iter().enumerate() {
            if let Some(group) = by_len.get_mut(usize::from(len)) {
                group.push((c, symbol as u16));
            }
        }
        for group in &mut by_len {
            group.sort_unstable();
        }
        DecodeTable { by_len }
    })
}

/// Why a Huffman string was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HuffmanError {
    /// The string contains the EOS symbol.
    Eos,
    /// Padding longer than 7 bits, or not all ones.
    Padding,
}

/// Decodes a Huffman string into `dst`.
pub(crate) fn decode(src: &[u8], dst: &mut Vec<u8>) -> Result<(), HuffmanError> {
    let table = decode_table();
    let mut acc: u64 = 0;
    let mut bits: usize = 0;
    for &byte in src {
        acc = (acc << 8) | u64::from(byte);
        bits += 8;
        'symbols: loop {
            for len in 5..=bits.min(MAX_CODE_LEN) {
                let candidate = ((acc >> (bits - len)) & ((1u64 << len) - 1)) as u32;
                let Some(group) = table.by_len.get(len) else {
                    continue;
                };
                if let Ok(i) = group.binary_search_by_key(&candidate, |&(c, _)| c) {
                    let symbol = group.get(i).map_or(EOS, |&(_, s)| s);
                    if symbol == EOS {
                        return Err(HuffmanError::Eos);
                    }
                    dst.push(symbol as u8);
                    bits -= len;
                    acc &= (1u64 << bits) - 1;
                    continue 'symbols;
                }
            }
            break;
        }
        if bits >= MAX_CODE_LEN {
            // A complete code always matches within 30 bits; reaching this
            // means the bits are an EOS prefix that never ended.
            return Err(HuffmanError::Padding);
        }
    }
    if bits > 7 || acc != (1u64 << bits) - 1 {
        return Err(HuffmanError::Padding);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(s: &[u8]) {
        let mut enc = BytesMut::new();
        encode(s, &mut enc);
        assert_eq!(enc.len(), encoded_len(s));
        let mut dec = Vec::new();
        decode(&enc, &mut dec).unwrap();
        assert_eq!(dec, s);
    }

    #[test]
    fn rfc_example_www_example_com() {
        let mut enc = BytesMut::new();
        encode(b"www.example.com", &mut enc);
        assert_eq!(
            &enc[..],
            &[
                0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff
            ]
        );
    }

    #[test]
    fn every_byte_round_trips() {
        let all: Vec<u8> = (0..=255).collect();
        round_trip(&all);
        round_trip(b"");
        for b in 0..=255u8 {
            round_trip(&[b]);
        }
    }

    #[test]
    fn w_hpack_03_rejects_bad_padding_and_eos() {
        let mut out = Vec::new();
        // "a" is 00011 (5 bits); padding with zeros is invalid.
        assert_eq!(decode(&[0b0001_1000], &mut out), Err(HuffmanError::Padding));
        // A full byte of padding (8 bits) is invalid.
        assert_eq!(
            decode(&[0b0001_1111, 0xff], &mut out),
            Err(HuffmanError::Padding)
        );
        // EOS itself (30 ones) is invalid.
        assert_eq!(
            decode(&[0xff, 0xff, 0xff, 0xff], &mut out),
            Err(HuffmanError::Eos)
        );
    }
}
