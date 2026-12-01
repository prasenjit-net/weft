//! The HPACK decoder.

use bytes::Bytes;

use super::Field;
use super::huffman;
use super::primitive::decode_int;
use super::table::{DynamicTable, ENTRY_OVERHEAD};
use crate::error::{Error, ErrorCode, Result};

/// A decoded block.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Decoded {
    /// The fields, in block order. Empty if `too_large` is set.
    pub fields: Vec<Field>,
    /// The decoded size passed the limit. The table is still in sync; the
    /// caller resets the stream with `HEAD_TOO_LARGE` (W-HPACK-05).
    pub too_large: bool,
}

/// Decodes header blocks for one direction of a connection.
#[derive(Debug)]
pub struct Decoder {
    table: DynamicTable,
    max_table_size: usize,
}

fn error(reason: &'static str) -> Error {
    Error::connection(ErrorCode::COMPRESSION_ERROR, reason)
}

impl Decoder {
    /// A decoder for the `HEADER_TABLE_SIZE` this side advertised.
    pub fn new(table_size: u32) -> Self {
        let size = table_size as usize;
        Self {
            table: DynamicTable::new(size),
            max_table_size: size,
        }
    }

    /// Current dynamic table size, in HPACK bytes.
    pub fn table_size(&self) -> usize {
        self.table.size()
    }

    /// Number of entries in the dynamic table.
    pub fn table_len(&self) -> usize {
        self.table.len()
    }

    /// Decodes one block.
    ///
    /// `limit` is the largest decoded size accepted, counted as
    /// `name + value + 32` per field. Past it, fields are no longer kept, but
    /// the block is still decoded to the end so the table stays in sync.
    ///
    /// Any malformed block is a connection error (`COMPRESSION_ERROR`),
    /// because the shared table can no longer be trusted (W-HPACK-06).
    pub fn decode(&mut self, block: &[u8], limit: usize) -> Result<Decoded> {
        let mut out = Decoded::default();
        let mut size = 0usize;
        let mut pos = 0usize;
        let mut fields_started = false;
        while let Some(&first) = block.get(pos) {
            let field = if first & 0x80 != 0 {
                let index =
                    decode_int(block, &mut pos, 7).ok_or_else(|| error("bad HPACK integer"))?;
                let (name, value) = self
                    .table
                    .get(index)
                    .ok_or_else(|| error("HPACK index out of range"))?;
                Field {
                    name,
                    value,
                    never_index: false,
                }
            } else if first & 0x40 != 0 {
                let field = self.literal(block, &mut pos, 6, false)?;
                self.table.insert(field.name.clone(), field.value.clone());
                field
            } else if first & 0x20 != 0 {
                if fields_started {
                    return Err(error("HPACK table size update after a field"));
                }
                let new_size =
                    decode_int(block, &mut pos, 5).ok_or_else(|| error("bad HPACK integer"))?;
                if new_size > self.max_table_size {
                    return Err(error("HPACK table size update above the advertised size"));
                }
                self.table.set_max_size(new_size);
                continue;
            } else {
                let never_index = first & 0x10 != 0;
                self.literal(block, &mut pos, 4, never_index)?
            };
            fields_started = true;
            size = size.saturating_add(field.name.len() + field.value.len() + ENTRY_OVERHEAD);
            if size > limit {
                out.too_large = true;
                out.fields.clear();
            }
            if !out.too_large {
                out.fields.push(field);
            }
        }
        Ok(out)
    }

    fn literal(
        &self,
        block: &[u8],
        pos: &mut usize,
        prefix: u8,
        never_index: bool,
    ) -> Result<Field> {
        let index = decode_int(block, pos, prefix).ok_or_else(|| error("bad HPACK integer"))?;
        let name = if index == 0 {
            read_string(block, pos)?
        } else {
            self.table
                .get(index)
                .ok_or_else(|| error("HPACK index out of range"))?
                .0
        };
        let value = read_string(block, pos)?;
        Ok(Field {
            name,
            value,
            never_index,
        })
    }
}

fn read_string(block: &[u8], pos: &mut usize) -> Result<Bytes> {
    let huffman_coded = block.get(*pos).is_some_and(|b| b & 0x80 != 0);
    let len = decode_int(block, pos, 7).ok_or_else(|| error("bad HPACK integer"))?;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| error("HPACK string too long"))?;
    let raw = block
        .get(*pos..end)
        .ok_or_else(|| error("HPACK string runs past the block"))?;
    *pos = end;
    if huffman_coded {
        let mut out = Vec::with_capacity(len + len / 2);
        huffman::decode(raw, &mut out).map_err(|_| error("bad HPACK Huffman string"))?;
        // Decoded values can outlive the head (a queued request keeps
        // them), so do not keep the spare capacity with them.
        out.shrink_to_fit();
        Ok(Bytes::from(out))
    } else {
        Ok(Bytes::copy_from_slice(raw))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn w_hpack_06_malformed_blocks_are_connection_errors() {
        let mut dec = Decoder::new(4096);
        for block in [
            &[0x80][..],
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0x7f],
            &[0x40, 0x05, b'a'],
            &[0xbe],
        ] {
            let err = dec.decode(block, 16_384).unwrap_err();
            assert_eq!(err.code, ErrorCode::COMPRESSION_ERROR);
            assert!(err.is_connection_error());
        }
    }

    #[test]
    fn size_update_rules() {
        let mut dec = Decoder::new(4096);
        // 31 + 98 + 31 * 128 = 4097, one more than advertised.
        assert!(
            dec.decode(&[0x3f, 0xe2, 0x1f], 16_384).is_err(),
            "above advertised"
        );
        let mut dec = Decoder::new(4096);
        assert!(dec.decode(&[0x82, 0x20], 16_384).is_err(), "after a field");
        let mut dec = Decoder::new(4096);
        assert_eq!(
            dec.decode(&[0x20, 0x3f, 0xe1, 0x0f, 0x82], 16_384)
                .unwrap()
                .fields
                .len(),
            1
        );
    }

    #[test]
    fn w_hpack_05_oversize_keeps_the_table_in_sync() {
        let mut dec = Decoder::new(4096);
        // Literal with incremental indexing: "custom-key: custom-header".
        let block = [
            0x40, 0x0a, b'c', b'u', b's', b't', b'o', b'm', b'-', b'k', b'e', b'y', 0x0d, b'c',
            b'u', b's', b't', b'o', b'm', b'-', b'h', b'e', b'a', b'd', b'e', b'r',
        ];
        let out = dec.decode(&block, 10).unwrap();
        assert!(out.too_large);
        assert!(out.fields.is_empty());
        assert_eq!(dec.table_len(), 1);
        let out = dec.decode(&[0xbe], 16_384).unwrap();
        assert_eq!(&out.fields[0].value[..], b"custom-header");
    }
}
