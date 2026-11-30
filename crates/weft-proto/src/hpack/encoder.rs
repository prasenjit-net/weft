//! The HPACK encoder.

use bytes::{BufMut, BytesMut};

use super::Field;
use super::primitive::{encode_int, encode_str};
use super::table::{DynamicTable, Match, entry_size};

/// Encodes header blocks for one direction of a connection.
///
/// Encode a block only at the moment its frame is written (W-HPACK-01):
/// every block changes the table, so blocks must reach the peer in the order
/// they were encoded.
#[derive(Debug)]
pub struct Encoder {
    table: DynamicTable,
    pending_size_update: Option<usize>,
    huffman: bool,
}

impl Encoder {
    /// An encoder for a peer that advertised `peer_table_size` as its
    /// `HEADER_TABLE_SIZE`, using at most `max_table_size` itself.
    ///
    /// The peer's decoder starts at its advertised size, so if this encoder
    /// uses less, the first block starts with a table size update.
    pub fn new(peer_table_size: u32, max_table_size: u32) -> Self {
        let size = peer_table_size.min(max_table_size) as usize;
        Self {
            table: DynamicTable::new(size),
            pending_size_update: (size != peer_table_size as usize).then_some(size),
            huffman: true,
        }
    }

    /// Turns Huffman coding off, for tests against the RFC's plain examples.
    pub fn set_huffman(&mut self, on: bool) {
        self.huffman = on;
    }

    /// Current dynamic table size, in HPACK bytes.
    pub fn table_size(&self) -> usize {
        self.table.size()
    }

    /// Appends the encoded block for `fields` to `dst`.
    ///
    /// The block is never larger than the sum of the fields'
    /// [`Field::counted_size`] plus 5 bytes for a table size update, which is
    /// what lets the head layer guarantee that a head fits in one frame.
    pub fn encode<'a>(&mut self, fields: impl IntoIterator<Item = &'a Field>, dst: &mut BytesMut) {
        if let Some(size) = self.pending_size_update.take() {
            encode_int(size, 5, 0x20, dst);
        }
        for field in fields {
            self.encode_field(field, dst);
        }
    }

    fn encode_field(&mut self, field: &Field, dst: &mut BytesMut) {
        let found = self.table.find(&field.name, &field.value);
        if field.never_index {
            // Never-indexed literal; an indexed name is fine, the value never
            // enters any table.
            let name_index = match found {
                Some(Match::Full(i) | Match::Name(i)) => Some(i),
                None => None,
            };
            self.literal(name_index, field, 4, 0x10, dst);
            return;
        }
        if let Some(Match::Full(index)) = found {
            encode_int(index, 7, 0x80, dst);
            return;
        }
        let name_index = match found {
            Some(Match::Name(i)) => Some(i),
            _ => None,
        };
        if entry_size(&field.name, &field.value) <= self.table.max_size() {
            self.literal(name_index, field, 6, 0x40, dst);
            self.table.insert(field.name.clone(), field.value.clone());
        } else {
            // Inserting it would only empty the table.
            self.literal(name_index, field, 4, 0x00, dst);
        }
    }

    fn literal(
        &self,
        name_index: Option<usize>,
        field: &Field,
        prefix: u8,
        first: u8,
        dst: &mut BytesMut,
    ) {
        match name_index {
            Some(index) => encode_int(index, prefix, first, dst),
            None => {
                dst.put_u8(first);
                encode_str(&field.name, self.huffman, dst);
            }
        }
        encode_str(&field.value, self.huffman, dst);
    }
}
