//! The HPACK static and dynamic tables (RFC 7541 section 2.3 and 4).

use std::collections::VecDeque;

use bytes::Bytes;

use super::tables::STATIC_TABLE;

/// Per-entry overhead counted in the table size (RFC 7541 section 4.1).
pub(crate) const ENTRY_OVERHEAD: usize = 32;

/// Number of static entries.
pub(crate) const STATIC_LEN: usize = STATIC_TABLE.len();

/// Size of an entry as counted by HPACK.
pub(crate) fn entry_size(name: &[u8], value: &[u8]) -> usize {
    name.len() + value.len() + ENTRY_OVERHEAD
}

/// The dynamic table, newest entry first.
#[derive(Debug, Default)]
pub(crate) struct DynamicTable {
    entries: VecDeque<(Bytes, Bytes)>,
    size: usize,
    max_size: usize,
}

impl DynamicTable {
    pub(crate) fn new(max_size: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            size: 0,
            max_size,
        }
    }

    pub(crate) fn max_size(&self) -> usize {
        self.max_size
    }

    pub(crate) fn size(&self) -> usize {
        self.size
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Changes the maximum size, evicting as needed.
    pub(crate) fn set_max_size(&mut self, max_size: usize) {
        self.max_size = max_size;
        self.evict_to(max_size);
    }

    /// Inserts an entry. An entry larger than the table empties it and is
    /// not added (RFC 7541 section 4.4).
    pub(crate) fn insert(&mut self, name: Bytes, value: Bytes) {
        let size = entry_size(&name, &value);
        if size > self.max_size {
            self.entries.clear();
            self.size = 0;
            return;
        }
        self.evict_to(self.max_size - size);
        self.size += size;
        self.entries.push_front((name, value));
    }

    fn evict_to(&mut self, target: usize) {
        while self.size > target {
            match self.entries.pop_back() {
                Some((n, v)) => self.size -= entry_size(&n, &v),
                None => {
                    self.size = 0;
                    break;
                }
            }
        }
    }

    /// Entry by its combined index (static entries first, 1-based).
    pub(crate) fn get(&self, index: usize) -> Option<(Bytes, Bytes)> {
        if index == 0 {
            return None;
        }
        if index <= STATIC_LEN {
            return STATIC_TABLE.get(index - 1).map(|(n, v)| {
                (
                    Bytes::from_static(n.as_bytes()),
                    Bytes::from_static(v.as_bytes()),
                )
            });
        }
        self.entries.get(index - STATIC_LEN - 1).cloned()
    }

    /// Finds the best index for a field: an exact match if one exists, else
    /// a name match. Static entries are preferred, as in the RFC examples.
    pub(crate) fn find(&self, name: &[u8], value: &[u8]) -> Option<Match> {
        let mut name_match = None;
        for (i, (n, v)) in STATIC_TABLE.iter().enumerate() {
            if n.as_bytes() == name {
                if v.as_bytes() == value {
                    return Some(Match::Full(i + 1));
                }
                name_match.get_or_insert(i + 1);
            }
        }
        for (i, (n, v)) in self.entries.iter().enumerate() {
            if &n[..] == name {
                if &v[..] == value {
                    return Some(Match::Full(STATIC_LEN + i + 1));
                }
                name_match.get_or_insert(STATIC_LEN + i + 1);
            }
        }
        name_match.map(Match::Name)
    }
}

/// A table lookup result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Match {
    /// Name and value match this index.
    Full(usize),
    /// Only the name matches this index.
    Name(usize),
}
