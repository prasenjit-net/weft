//! Loads the shared vector files in `spec/vectors/`.

use std::collections::BTreeMap;
use std::path::PathBuf;

/// One vector: its `[id]` and its `key value` lines, in order.
#[derive(Debug, Clone)]
pub(crate) struct Vector {
    pub(crate) id: String,
    pub(crate) lines: Vec<(String, String)>,
}

impl Vector {
    /// The first value for `key`.
    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.lines
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// Every value for `key`, in order.
    pub(crate) fn all(&self, key: &str) -> Vec<&str> {
        self.lines
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
            .collect()
    }

    /// All `hex` lines, concatenated into bytes.
    pub(crate) fn bytes(&self) -> Vec<u8> {
        self.all("hex")
            .iter()
            .flat_map(|line| line.split_whitespace())
            .map(|b| u8::from_str_radix(b, 16).expect("hex byte"))
            .collect()
    }
}

/// Parses `spec/vectors/<name>`.
pub(crate) fn load(name: &str) -> BTreeMap<String, Vector> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors")
        .join(name);
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let mut out = BTreeMap::new();
    let mut current: Option<Vector> = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(id) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            if let Some(v) = current.take() {
                out.insert(v.id.clone(), v);
            }
            current = Some(Vector {
                id: id.to_owned(),
                lines: Vec::new(),
            });
            continue;
        }
        let (key, value) = line.split_once(' ').unwrap_or((line, ""));
        current
            .as_mut()
            .expect("line before the first [id]")
            .lines
            .push((key.to_owned(), value.to_owned()));
    }
    if let Some(v) = current.take() {
        out.insert(v.id.clone(), v);
    }
    out
}
