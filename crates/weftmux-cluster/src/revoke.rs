//! The cluster's revocation list (DESIGN.md section 11, "Revocation").
//!
//! Join tokens are stateless and admitted connections live for hours, so
//! revoking a client in the identity system alone is not enough. Entries
//! travel through gossip, and every node that learns one publishes it
//! again under its own name, so an entry outlives the node that issued it.
//! Every node checks the list at admission and on every join token, and
//! closes matching connections with GOAWAY `ADMISSION_FAILED` (W-CLU-07).

use std::collections::HashMap;
use std::time::Duration;

use crate::wire::{esc, hex, unesc, unhex};

/// What is revoked.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Revocation {
    /// Every session of a client ID, until lifted.
    Client(String),
    /// One session; the entry expires when its tokens are dead anyway.
    Session([u8; 16]),
}

impl Revocation {
    /// Revokes every session of `client_id`.
    pub fn client(client_id: impl Into<String>) -> Self {
        Self::Client(client_id.into())
    }

    /// Revokes one session.
    pub fn session(session_id: [u8; 16]) -> Self {
        Self::Session(session_id)
    }

    pub(crate) fn key(&self) -> String {
        match self {
            Self::Client(id) => format!("r:c:{}", esc(id)),
            Self::Session(s) => format!("r:s:{}", hex(s)),
        }
    }

    fn from_key(key: &str) -> Option<Self> {
        if let Some(id) = key.strip_prefix("r:c:") {
            return Some(Self::Client(unesc(id)?));
        }
        key.strip_prefix("r:s:").and_then(unhex).map(Self::Session)
    }
}

/// How long a lifted entry is kept, so the lift reaches every node before
/// the entry disappears.
pub(crate) const LIFT_KEEP: Duration = Duration::from_secs(3600);

/// One revocation, as published in gossip.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) target: Revocation,
    pub(crate) reason: String,
    /// When it was issued, Unix ms; the latest entry for a target wins.
    pub(crate) issued_ms: u64,
    /// When it stops applying, Unix ms; 0 for never.
    pub(crate) expires_ms: u64,
    pub(crate) lifted: bool,
}

impl Entry {
    pub(crate) fn value(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.issued_ms,
            self.expires_ms,
            u8::from(self.lifted),
            esc(&self.reason)
        )
    }

    pub(crate) fn parse(key: &str, value: &str) -> Option<Self> {
        let target = Revocation::from_key(key)?;
        let mut parts = value.splitn(4, '|');
        Some(Self {
            target,
            issued_ms: parts.next()?.parse().ok()?,
            expires_ms: parts.next()?.parse().ok()?,
            lifted: parts.next()? == "1",
            reason: unesc(parts.next()?)?,
        })
    }

    fn expired(&self, now_ms: u64) -> bool {
        self.expires_ms != 0 && now_ms >= self.expires_ms
    }
}

/// Every entry the directory knows, latest per target.
#[derive(Clone, Debug, Default)]
pub(crate) struct RevocationList {
    entries: HashMap<Revocation, Entry>,
}

impl RevocationList {
    /// Keeps `e` if it is newer than what is known for its target.
    pub(crate) fn merge(&mut self, e: Entry) {
        match self.entries.get(&e.target) {
            Some(known) if known.issued_ms >= e.issued_ms => {}
            _ => {
                self.entries.insert(e.target.clone(), e);
            }
        }
    }

    /// The entry revoking this client session, if any.
    pub(crate) fn revoked(
        &self,
        client_id: &str,
        session: &[u8; 16],
        now_ms: u64,
    ) -> Option<&Entry> {
        [
            Revocation::Client(client_id.to_owned()),
            Revocation::Session(*session),
        ]
        .iter()
        .filter_map(|t| self.entries.get(t))
        .find(|e| !e.lifted && !e.expired(now_ms))
    }

    /// Entries still worth publishing at `now_ms`.
    pub(crate) fn live(&self, now_ms: u64) -> impl Iterator<Item = &Entry> {
        self.entries.values().filter(move |e| !e.expired(now_ms))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(target: Revocation, issued_ms: u64, expires_ms: u64, lifted: bool) -> Entry {
        Entry {
            target,
            reason: "rotated | 100%".into(),
            issued_ms,
            expires_ms,
            lifted,
        }
    }

    #[test]
    fn w_clu_07_entries_round_trip_through_gossip_values() {
        for target in [
            Revocation::client("orders|svc,7%"),
            Revocation::session([0xAB; 16]),
        ] {
            let e = entry(target, 5, 9, true);
            assert_eq!(Entry::parse(&e.target.key(), &e.value()), Some(e));
        }
        assert_eq!(Entry::parse("r:x:1", "1|0|0|r"), None);
    }

    #[test]
    fn w_clu_07_latest_entry_wins_and_sessions_expire() {
        let mut list = RevocationList::default();
        let s = [1; 16];
        list.merge(entry(Revocation::client("c"), 10, 0, false));
        assert!(list.revoked("c", &s, 100).is_some());
        // An older lift does not undo a newer revocation.
        list.merge(entry(Revocation::client("c"), 5, 0, true));
        assert!(list.revoked("c", &s, 100).is_some());
        list.merge(entry(Revocation::client("c"), 20, 0, true));
        assert!(list.revoked("c", &s, 100).is_none());

        list.merge(entry(Revocation::session(s), 30, 50, false));
        assert!(list.revoked("other", &s, 40).is_some());
        assert!(list.revoked("other", &s, 50).is_none());
        assert_eq!(list.live(60).count(), 1);
    }
}
