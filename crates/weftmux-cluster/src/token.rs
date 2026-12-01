//! Join tokens (DESIGN.md section 11, "Join tokens").
//!
//! A join token lets any node admit a client's further connections with a
//! cheap check instead of full authentication. It is an expiry time plus an
//! HMAC-SHA256 over the client ID, session ID, and expiry, under a key every
//! node shares, so any node can verify it without shared state. When the
//! client connected with a certificate, the MAC also covers the
//! certificate's SHA-256 hash, and the token is accepted only over a
//! connection presenting the same certificate (W-CLU-05).
//!
//! The token also carries when its session was first admitted anywhere in
//! the cluster, under the MAC. Every node admitting the session with the
//! token publishes that same time, so all nodes compare the same values
//! when two sessions share a client ID (W-CLU-08).
//!
//! Wire layout, 50 bytes:
//!
//! | Field | Size |
//! | --- | --- |
//! | `version` (1) | 1 byte |
//! | `flags` (bit 0: bound to a certificate) | 1 byte |
//! | `expiry`, Unix seconds | 8 bytes |
//! | `first_admitted`, Unix milliseconds | 8 bytes |
//! | HMAC-SHA256 | 32 bytes |

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{BufMut, Bytes, BytesMut};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

/// Length of an encoded token.
pub const TOKEN_LEN: usize = 50;
const VERSION: u8 = 1;
const BOUND: u8 = 1;
const DOMAIN: &[u8] = b"weft-join-token/1\0";

/// Where a node reads the time. Join-token expiry is the only thing that
/// compares clocks between nodes, within `token_skew` (DESIGN.md
/// section 11, "Node clocks drift apart").
pub trait Clock: Send + Sync + 'static {
    /// The current wall-clock time.
    fn now(&self) -> SystemTime;
}

/// The system clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

impl<F: Fn() -> SystemTime + Send + Sync + 'static> Clock for F {
    fn now(&self) -> SystemTime {
        self()
    }
}

/// Unix milliseconds of `t`, 0 before the epoch.
pub(crate) fn unix_ms(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u128::from(u64::MAX)) as u64)
}

/// The key that signs join tokens, shared by every node, with the previous
/// key kept during a rotation.
#[derive(Clone)]
pub struct ClusterKey {
    current: Arc<[u8]>,
    previous: Option<Arc<[u8]>>,
}

impl std::fmt::Debug for ClusterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterKey")
            .field("rotating", &self.previous.is_some())
            .finish_non_exhaustive()
    }
}

/// A key shorter than 16 bytes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a cluster key must be at least 16 bytes")]
pub struct WeakKey;

impl ClusterKey {
    /// A key of at least 16 random bytes (32 recommended).
    pub fn new(key: impl AsRef<[u8]>) -> Result<Self, WeakKey> {
        let key = key.as_ref();
        if key.len() < 16 {
            return Err(WeakKey);
        }
        Ok(Self {
            current: key.into(),
            previous: None,
        })
    }

    /// Also accepts tokens signed with `previous`, so the key can be
    /// rotated without disruption: deploy the new key with the old one as
    /// `previous`, and drop it after one token lifetime.
    pub fn with_previous(mut self, previous: impl AsRef<[u8]>) -> Result<Self, WeakKey> {
        let previous = previous.as_ref();
        if previous.len() < 16 {
            return Err(WeakKey);
        }
        self.previous = Some(previous.into());
        Ok(self)
    }
}

/// Why a token was not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TokenError {
    /// Wrong length or version.
    #[error("malformed join token")]
    Malformed,
    /// Not signed by the current or previous key for this client session.
    #[error("join token signature does not match")]
    BadSignature,
    /// Past its expiry plus `token_skew`.
    #[error("join token expired")]
    Expired,
    /// Bound to a certificate this connection did not present.
    #[error("join token is bound to another certificate")]
    WrongCertificate,
}

/// Issues and checks join tokens.
#[derive(Clone, Debug)]
pub struct JoinTokens {
    key: ClusterKey,
    ttl: Duration,
    skew: Duration,
}

/// What a token is about.
#[derive(Clone, Copy, Debug)]
pub struct TokenSubject<'a> {
    /// The client ID from HELLO.
    pub client_id: &'a str,
    /// The session ID from HELLO.
    pub session_id: &'a [u8; 16],
    /// SHA-256 of the certificate the client presented on this connection.
    pub certificate: Option<&'a [u8; 32]>,
}

impl JoinTokens {
    /// Tokens signed with `key`, valid for `ttl`, accepted up to `skew`
    /// past expiry.
    pub fn new(key: ClusterKey, ttl: Duration, skew: Duration) -> Self {
        Self { key, ttl, skew }
    }

    /// The token lifetime.
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// A fresh token for `subject`, expiring `ttl` after `now`, with its
    /// lifetime in whole seconds for PLACEMENT's `token_ttl`.
    /// `first_admitted` is when the session was first admitted anywhere,
    /// in Unix milliseconds.
    pub fn issue(
        &self,
        subject: TokenSubject<'_>,
        first_admitted: u64,
        now: SystemTime,
    ) -> (Bytes, u32) {
        let now_s = unix_ms(now) / 1000;
        let ttl = self.ttl.as_secs().max(1);
        let expiry = now_s.saturating_add(ttl);
        let flags = if subject.certificate.is_some() {
            BOUND
        } else {
            0
        };
        let mac = mac(&self.key.current, flags, expiry, first_admitted, subject)
            .finalize()
            .into_bytes();
        let mut out = BytesMut::with_capacity(TOKEN_LEN);
        out.put_u8(VERSION);
        out.put_u8(flags);
        out.put_u64(expiry);
        out.put_u64(first_admitted);
        out.put_slice(&mac);
        (out.freeze(), ttl.min(u64::from(u32::MAX)) as u32)
    }

    /// Checks `token` for `subject` at `now`, and returns when the session
    /// was first admitted (Unix milliseconds). The signature is compared in
    /// constant time. Revocation is checked separately.
    pub fn verify(
        &self,
        token: &[u8],
        subject: TokenSubject<'_>,
        now: SystemTime,
    ) -> Result<u64, TokenError> {
        let [version, flags, rest @ ..] = token else {
            return Err(TokenError::Malformed);
        };
        if token.len() != TOKEN_LEN || *version != VERSION || flags & !BOUND != 0 {
            return Err(TokenError::Malformed);
        }
        let (expiry, rest) = rest.split_at(8);
        let (first, tag) = rest.split_at(8);
        let expiry = u64::from_be_bytes(expiry.try_into().map_err(|_| TokenError::Malformed)?);
        let first = u64::from_be_bytes(first.try_into().map_err(|_| TokenError::Malformed)?);
        let bound = flags & BOUND != 0;
        // A bound token is valid only with the same certificate; an unbound
        // one was issued over a connection without one.
        let subject = match (bound, subject.certificate) {
            (true, None) => return Err(TokenError::WrongCertificate),
            (false, Some(_)) => TokenSubject {
                certificate: None,
                ..subject
            },
            _ => subject,
        };
        let keys = std::iter::once(&self.key.current).chain(self.key.previous.as_ref());
        let mut signed = false;
        for key in keys {
            if mac(key, *flags, expiry, first, subject)
                .verify_slice(tag)
                .is_ok()
            {
                signed = true;
                break;
            }
        }
        if !signed {
            return Err(if bound {
                // Either forged, or presented with another certificate:
                // the two cannot be told apart, and both are refused.
                TokenError::WrongCertificate
            } else {
                TokenError::BadSignature
            });
        }
        let now_s = unix_ms(now) / 1000;
        if now_s > expiry.saturating_add(self.skew.as_secs()) {
            return Err(TokenError::Expired);
        }
        Ok(first)
    }
}

fn mac(key: &[u8], flags: u8, expiry: u64, first: u64, s: TokenSubject<'_>) -> Hmac<Sha256> {
    // Any key length is valid for HMAC; ClusterKey enforces at least 16.
    #[allow(clippy::expect_used)]
    let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC takes any key length");
    m.update(DOMAIN);
    m.update(&[flags]);
    m.update(&expiry.to_be_bytes());
    m.update(&first.to_be_bytes());
    m.update(s.session_id);
    m.update(&[s.client_id.len().min(255) as u8]);
    m.update(s.client_id.as_bytes());
    if let Some(cert) = s.certificate {
        m.update(cert);
    }
    m
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens() -> JoinTokens {
        JoinTokens::new(
            ClusterKey::new([1u8; 32]).unwrap(),
            Duration::from_secs(600),
            Duration::from_secs(30),
        )
    }

    fn subject<'a>(cert: Option<&'a [u8; 32]>) -> TokenSubject<'a> {
        TokenSubject {
            client_id: "orders-svc/7",
            session_id: &[9; 16],
            certificate: cert,
        }
    }

    fn at(s: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(s)
    }

    #[test]
    fn w_clu_05_round_trip_and_expiry_with_skew() {
        let t = tokens();
        let (tok, ttl) = t.issue(subject(None), 7, at(1_000_000));
        assert_eq!((tok.len(), ttl), (TOKEN_LEN, 600));
        assert_eq!(t.verify(&tok, subject(None), at(1_000_000)), Ok(7));
        // Expiry is at +600 s; 30 s of skew are allowed past it.
        assert_eq!(t.verify(&tok, subject(None), at(1_000_630)), Ok(7));
        assert_eq!(
            t.verify(&tok, subject(None), at(1_000_631)),
            Err(TokenError::Expired)
        );
    }

    #[test]
    fn w_clu_05_bound_to_the_session() {
        let t = tokens();
        let (tok, _) = t.issue(subject(None), 7, at(1_000_000));
        let other = TokenSubject {
            session_id: &[8; 16],
            ..subject(None)
        };
        assert_eq!(
            t.verify(&tok, other, at(1_000_000)),
            Err(TokenError::BadSignature)
        );
        let other = TokenSubject {
            client_id: "orders-svc/8",
            ..subject(None)
        };
        assert_eq!(
            t.verify(&tok, other, at(1_000_000)),
            Err(TokenError::BadSignature)
        );
        let mut forged = tok.to_vec();
        forged[13] ^= 1; // an earlier first admission
        assert_eq!(
            t.verify(&forged, subject(None), at(1_000_000)),
            Err(TokenError::BadSignature)
        );
        assert_eq!(
            t.verify(&tok[..41], subject(None), at(1_000_000)),
            Err(TokenError::Malformed)
        );
    }

    #[test]
    fn w_clu_05_bound_to_the_certificate() {
        let t = tokens();
        let cert = [5u8; 32];
        let (tok, _) = t.issue(subject(Some(&cert)), 7, at(1_000_000));
        assert_eq!(t.verify(&tok, subject(Some(&cert)), at(1_000_000)), Ok(7));
        assert_eq!(
            t.verify(&tok, subject(Some(&[6u8; 32])), at(1_000_000)),
            Err(TokenError::WrongCertificate)
        );
        assert_eq!(
            t.verify(&tok, subject(None), at(1_000_000)),
            Err(TokenError::WrongCertificate)
        );
        // A token issued without a certificate stays valid if the client
        // later presents one.
        let (plain, _) = t.issue(subject(None), 7, at(1_000_000));
        assert_eq!(t.verify(&plain, subject(Some(&cert)), at(1_000_000)), Ok(7));
    }

    #[test]
    fn w_clu_05_key_rotation() {
        let old = tokens();
        let (tok, _) = old.issue(subject(None), 7, at(1_000_000));
        let rotated = JoinTokens::new(
            ClusterKey::new([2u8; 32])
                .unwrap()
                .with_previous([1u8; 32])
                .unwrap(),
            Duration::from_secs(600),
            Duration::from_secs(30),
        );
        assert_eq!(rotated.verify(&tok, subject(None), at(1_000_000)), Ok(7));
        let dropped = JoinTokens::new(
            ClusterKey::new([2u8; 32]).unwrap(),
            Duration::from_secs(600),
            Duration::from_secs(30),
        );
        assert_eq!(
            dropped.verify(&tok, subject(None), at(1_000_000)),
            Err(TokenError::BadSignature)
        );
        assert_eq!(ClusterKey::new([0u8; 8]).unwrap_err(), WeakKey);
    }
}
