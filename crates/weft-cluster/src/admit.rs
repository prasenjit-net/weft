//! The admission hook (DESIGN.md section 11, "Admission").

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use sha2::{Digest, Sha256};

use crate::token::TokenError;

/// A route a client instance serves, such as a host name or service name.
/// Requests are sent to a route, and reach one of the clients serving it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RouteKey(Arc<str>);

impl RouteKey {
    /// The route as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for RouteKey {
    fn from(s: &str) -> Self {
        Self(s.into())
    }
}

impl From<String> for RouteKey {
    fn from(s: String) -> Self {
        Self(s.into())
    }
}

impl std::fmt::Display for RouteKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// What the node learned about the join token in HELLO.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenStatus {
    /// No token: the client's first connection, or it went back to the
    /// bootstrap address for full authentication.
    Absent,
    /// A valid, unrevoked token for this client session (and certificate).
    Valid,
    /// A token that failed the check.
    Invalid(TokenError),
}

/// A client's HELLO, with the node's verdict on its join token.
#[derive(Clone, Debug)]
pub struct Hello {
    /// Stable instance identity, for example `orders-svc/7`.
    pub client_id: String,
    /// Random per client process.
    pub session_id: [u8; 16],
    /// The most connections this client holds to the cluster.
    pub max_connections: u16,
    /// The join token's status.
    pub token: TokenStatus,
}

/// What the transport (TLS) established about the peer. The caller fills
/// it in from its TLS layer; the library never parses certificates.
#[derive(Clone, Debug, Default)]
pub struct TransportIdentity {
    /// The peer's leaf certificate, DER, if it presented one.
    pub certificate: Option<Bytes>,
    /// The identity the TLS layer verified, for example the certificate's
    /// subject name or SAN. For peer links this must be the dialing node's
    /// ID, checked against the cluster certificate authority by the TLS
    /// layer.
    pub name: Option<String>,
}

impl TransportIdentity {
    /// No TLS identity: plain TCP, or TLS without client certificates.
    pub fn none() -> Self {
        Self::default()
    }

    /// A verified identity with its certificate.
    pub fn verified(name: impl Into<String>, certificate: Option<Bytes>) -> Self {
        Self {
            certificate,
            name: Some(name.into()),
        }
    }

    /// SHA-256 of the certificate, which join tokens are bound to.
    pub fn certificate_hash(&self) -> Option<[u8; 32]> {
        self.certificate.as_ref().map(|c| Sha256::digest(c).into())
    }
}

/// The hook's answer for an admitted client.
#[derive(Clone, Debug, Default)]
pub struct Admission {
    /// Routes this client serves.
    pub routes: Vec<RouteKey>,
    /// Overrides the node's `request_timeout` for requests to this client.
    pub request_timeout: Option<Duration>,
}

/// The hook's refusal: the node closes with GOAWAY `ADMISSION_FAILED`.
#[derive(Clone, Debug, thiserror::Error)]
#[error("admission refused: {reason}")]
pub struct Reject {
    /// Why, for logs on the node. Not sent to the client.
    pub reason: String,
}

impl Reject {
    /// A refusal with a reason.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

/// Checks a client's identity and returns the routes it may serve.
///
/// Either the client ID must match the transport identity (for example the
/// mTLS certificate), or the join token must be valid; whether a valid
/// token alone is enough is this hook's decision. The node has already
/// checked the revocation list. The hook runs within the handshake timeout
/// and, with `revalidate_interval`, again for open connections.
pub trait Admit: Send + Sync + 'static {
    /// Admits or refuses one client connection.
    fn admit(
        &self,
        hello: &Hello,
        transport: &TransportIdentity,
    ) -> impl Future<Output = Result<Admission, Reject>> + Send;
}

impl<A: Admit> Admit for Arc<A> {
    fn admit(
        &self,
        hello: &Hello,
        transport: &TransportIdentity,
    ) -> impl Future<Output = Result<Admission, Reject>> + Send {
        (**self).admit(hello, transport)
    }
}

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// [`Admit`] behind a pointer.
pub(crate) trait DynAdmit: Send + Sync + 'static {
    fn admit<'a>(
        &'a self,
        hello: &'a Hello,
        transport: &'a TransportIdentity,
    ) -> BoxFuture<'a, Result<Admission, Reject>>;
}

impl<A: Admit> DynAdmit for A {
    fn admit<'a>(
        &'a self,
        hello: &'a Hello,
        transport: &'a TransportIdentity,
    ) -> BoxFuture<'a, Result<Admission, Reject>> {
        Box::pin(Admit::admit(self, hello, transport))
    }
}
