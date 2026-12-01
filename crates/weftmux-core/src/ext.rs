//! Types carried in request and response extensions.

use std::fmt;
use std::sync::Arc;

/// The Upgrade token of a tunnel request, carried as `:protocol` (for
/// example `websocket`). Inbound Upgrade requests carry it in their
/// extensions; set it on an outgoing request to choose the token instead of
/// taking the first one from its `Upgrade` header.
pub use weftmux_proto::head::Protocol;

/// Receives informational (1xx) responses to a request.
///
/// Put one in a request's extensions before
/// [`Handle::send_request`](crate::Handle::send_request); it is called for
/// every 100, 102, 103, or other 1xx response that arrives before the final
/// one, on the connection's driver task, so keep it cheap.
#[derive(Clone)]
pub struct OnInformational(Arc<dyn Fn(http::Response<()>) + Send + Sync>);

impl OnInformational {
    /// Wraps a callback.
    pub fn new(f: impl Fn(http::Response<()>) + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }

    pub(crate) fn call(&self, res: http::Response<()>) {
        (self.0)(res);
    }
}

impl fmt::Debug for OnInformational {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OnInformational")
    }
}
