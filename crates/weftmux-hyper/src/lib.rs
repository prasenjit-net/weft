//! hyper glue for Weft (DESIGN.md section 9, "weftmux-hyper").
//!
//! Two sides, one per end of a Weft connection:
//!
//! - [`edge`]: next to the browsers. [`Forwarder`] sends each request over
//!   Weft and turns Weft errors into HTTP statuses. Upgrade and CONNECT
//!   requests become tunnels joined to hyper's upgraded connection.
//! - [`origin`]: next to the service. [`UpstreamProxy`] answers inbound
//!   requests by proxying them to an HTTP/1.1 upstream, tunnels included;
//!   [`serve`] answers them with any tower service instead.

#![forbid(unsafe_code)]

use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::combinators::UnsyncBoxBody;

pub mod edge;
pub mod origin;

pub use edge::Forwarder;
pub use origin::{UpstreamProxy, serve};
pub use weftmux_core::BoxError;

/// The body type the adapters return.
pub type ProxyBody = UnsyncBoxBody<Bytes, BoxError>;

/// Boxes any body into a [`ProxyBody`].
pub fn boxed<B>(body: B) -> ProxyBody
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    body.map_err(Into::into).boxed_unsync()
}

/// A response with an empty body and this status.
pub fn status_response(status: http::StatusCode) -> http::Response<ProxyBody> {
    let mut res = http::Response::new(boxed(http_body_util::Empty::new()));
    *res.status_mut() = status;
    res
}

/// True for CONNECT and for requests that ask for an Upgrade.
pub fn is_tunnel_request<B>(req: &http::Request<B>) -> bool {
    req.method() == http::Method::CONNECT || req.headers().contains_key(http::header::UPGRADE)
}

/// The first token of an `Upgrade` header, which a Weft tunnel carries.
pub(crate) fn upgrade_token(headers: &http::HeaderMap) -> Option<String> {
    let value = headers.get(http::header::UPGRADE)?.to_str().ok()?;
    Some(value.split(',').next()?.trim().to_owned()).filter(|t| !t.is_empty())
}

/// The README's examples, compiled as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
