//! Mapping between `http` messages and Weft heads (DESIGN.md sections 4, 6, and 7).
//!
//! Encoding takes `http` values apart into an ordered field list:
//! pseudo-headers first, then regular fields. It strips what must not be sent
//! and refuses heads that break the rules. Decoding applies the same rules
//! strictly. Every decode failure is a stream error (`PROTOCOL_ERROR`)
//! reported with [`Scope::CurrentStream`](crate::Scope::CurrentStream).

use bytes::{Bytes, BytesMut};
use http::header::{self, HeaderMap, HeaderName, HeaderValue};
use http::uri::{Authority, PathAndQuery, Scheme};
use http::{Method, StatusCode, Uri, Version};

use crate::error::{Error, ErrorCode, Result};
use crate::frame::HeadersPrefix;
use crate::hpack::{self, Field};
use crate::settings::Settings;
use crate::validate::{
    SENSITIVE, SHORT_COOKIE, forbidden_in_trailers, is_connection_specific, valid_content_length,
    valid_name, valid_value,
};

fn invalid(reason: &'static str) -> Error {
    Error::current_stream(ErrorCode::PROTOCOL_ERROR, reason)
}

/// What a HEADERS frame carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadKind {
    /// A request.
    Request,
    /// A 1xx response other than 101.
    Informational,
    /// A final response, including 101 and 2xx to CONNECT.
    Response,
}

/// The codec used for a half's DATA frames.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BodyCodec {
    /// Bytes as they are.
    #[default]
    None,
    /// One zstd frame (DESIGN.md section 7).
    Zstd,
}

/// The HEADERS prefix with meaning attached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadPrefix {
    /// Request, informational, or final response.
    pub kind: HeadKind,
    /// HTTP version of the original message. Informational only.
    pub version: Version,
    /// Codec of this half's DATA frames.
    pub body_codec: BodyCodec,
}

impl HeadPrefix {
    /// Interprets a received prefix (W-HEAD-01). An unknown `kind` or
    /// `body_codec` is a stream error; an unknown version maps to HTTP/1.1.
    pub fn parse(raw: HeadersPrefix) -> Result<Self> {
        let kind = match raw.kind {
            0 => HeadKind::Request,
            1 => HeadKind::Informational,
            2 => HeadKind::Response,
            _ => return Err(invalid("unknown HEADERS kind")),
        };
        let body_codec = match raw.body_codec {
            0 => BodyCodec::None,
            1 => BodyCodec::Zstd,
            _ => return Err(invalid("unknown body codec")),
        };
        let version = match raw.http_version {
            1 => Version::HTTP_10,
            3 => Version::HTTP_2,
            4 => Version::HTTP_3,
            _ => Version::HTTP_11,
        };
        Ok(Self {
            kind,
            version,
            body_codec,
        })
    }

    /// The prefix as written on the wire.
    pub fn to_wire(self) -> HeadersPrefix {
        HeadersPrefix {
            kind: match self.kind {
                HeadKind::Request => 0,
                HeadKind::Informational => 1,
                HeadKind::Response => 2,
            },
            http_version: match self.version {
                Version::HTTP_10 => 1,
                Version::HTTP_11 => 2,
                Version::HTTP_2 => 3,
                Version::HTTP_3 => 4,
                _ => 0,
            },
            body_codec: match self.body_codec {
                BodyCodec::None => 0,
                BodyCodec::Zstd => 1,
            },
        }
    }

    /// `body_codec` must be none on informational heads, heads that end the
    /// half, and tunnel heads (W-HEAD-02). The caller checks responses that
    /// cannot have a body, since that depends on the request.
    pub fn check_body_codec(&self, end_stream: bool, tunnel: bool) -> Result<()> {
        if self.body_codec != BodyCodec::None
            && (self.kind == HeadKind::Informational || end_stream || tunnel)
        {
            return Err(invalid(
                "body codec set on a head that cannot have a coded body",
            ));
        }
        Ok(())
    }
}

/// The Upgrade token of a tunnel request, carried as `:protocol`
/// (for example `websocket`). Found in a decoded request's extensions.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Protocol(String);

impl Protocol {
    /// A protocol token; `None` if `token` is not a valid RFC 9110 token.
    pub fn new(token: &str) -> Option<Self> {
        let ok = !token.is_empty()
            && token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~/".contains(&b));
        ok.then(|| Self(token.to_owned()))
    }

    /// The token.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Head encoding options (from the connection config).
#[derive(Clone, Debug)]
pub struct HeadOptions {
    /// Split `cookie` into one field per crumb (DESIGN.md section 6).
    pub split_cookies: bool,
    /// Extra names to always send as never-indexed literals.
    pub sensitive_headers: Vec<HeaderName>,
    /// `:scheme` for requests whose URI has none, normally the scheme the
    /// browser used to reach the edge.
    pub default_scheme: Scheme,
}

impl Default for HeadOptions {
    fn default() -> Self {
        Self {
            split_cookies: false,
            sensitive_headers: Vec::new(),
            default_scheme: Scheme::HTTP,
        }
    }
}

impl HeadOptions {
    fn is_sensitive(&self, name: &HeaderName) -> bool {
        SENSITIVE.contains(&name.as_str()) || self.sensitive_headers.contains(name)
    }
}

/// Sum of `name + value + 32` over all fields (W-HEAD-12).
pub fn counted_size(fields: &[Field]) -> usize {
    fields.iter().map(Field::counted_size).sum()
}

/// The largest counted size this side may send:
/// `min(peer MAX_HEAD_SIZE, peer MAX_FRAME_SIZE - 16)` (W-HEAD-12).
pub fn send_limit(peer: &Settings) -> usize {
    peer.max_head_size
        .min(peer.max_frame_size.saturating_sub(16)) as usize
}

/// HPACK-encodes `fields` into `dst` if their counted size is within
/// `limit`. Over the limit, nothing is encoded and the HPACK state is
/// untouched; the error is `HEAD_TOO_LARGE` (W-HEAD-13).
pub fn encode_block(
    encoder: &mut hpack::Encoder,
    fields: &[Field],
    limit: usize,
    dst: &mut BytesMut,
) -> Result<()> {
    if counted_size(fields) > limit {
        return Err(Error::current_stream(
            ErrorCode::HEAD_TOO_LARGE,
            "head larger than the peer accepts",
        ));
    }
    encoder.encode(fields, dst);
    Ok(())
}

// ---------------------------------------------------------------- encoding

/// Fields for a request head. `tunnel` marks an Upgrade or CONNECT request
/// (W-HEAD-09, W-HEAD-10).
pub fn request_fields(
    parts: &http::request::Parts,
    tunnel: bool,
    opts: &HeadOptions,
) -> Result<Vec<Field>> {
    let mut out = Vec::with_capacity(parts.headers.len() + 5);
    let method = &parts.method;
    out.push(Field::new(
        ":method",
        Bytes::copy_from_slice(method.as_str().as_bytes()),
    ));
    let host = parts.headers.get(header::HOST).map(HeaderValue::as_bytes);
    let authority = parts
        .uri
        .authority()
        .map(|a| a.as_str().as_bytes())
        .or(host);
    if let Some(a) = authority
        && (!valid_value(a) || a.is_empty())
    {
        return Err(invalid("invalid authority"));
    }
    if *method == Method::CONNECT {
        if !tunnel {
            return Err(invalid("CONNECT must be sent as a tunnel"));
        }
        let a = authority.ok_or_else(|| invalid("CONNECT without an authority"))?;
        out.push(Field::new(":authority", Bytes::copy_from_slice(a)));
    } else {
        let scheme = parts.uri.scheme().unwrap_or(&opts.default_scheme);
        if *scheme != Scheme::HTTP && *scheme != Scheme::HTTPS {
            return Err(invalid(":scheme must be http or https"));
        }
        out.push(Field::new(
            ":scheme",
            Bytes::copy_from_slice(scheme.as_str().as_bytes()),
        ));
        let path = parts.uri.path_and_query().map_or("/", PathAndQuery::as_str);
        let path = if path.is_empty() { "/" } else { path };
        if !(path.starts_with('/') || (path == "*" && *method == Method::OPTIONS)) {
            return Err(invalid(":path must start with / (or be * for OPTIONS)"));
        }
        // Order as in RFC 7541 appendix C: :method, :scheme, :path, :authority.
        out.push(Field::new(":path", Bytes::copy_from_slice(path.as_bytes())));
        if let Some(a) = authority {
            out.push(Field::new(":authority", Bytes::copy_from_slice(a)));
        }
        if tunnel {
            let protocol = match parts.extensions.get::<Protocol>() {
                Some(p) => p.clone(),
                None => first_upgrade_token(&parts.headers)
                    .ok_or_else(|| invalid("tunnel request without a protocol"))?,
            };
            out.push(Field::new(
                ":protocol",
                Bytes::copy_from_slice(protocol.as_str().as_bytes()),
            ));
        }
    }
    regular_fields(&parts.headers, opts, false, &mut out)?;
    Ok(out)
}

fn first_upgrade_token(headers: &HeaderMap) -> Option<Protocol> {
    let value = headers.get(header::UPGRADE)?.to_str().ok()?;
    Protocol::new(value.split(',').next()?.trim())
}

/// Fields for a response head, and the kind it must be sent as.
/// `tunnel` marks a response that accepts a tunnel (W-HEAD-04).
pub fn response_fields(
    status: StatusCode,
    headers: &HeaderMap,
    tunnel: bool,
    opts: &HeadOptions,
) -> Result<(HeadKind, Vec<Field>)> {
    let code = status.as_u16();
    if code > 599 {
        return Err(invalid("status above 599"));
    }
    let kind = if status.is_informational() && code != 101 {
        HeadKind::Informational
    } else {
        HeadKind::Response
    };
    check_status(kind, code, tunnel)?;
    let mut out = Vec::with_capacity(headers.len() + 1);
    out.push(Field::new(
        ":status",
        Bytes::copy_from_slice(status.as_str().as_bytes()),
    ));
    regular_fields(headers, opts, false, &mut out)?;
    Ok((kind, out))
}

/// Fields for trailers. Fields that trailers may not carry are dropped
/// (W-HEAD-11).
pub fn trailer_fields(headers: &HeaderMap, opts: &HeadOptions) -> Result<Vec<Field>> {
    let mut out = Vec::with_capacity(headers.len());
    regular_fields(headers, opts, true, &mut out)?;
    Ok(out)
}

fn nominated_by_connection(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|t| t.trim().to_ascii_lowercase())
        .filter(|t| !t.is_empty())
        .collect()
}

fn regular_fields(
    headers: &HeaderMap,
    opts: &HeadOptions,
    trailers: bool,
    out: &mut Vec<Field>,
) -> Result<()> {
    let nominated = nominated_by_connection(headers);
    let mut content_length: Option<&HeaderValue> = None;
    for (name, value) in headers {
        let n = name.as_str();
        if n == "host" || is_connection_specific(n.as_bytes()) || nominated.iter().any(|t| t == n) {
            continue;
        }
        if trailers && forbidden_in_trailers(n.as_bytes()) {
            continue;
        }
        if n == "te" && value.as_bytes() != b"trailers" {
            continue;
        }
        if !valid_value(value.as_bytes()) {
            return Err(invalid("field value has leading or trailing whitespace"));
        }
        if name == header::CONTENT_LENGTH {
            if !valid_content_length(value.as_bytes()) {
                return Err(invalid("content-length is not a number"));
            }
            match content_length {
                Some(prev) if prev != value => {
                    return Err(invalid("conflicting content-length values"));
                }
                Some(_) => continue,
                None => content_length = Some(value),
            }
        }
        let name_bytes = Bytes::copy_from_slice(n.as_bytes());
        if name == header::COOKIE {
            let crumbs: Vec<&[u8]> = if opts.split_cookies {
                split_cookie(value.as_bytes())
            } else {
                vec![value.as_bytes()]
            };
            for crumb in crumbs {
                let never_index = value.is_sensitive() || crumb.len() < SHORT_COOKIE;
                out.push(Field {
                    name: name_bytes.clone(),
                    value: Bytes::copy_from_slice(crumb),
                    never_index,
                });
            }
            continue;
        }
        out.push(Field {
            name: name_bytes,
            value: Bytes::copy_from_slice(value.as_bytes()),
            never_index: value.is_sensitive() || opts.is_sensitive(name),
        });
    }
    Ok(())
}

fn split_cookie(value: &[u8]) -> Vec<&[u8]> {
    let mut crumbs = Vec::new();
    let mut rest = value;
    while let Some(i) = rest.windows(2).position(|w| w == b"; ") {
        let (crumb, tail) = rest.split_at(i);
        crumbs.push(crumb);
        rest = tail.get(2..).unwrap_or_default();
    }
    crumbs.push(rest);
    crumbs
}

fn check_status(kind: HeadKind, code: u16, tunnel: bool) -> Result<()> {
    match kind {
        HeadKind::Informational if (100..200).contains(&code) && code != 101 && !tunnel => Ok(()),
        HeadKind::Informational => Err(invalid("informational head must carry 1xx other than 101")),
        HeadKind::Response if code == 101 && tunnel => Ok(()),
        HeadKind::Response if code == 101 => Err(invalid("101 is only sent to accept a tunnel")),
        HeadKind::Response if !(200..=599).contains(&code) => {
            Err(invalid("final response status out of range"))
        }
        HeadKind::Response if tunnel && !(200..300).contains(&code) => {
            Err(invalid("a tunnel is accepted only with 101 or 2xx"))
        }
        HeadKind::Response => Ok(()),
        HeadKind::Request => Err(invalid("a response cannot use the request kind")),
    }
}

// ---------------------------------------------------------------- decoding

/// Collects regular fields into a header map, enforcing the receive rules.
#[derive(Default)]
struct Regular {
    headers: HeaderMap,
    cookies: Vec<Bytes>,
    cookie_sensitive: bool,
    seen_content_length: bool,
}

impl Regular {
    fn add(&mut self, field: Field, trailers: bool) -> Result<()> {
        let n = &field.name[..];
        if !valid_name(n) {
            return Err(invalid("invalid field name"));
        }
        if !valid_value(&field.value) {
            return Err(invalid("invalid field value"));
        }
        if n == b"host" || is_connection_specific(n) {
            return Err(invalid("connection-specific or host field received"));
        }
        if trailers && forbidden_in_trailers(n) {
            return Err(invalid("field not allowed in trailers"));
        }
        if n == b"te" && &field.value[..] != b"trailers" {
            return Err(invalid("te other than trailers"));
        }
        if n == b"content-length" {
            if self.seen_content_length || !valid_content_length(&field.value) {
                return Err(invalid("invalid or repeated content-length"));
            }
            self.seen_content_length = true;
        }
        if n == b"cookie" {
            self.cookie_sensitive |= field.never_index;
            self.cookies.push(field.value);
            return Ok(());
        }
        let name = HeaderName::from_bytes(n).map_err(|_| invalid("invalid field name"))?;
        let mut value = HeaderValue::from_maybe_shared(field.value)
            .map_err(|_| invalid("invalid field value"))?;
        value.set_sensitive(field.never_index);
        self.headers.append(name, value);
        Ok(())
    }

    fn finish(mut self) -> Result<HeaderMap> {
        if !self.cookies.is_empty() {
            let joined = self.cookies.join(&b"; "[..]);
            let mut value = HeaderValue::from_maybe_shared(Bytes::from(joined))
                .map_err(|_| invalid("invalid cookie"))?;
            value.set_sensitive(self.cookie_sensitive);
            self.headers.insert(header::COOKIE, value);
        }
        Ok(self.headers)
    }
}

fn is_pseudo(field: &Field) -> bool {
    field.name.first() == Some(&b':')
}

fn set_once(slot: &mut Option<Bytes>, value: Bytes) -> Result<()> {
    if slot.is_some() {
        return Err(invalid("repeated pseudo-header"));
    }
    if !valid_value(&value) {
        return Err(invalid("invalid pseudo-header value"));
    }
    *slot = Some(value);
    Ok(())
}

/// Builds a request from a decoded field list (W-HEAD-03, W-HEAD-09,
/// W-HEAD-10). A tunnel request carries its `:protocol` as a [`Protocol`]
/// extension.
pub fn decode_request(
    fields: Vec<Field>,
    version: Version,
    tunnel: bool,
) -> Result<http::Request<()>> {
    let (mut method, mut scheme, mut authority, mut path, mut protocol) =
        (None, None, None, None, None);
    let mut regular = Regular::default();
    let mut in_regular = false;
    for field in fields {
        if is_pseudo(&field) {
            if in_regular {
                return Err(invalid("pseudo-header after a regular field"));
            }
            let slot = match &field.name[..] {
                b":method" => &mut method,
                b":scheme" => &mut scheme,
                b":authority" => &mut authority,
                b":path" => &mut path,
                b":protocol" => &mut protocol,
                _ => return Err(invalid("unknown pseudo-header")),
            };
            set_once(slot, field.value)?;
        } else {
            in_regular = true;
            regular.add(field, false)?;
        }
    }
    let method = Method::from_bytes(&method.ok_or_else(|| invalid("missing :method"))?)
        .map_err(|_| invalid("invalid :method"))?;
    let authority = authority
        .map(|a| Authority::from_maybe_shared(a).map_err(|_| invalid("invalid :authority")))
        .transpose()?;
    let mut headers = regular.finish()?;
    let mut extensions = http::Extensions::new();
    let uri = if method == Method::CONNECT {
        if !tunnel {
            return Err(invalid("CONNECT without the TUNNEL flag"));
        }
        if scheme.is_some() || path.is_some() || protocol.is_some() {
            return Err(invalid(
                "CONNECT must not carry :scheme, :path, or :protocol",
            ));
        }
        let authority = authority.ok_or_else(|| invalid("CONNECT without :authority"))?;
        let mut parts = http::uri::Parts::default();
        parts.authority = Some(authority);
        Uri::from_parts(parts).map_err(|_| invalid("invalid CONNECT target"))?
    } else {
        match (tunnel, protocol) {
            (true, Some(p)) => {
                let p = std::str::from_utf8(&p)
                    .ok()
                    .and_then(Protocol::new)
                    .ok_or_else(|| invalid("invalid :protocol"))?;
                extensions.insert(p);
            }
            (true, None) => return Err(invalid("tunnel request without :protocol")),
            (false, Some(_)) => return Err(invalid(":protocol on a request that is not a tunnel")),
            (false, None) => {}
        }
        let scheme = scheme.ok_or_else(|| invalid("missing :scheme"))?;
        let scheme = match &scheme[..] {
            b"http" => Scheme::HTTP,
            b"https" => Scheme::HTTPS,
            _ => return Err(invalid(":scheme must be http or https")),
        };
        let path = path.ok_or_else(|| invalid("missing :path"))?;
        if &path[..] == b"*" {
            if method != Method::OPTIONS {
                return Err(invalid(":path * is only for OPTIONS"));
            }
            // An asterisk-form target has no room for the authority; keep it
            // as a Host header so the edge can still write one.
            if let Some(a) = &authority {
                let host =
                    HeaderValue::from_str(a.as_str()).map_err(|_| invalid("invalid :authority"))?;
                headers.insert(header::HOST, host);
            }
            Uri::from_static("*")
        } else {
            if path.first() != Some(&b'/') {
                return Err(invalid(":path must start with /"));
            }
            let path =
                PathAndQuery::from_maybe_shared(path).map_err(|_| invalid("invalid :path"))?;
            let mut parts = http::uri::Parts::default();
            if let Some(a) = authority {
                parts.scheme = Some(scheme);
                parts.authority = Some(a);
            }
            parts.path_and_query = Some(path);
            Uri::from_parts(parts).map_err(|_| invalid("invalid request target"))?
        }
    };
    let mut req = http::Request::new(());
    *req.method_mut() = method;
    *req.uri_mut() = uri;
    *req.version_mut() = version;
    *req.headers_mut() = headers;
    *req.extensions_mut() = extensions;
    Ok(req)
}

/// Builds a response from a decoded field list (W-HEAD-04).
pub fn decode_response(
    fields: Vec<Field>,
    kind: HeadKind,
    version: Version,
    tunnel: bool,
) -> Result<http::Response<()>> {
    let mut status = None;
    let mut regular = Regular::default();
    let mut in_regular = false;
    for field in fields {
        if is_pseudo(&field) {
            if in_regular {
                return Err(invalid("pseudo-header after a regular field"));
            }
            if &field.name[..] != b":status" {
                return Err(invalid("unknown pseudo-header in a response"));
            }
            set_once(&mut status, field.value)?;
        } else {
            in_regular = true;
            regular.add(field, false)?;
        }
    }
    let status = status.ok_or_else(|| invalid("missing :status"))?;
    if status.len() != 3 || !status.iter().all(u8::is_ascii_digit) {
        return Err(invalid(":status must be three digits"));
    }
    let status = StatusCode::from_bytes(&status).map_err(|_| invalid("invalid :status"))?;
    if status.as_u16() > 599 {
        return Err(invalid("status above 599"));
    }
    check_status(kind, status.as_u16(), tunnel)?;
    let mut res = http::Response::new(());
    *res.status_mut() = status;
    *res.version_mut() = version;
    *res.headers_mut() = regular.finish()?;
    Ok(res)
}

/// Builds trailers from a decoded field list (W-HEAD-11).
pub fn decode_trailers(fields: Vec<Field>) -> Result<HeaderMap> {
    let mut regular = Regular::default();
    for field in fields {
        if is_pseudo(&field) {
            return Err(invalid("pseudo-header in trailers"));
        }
        regular.add(field, true)?;
    }
    regular.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(fields: &[Field]) -> Vec<String> {
        fields
            .iter()
            .map(|f| String::from_utf8_lossy(&f.name).into_owned())
            .collect()
    }

    fn request(builder: http::request::Builder) -> http::request::Parts {
        builder.body(()).unwrap().into_parts().0
    }

    #[test]
    fn w_head_07_strips_connection_specific_fields() {
        let parts = request(
            http::Request::get("http://example.com/a?b")
                .header("connection", "keep-alive, x-hop")
                .header("keep-alive", "timeout=5")
                .header("x-hop", "1")
                .header("transfer-encoding", "chunked")
                .header("te", "gzip")
                .header("host", "ignored.example")
                .header("x-kept", "yes"),
        );
        let fields = request_fields(&parts, false, &HeadOptions::default()).unwrap();
        assert_eq!(
            names(&fields),
            [":method", ":scheme", ":path", ":authority", "x-kept"]
        );
        assert_eq!(&fields[2].value[..], b"/a?b");
        assert_eq!(&fields[3].value[..], b"example.com");
    }

    #[test]
    fn w_head_03_host_folds_into_authority() {
        let parts = request(http::Request::get("/x").header("host", "h.example:8080"));
        let fields = request_fields(&parts, false, &HeadOptions::default()).unwrap();
        let req = decode_request(fields, Version::HTTP_11, false).unwrap();
        assert_eq!(req.uri(), "http://h.example:8080/x");
        assert!(req.headers().get("host").is_none());
    }

    #[test]
    fn w_head_08_content_length_rules() {
        let opts = HeadOptions::default();
        let same = request(
            http::Request::post("/")
                .header("content-length", "5")
                .header("content-length", "5"),
        );
        assert_eq!(request_fields(&same, false, &opts).unwrap().len(), 4);
        let diff = request(
            http::Request::post("/")
                .header("content-length", "5")
                .header("content-length", "6"),
        );
        assert!(request_fields(&diff, false, &opts).is_err());
        let fields = vec![
            Field::new(":method", "POST"),
            Field::new(":scheme", "http"),
            Field::new(":path", "/"),
            Field::new("content-length", "5"),
            Field::new("content-length", "5"),
        ];
        assert!(decode_request(fields, Version::HTTP_11, false).is_err());
    }

    #[test]
    fn w_head_04_status_rules() {
        let opts = HeadOptions::default();
        let h = HeaderMap::new();
        assert_eq!(
            response_fields(StatusCode::CONTINUE, &h, false, &opts)
                .unwrap()
                .0,
            HeadKind::Informational
        );
        assert!(response_fields(StatusCode::SWITCHING_PROTOCOLS, &h, false, &opts).is_err());
        assert_eq!(
            response_fields(StatusCode::SWITCHING_PROTOCOLS, &h, true, &opts)
                .unwrap()
                .0,
            HeadKind::Response
        );
        assert!(response_fields(StatusCode::NOT_FOUND, &h, true, &opts).is_err());
        let fields = vec![Field::new(":status", "200")];
        assert!(decode_response(fields, HeadKind::Informational, Version::HTTP_11, false).is_err());
        let fields = vec![Field::new(":status", "20")];
        assert!(decode_response(fields, HeadKind::Response, Version::HTTP_11, false).is_err());
    }

    #[test]
    fn w_head_09_upgrade_tunnel() {
        let parts = request(
            http::Request::get("http://e.example/chat")
                .header("upgrade", "websocket")
                .header("connection", "upgrade")
                .header("sec-websocket-key", "k"),
        );
        let fields = request_fields(&parts, true, &HeadOptions::default()).unwrap();
        assert_eq!(
            names(&fields),
            [
                ":method",
                ":scheme",
                ":path",
                ":authority",
                ":protocol",
                "sec-websocket-key"
            ]
        );
        let req = decode_request(fields, Version::HTTP_11, true).unwrap();
        assert_eq!(
            req.extensions().get::<Protocol>().unwrap().as_str(),
            "websocket"
        );
        let fields = vec![
            Field::new(":method", "GET"),
            Field::new(":scheme", "http"),
            Field::new(":path", "/"),
        ];
        assert!(
            decode_request(fields, Version::HTTP_11, true).is_err(),
            "tunnel without :protocol"
        );
    }

    #[test]
    fn w_head_10_connect() {
        let parts = request(http::Request::connect("db.internal:5432"));
        assert!(request_fields(&parts, false, &HeadOptions::default()).is_err());
        let fields = request_fields(&parts, true, &HeadOptions::default()).unwrap();
        assert_eq!(names(&fields), [":method", ":authority"]);
        let req = decode_request(fields, Version::HTTP_11, true).unwrap();
        assert_eq!(req.method(), Method::CONNECT);
        assert_eq!(req.uri().authority().unwrap(), "db.internal:5432");
        let bad = vec![
            Field::new(":method", "CONNECT"),
            Field::new(":authority", "a:1"),
            Field::new(":path", "/"),
        ];
        assert!(decode_request(bad, Version::HTTP_11, true).is_err());
    }

    #[test]
    fn w_head_11_trailers() {
        let mut h = HeaderMap::new();
        h.insert("grpc-status", HeaderValue::from_static("0"));
        h.insert("content-length", HeaderValue::from_static("1"));
        h.insert("authorization", HeaderValue::from_static("secret"));
        let fields = trailer_fields(&h, &HeadOptions::default()).unwrap();
        assert_eq!(names(&fields), ["grpc-status"]);
        assert!(decode_trailers(vec![Field::new(":status", "200")]).is_err());
        assert!(decode_trailers(vec![Field::new("content-length", "1")]).is_err());
    }

    #[test]
    fn w_hpack_04_sensitive_fields_and_cookies() {
        let parts = request(
            http::Request::get("/")
                .header("authorization", "Bearer x")
                .header("cookie", "a=1; session=0123456789abcdefghij"),
        );
        let opts = HeadOptions {
            split_cookies: true,
            ..HeadOptions::default()
        };
        let fields = request_fields(&parts, false, &opts).unwrap();
        let auth = fields
            .iter()
            .find(|f| &f.name[..] == b"authorization")
            .unwrap();
        assert!(auth.never_index);
        let crumbs: Vec<_> = fields.iter().filter(|f| &f.name[..] == b"cookie").collect();
        assert_eq!(crumbs.len(), 2);
        assert!(crumbs[0].never_index, "short crumb");
        assert!(!crumbs[1].never_index, "long crumb");
        let req = decode_request(fields, Version::HTTP_11, false).unwrap();
        assert_eq!(req.headers()["cookie"], "a=1; session=0123456789abcdefghij");
        assert!(req.headers()["authorization"].is_sensitive());
    }

    #[test]
    fn w_head_05_decode_rejects_bad_fields() {
        let base = || {
            vec![
                Field::new(":method", "GET"),
                Field::new(":scheme", "https"),
                Field::new(":path", "/"),
            ]
        };
        let cases: Vec<Vec<Field>> = vec![
            {
                let mut f = base();
                f.push(Field::new("Upper", "x"));
                f
            },
            {
                let mut f = base();
                f.push(Field::new("x", " lead"));
                f
            },
            {
                let mut f = base();
                f.push(Field::new("host", "h"));
                f
            },
            {
                let mut f = base();
                f.push(Field::new("connection", "close"));
                f
            },
            {
                let mut f = base();
                f.push(Field::new("te", "gzip"));
                f
            },
            {
                let mut f = base();
                f.push(Field::new(":unknown", "x"));
                f
            },
            {
                let mut f = base();
                f.insert(0, Field::new(":method", "GET"));
                f
            },
            {
                let mut f = vec![Field::new("x", "1")];
                f.extend(base());
                f
            },
            vec![Field::new(":method", "GET"), Field::new(":path", "/")],
            vec![
                Field::new(":method", "GET"),
                Field::new(":scheme", "ftp"),
                Field::new(":path", "/"),
            ],
            vec![
                Field::new(":method", "GET"),
                Field::new(":scheme", "http"),
                Field::new(":path", "rel"),
            ],
            vec![
                Field::new(":method", "GET"),
                Field::new(":scheme", "http"),
                Field::new(":path", "*"),
            ],
        ];
        for (i, fields) in cases.into_iter().enumerate() {
            let err = decode_request(fields, Version::HTTP_11, false).unwrap_err();
            assert_eq!(err.code, ErrorCode::PROTOCOL_ERROR, "case {i}");
            assert!(!err.is_connection_error(), "case {i}");
        }
    }

    #[test]
    fn w_head_01_prefix() {
        let p = HeadPrefix::parse(HeadersPrefix {
            kind: 2,
            http_version: 9,
            body_codec: 1,
        })
        .unwrap();
        assert_eq!(
            p,
            HeadPrefix {
                kind: HeadKind::Response,
                version: Version::HTTP_11,
                body_codec: BodyCodec::Zstd
            }
        );
        assert!(
            HeadPrefix::parse(HeadersPrefix {
                kind: 3,
                http_version: 2,
                body_codec: 0
            })
            .is_err()
        );
        assert!(
            HeadPrefix::parse(HeadersPrefix {
                kind: 0,
                http_version: 2,
                body_codec: 2
            })
            .is_err()
        );
        assert!(p.check_body_codec(true, false).is_err());
        assert!(p.check_body_codec(false, true).is_err());
        assert!(p.check_body_codec(false, false).is_ok());
    }

    #[test]
    fn w_head_13_oversize_head_is_not_encoded() {
        let mut enc = hpack::Encoder::new(4096, 4096);
        let fields = vec![Field::new("x-big", vec![b'a'; 100])];
        let mut dst = BytesMut::new();
        let err = encode_block(&mut enc, &fields, 100, &mut dst).unwrap_err();
        assert_eq!(err.code, ErrorCode::HEAD_TOO_LARGE);
        assert!(dst.is_empty());
        assert_eq!(enc.table_size(), 0);
    }

    #[test]
    fn options_asterisk() {
        let parts = request(http::Request::options("*").header("host", "h.example"));
        let fields = request_fields(&parts, false, &HeadOptions::default()).unwrap();
        let req = decode_request(fields, Version::HTTP_11, false).unwrap();
        assert_eq!(req.uri(), "*");
        assert_eq!(req.headers()["host"], "h.example");
    }
}
