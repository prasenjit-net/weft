//! Field-level validation rules shared by the head encoder and decoder
//! (DESIGN.md section 6, "Validation" and "Connection-specific headers").

/// True for an RFC 9110 `tchar`.
fn is_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

/// A regular field name: non-empty, lowercase, token characters only (W-HEAD-05).
pub(crate) fn valid_name(name: &[u8]) -> bool {
    !name.is_empty() && name.iter().all(|&b| is_tchar(b) && !b.is_ascii_uppercase())
}

/// A field value: no NUL, CR, or LF, and no leading or trailing space or tab
/// (W-HEAD-06).
pub(crate) fn valid_value(value: &[u8]) -> bool {
    let edge_ws = |b: Option<&u8>| matches!(b, Some(b' ' | b'\t'));
    !value.iter().any(|&b| b == 0 || b == b'\r' || b == b'\n')
        && !edge_ws(value.first())
        && !edge_ws(value.last())
}

/// `content-length`: one or more ASCII digits (W-HEAD-08).
pub(crate) fn valid_content_length(value: &[u8]) -> bool {
    !value.is_empty() && value.iter().all(u8::is_ascii_digit)
}

/// Connection-specific fields, never sent and rejected on receipt
/// (W-HEAD-07). `te` is allowed only with the value `trailers`.
pub(crate) fn is_connection_specific(name: &[u8]) -> bool {
    matches!(
        name,
        b"connection" | b"keep-alive" | b"proxy-connection" | b"transfer-encoding" | b"upgrade"
    )
}

/// Fields that trailers may not carry: framing, routing, authentication,
/// and content metadata (W-HEAD-11). Connection-specific fields and `host`
/// are excluded too.
pub(crate) fn forbidden_in_trailers(name: &[u8]) -> bool {
    is_connection_specific(name)
        || matches!(
            name,
            b"host"
                | b"te"
                | b"trailer"
                | b"content-length"
                | b"content-encoding"
                | b"content-range"
                | b"content-type"
                | b"authorization"
                | b"proxy-authorization"
                | b"cookie"
                | b"set-cookie"
        )
}

/// Names that are always sent as never-indexed literals (W-HPACK-04).
pub(crate) const SENSITIVE: [&str; 7] = [
    "authorization",
    "proxy-authorization",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
    "x-csrf-token",
    "x-xsrf-token",
];

/// Cookie values shorter than this are never-indexed (W-HPACK-04).
pub(crate) const SHORT_COOKIE: usize = 20;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn w_head_05_names() {
        assert!(valid_name(b"x-custom_1"));
        assert!(!valid_name(b""));
        assert!(!valid_name(b"X-Upper"));
        assert!(!valid_name(b"bad name"));
        assert!(!valid_name(b"colon:"));
    }

    #[test]
    fn w_head_06_values() {
        assert!(valid_value(b"ok value"));
        assert!(valid_value(b""));
        assert!(!valid_value(b" leading"));
        assert!(!valid_value(b"trailing\t"));
        assert!(!valid_value(b"cr\rlf"));
        assert!(!valid_value(b"nul\0"));
    }
}
