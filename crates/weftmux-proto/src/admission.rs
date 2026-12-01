//! HELLO and PLACEMENT payloads for cluster admission (DESIGN.md section 11).
//!
//! Only the wire format lives here. Fields must fill the payload exactly;
//! anything else is `FRAME_SIZE_ERROR` (W-ADM-01). Values outside their
//! documented ranges are `PROTOCOL_ERROR` (W-ADM-02). Both are connection
//! errors.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::{Error, ErrorCode, Result};

/// Largest join token, in bytes.
pub const MAX_TOKEN_LEN: usize = 512;
/// Most entries a PLACEMENT may carry.
pub const MAX_PLACEMENT_ENTRIES: usize = 32;

/// HELLO: a client's identity, sent once, right after its SETTINGS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hello {
    /// Admission protocol version. The codec accepts any value; the node
    /// refuses versions it does not know with `ADMISSION_FAILED`.
    pub version: u8,
    /// Most connections this client instance holds to the cluster. At least 1.
    pub max_connections: u16,
    /// Random, new each time the client process starts.
    pub session_id: [u8; 16],
    /// Stable instance identity, 1 to 255 bytes of UTF-8.
    pub client_id: String,
    /// Join token from an earlier PLACEMENT; empty on a first connection.
    pub join_token: Bytes,
}

impl Hello {
    /// Encoded payload length.
    pub fn encoded_len(&self) -> usize {
        1 + 2 + 16 + 1 + self.client_id.len() + 2 + self.join_token.len()
    }

    /// Checks the field ranges before sending.
    pub fn validate(&self) -> Result<()> {
        if self.max_connections == 0 {
            return Err(protocol("HELLO max_connections is 0"));
        }
        if self.client_id.is_empty() || self.client_id.len() > 255 {
            return Err(protocol("HELLO client_id must be 1 to 255 bytes"));
        }
        if self.join_token.len() > MAX_TOKEN_LEN {
            return Err(protocol("HELLO join token longer than 512 bytes"));
        }
        Ok(())
    }

    /// Writes the payload. Call [`Hello::validate`] first; oversize fields
    /// are truncated rather than written with a wrong length.
    pub fn encode(&self, dst: &mut BytesMut) {
        dst.put_u8(self.version);
        dst.put_u16(self.max_connections);
        dst.put_slice(&self.session_id);
        put_short(dst, self.client_id.as_bytes());
        let token = self
            .join_token
            .get(..self.join_token.len().min(MAX_TOKEN_LEN))
            .unwrap_or_default();
        dst.put_u16(token.len() as u16);
        dst.put_slice(token);
    }

    /// Parses a HELLO payload.
    pub fn decode(mut payload: Bytes) -> Result<Self> {
        let version = take_u8(&mut payload)?;
        let max_connections = take_u16(&mut payload)?;
        let mut session_id = [0u8; 16];
        take_bytes(&mut payload, 16)?.copy_to_slice(&mut session_id);
        let client_id = take_short_str(&mut payload)?;
        let token_len = usize::from(take_u16(&mut payload)?);
        let join_token = take_bytes(&mut payload, token_len)?;
        finish(&payload)?;
        let hello = Self {
            version,
            max_connections,
            session_id,
            client_id,
            join_token,
        };
        hello.validate()?;
        Ok(hello)
    }
}

/// One node in a PLACEMENT.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementEntry {
    /// The node's ID.
    pub node_id: String,
    /// Its zone.
    pub zone: String,
    /// Direct address, `host:port`.
    pub address: String,
    /// Name to verify in the node's TLS certificate.
    pub tls_name: String,
    /// Connections the node wants from this client, 1 to 8.
    pub connections: u8,
}

/// PLACEMENT: the nodes a client should connect to, and a fresh join token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    /// Digest of the membership view the placement was computed from.
    /// Equal views give equal IDs; the value has no order.
    pub view_id: [u8; 8],
    /// Seconds until `join_token` expires.
    pub token_ttl: u32,
    /// Fresh token for this client session, 1 to 512 bytes.
    pub join_token: Bytes,
    /// Nodes in the placement, never including the sender. At most 32.
    pub entries: Vec<PlacementEntry>,
}

impl Placement {
    /// Encoded payload length.
    pub fn encoded_len(&self) -> usize {
        let entries: usize = self
            .entries
            .iter()
            .map(|e| 4 + e.node_id.len() + e.zone.len() + e.address.len() + e.tls_name.len() + 1)
            .sum();
        8 + 4 + 2 + self.join_token.len() + 1 + entries
    }

    /// Checks the field ranges before sending.
    pub fn validate(&self) -> Result<()> {
        if self.join_token.is_empty() || self.join_token.len() > MAX_TOKEN_LEN {
            return Err(protocol("PLACEMENT join token must be 1 to 512 bytes"));
        }
        if self.entries.len() > MAX_PLACEMENT_ENTRIES {
            return Err(protocol("PLACEMENT has more than 32 entries"));
        }
        for e in &self.entries {
            if [&e.node_id, &e.zone, &e.address, &e.tls_name]
                .iter()
                .any(|s| s.len() > 255)
            {
                return Err(protocol("PLACEMENT entry field longer than 255 bytes"));
            }
            if !(1..=8).contains(&e.connections) {
                return Err(protocol("PLACEMENT connections must be 1 to 8"));
            }
        }
        Ok(())
    }

    /// Writes the payload. Call [`Placement::validate`] first.
    pub fn encode(&self, dst: &mut BytesMut) {
        dst.put_slice(&self.view_id);
        dst.put_u32(self.token_ttl);
        let token = self
            .join_token
            .get(..self.join_token.len().min(MAX_TOKEN_LEN))
            .unwrap_or_default();
        dst.put_u16(token.len() as u16);
        dst.put_slice(token);
        let entries = self
            .entries
            .get(..self.entries.len().min(MAX_PLACEMENT_ENTRIES))
            .unwrap_or_default();
        dst.put_u8(entries.len() as u8);
        for e in entries {
            put_short(dst, e.node_id.as_bytes());
            put_short(dst, e.zone.as_bytes());
            put_short(dst, e.address.as_bytes());
            put_short(dst, e.tls_name.as_bytes());
            dst.put_u8(e.connections);
        }
    }

    /// Parses a PLACEMENT payload.
    pub fn decode(mut payload: Bytes) -> Result<Self> {
        let mut view_id = [0u8; 8];
        take_bytes(&mut payload, 8)?.copy_to_slice(&mut view_id);
        let token_ttl = take_u32(&mut payload)?;
        let token_len = usize::from(take_u16(&mut payload)?);
        let join_token = take_bytes(&mut payload, token_len)?;
        let count = usize::from(take_u8(&mut payload)?);
        if count > MAX_PLACEMENT_ENTRIES {
            return Err(protocol("PLACEMENT has more than 32 entries"));
        }
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            entries.push(PlacementEntry {
                node_id: take_short_str(&mut payload)?,
                zone: take_short_str(&mut payload)?,
                address: take_short_str(&mut payload)?,
                tls_name: take_short_str(&mut payload)?,
                connections: take_u8(&mut payload)?,
            });
        }
        finish(&payload)?;
        let placement = Self {
            view_id,
            token_ttl,
            join_token,
            entries,
        };
        placement.validate()?;
        Ok(placement)
    }
}

fn protocol(reason: &'static str) -> Error {
    Error::connection(ErrorCode::PROTOCOL_ERROR, reason)
}

fn short() -> Error {
    Error::connection(
        ErrorCode::FRAME_SIZE_ERROR,
        "admission payload shorter than its fields",
    )
}

fn finish(rest: &Bytes) -> Result<()> {
    if rest.is_empty() {
        Ok(())
    } else {
        Err(Error::connection(
            ErrorCode::FRAME_SIZE_ERROR,
            "bytes after the last admission field",
        ))
    }
}

fn put_short(dst: &mut BytesMut, value: &[u8]) {
    let value = value.get(..value.len().min(255)).unwrap_or_default();
    dst.put_u8(value.len() as u8);
    dst.put_slice(value);
}

fn take_u8(src: &mut Bytes) -> Result<u8> {
    if src.remaining() < 1 {
        Err(short())
    } else {
        Ok(src.get_u8())
    }
}

fn take_u16(src: &mut Bytes) -> Result<u16> {
    if src.remaining() < 2 {
        Err(short())
    } else {
        Ok(src.get_u16())
    }
}

fn take_u32(src: &mut Bytes) -> Result<u32> {
    if src.remaining() < 4 {
        Err(short())
    } else {
        Ok(src.get_u32())
    }
}

fn take_bytes(src: &mut Bytes, n: usize) -> Result<Bytes> {
    if src.remaining() < n {
        Err(short())
    } else {
        Ok(src.split_to(n))
    }
}

fn take_short_str(src: &mut Bytes) -> Result<String> {
    let len = usize::from(take_u8(src)?);
    let bytes = take_bytes(src, len)?;
    String::from_utf8(bytes.to_vec()).map_err(|_| protocol("admission string is not UTF-8"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn placement() -> Placement {
        Placement {
            view_id: [1, 2, 3, 4, 5, 6, 7, 8],
            token_ttl: 600,
            join_token: Bytes::from_static(b"token"),
            entries: vec![PlacementEntry {
                node_id: "edge-3".into(),
                zone: "eu-west-1b".into(),
                address: "edge-3.example.net:7443".into(),
                tls_name: "edge-3.example.net".into(),
                connections: 1,
            }],
        }
    }

    #[test]
    fn placement_round_trip() {
        let p = placement();
        let mut buf = BytesMut::new();
        p.encode(&mut buf);
        assert_eq!(buf.len(), p.encoded_len());
        assert_eq!(Placement::decode(buf.freeze()).unwrap(), p);
    }

    #[test]
    fn w_adm_01_exact_fill() {
        let p = placement();
        let mut buf = BytesMut::new();
        p.encode(&mut buf);
        let mut long = buf.clone();
        long.put_u8(0);
        assert_eq!(
            Placement::decode(long.freeze()).unwrap_err().code,
            ErrorCode::FRAME_SIZE_ERROR
        );
        buf.truncate(buf.len() - 1);
        assert_eq!(
            Placement::decode(buf.freeze()).unwrap_err().code,
            ErrorCode::FRAME_SIZE_ERROR
        );
    }

    #[test]
    fn w_adm_02_value_ranges() {
        let mut p = placement();
        p.entries[0].connections = 9;
        let mut buf = BytesMut::new();
        p.encode(&mut buf);
        assert_eq!(
            Placement::decode(buf.freeze()).unwrap_err().code,
            ErrorCode::PROTOCOL_ERROR
        );

        let mut p = placement();
        p.join_token = Bytes::new();
        let mut buf = BytesMut::new();
        p.encode(&mut buf);
        assert_eq!(
            Placement::decode(buf.freeze()).unwrap_err().code,
            ErrorCode::PROTOCOL_ERROR
        );
    }
}
