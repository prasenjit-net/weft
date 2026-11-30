# WEFT/1 normative rules

This file holds the protocol's normative rules, each with a stable ID that tests cite. The rationale, the Rust API, and the plan stay in [DESIGN.md](../DESIGN.md). Where the two disagree, this file wins, and the disagreement is a bug to fix in one of them.

MUST, MUST NOT, SHOULD, and MAY are used as in RFC 2119 and RFC 8174.

**How tests cite rules.** A test named `w_frame_03_...` checks rule `W-FRAME-03`. A rule ending in `-00` covers the shared test vectors of its area. The "Checked by" column names the test file, or the phase that will add the test. Rules are added as phases implement them; this version covers what phase 1 implements (DESIGN.md sections 3, 4, 6, and 7) plus the frame-level parts of later sections.

Vectors live in [`vectors/`](vectors/): `frames.txt` (DESIGN.md section 4) and `hpack-rfc7541.txt` (RFC 7541 appendix C, extracted from the RFC text).

## Connection setup (CONN)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-CONN-01 | Each peer MUST first write the 8 bytes `WEFT/1\r\n` (`57 45 46 54 2F 31 0D 0A`) without waiting for the other side. A peer that reads anything else MUST close the transport without sending a frame. | 3 | `frame.rs`, `tests/vectors.rs` |
| W-CONN-02 | Right after its preface, each peer MUST send exactly one SETTINGS frame. A first frame of any other type is a connection error (`PROTOCOL_ERROR`). | 3 | Phase 2 |
| W-CONN-03 | Before the peer's SETTINGS arrive, a peer MAY send WINDOW\_UPDATE on stream 0 and PING, and MUST NOT open a stream. | 3 | Phase 2 |
| W-CONN-04 | If the peer's preface and SETTINGS have not both arrived within the handshake timeout, the connection is closed. | 3 | Phase 2 |

## Settings (SET)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-SET-01 | The SETTINGS payload is a list of 6-byte entries, `id: u16` then `value: u32`, big-endian. Unknown IDs are ignored. | 3 | `settings.rs` |
| W-SET-02 | An ID absent from the frame takes its protocol default: `MAX_FRAME_SIZE` 16,384; `INITIAL_STREAM_WINDOW` 65,535; `MAX_CONCURRENT_STREAMS` 100; `MAX_HEAD_SIZE` 16,384; `HEADER_TABLE_SIZE` 4,096; `BODY_CODECS` 0; `MAX_BODY_WINDOW_LOG` 17; `FEATURES` 0; `MAX_COMPRESSED_STREAMS` 16. | 3 | `settings.rs` |
| W-SET-03 | A length that is not a multiple of 6 is a connection error (`FRAME_SIZE_ERROR`). An ID that appears twice, or a value outside its range, is a connection error (`PROTOCOL_ERROR`). Ranges: `MAX_FRAME_SIZE` 16,384 to 16,777,215; `INITIAL_STREAM_WINDOW` 1 to 2^31−1; `MAX_CONCURRENT_STREAMS` 0 to 2^31−1; `MAX_HEAD_SIZE` 1,024 to 16,777,215; `HEADER_TABLE_SIZE` 0 to 1,048,576; `MAX_BODY_WINDOW_LOG` 10 to 27; `MAX_COMPRESSED_STREAMS` 0 to 65,535; `BODY_CODECS` and `FEATURES` are bitmasks. | 3 | `settings.rs`, `tests/properties.rs` |
| W-SET-04 | Settings are fixed for the life of the connection. A second SETTINGS frame is a connection error (`PROTOCOL_ERROR`). Each peer applies the other's settings to what it sends. | 3 | Phase 2 |
| W-SET-05 | `BODY_CODECS` bit n accepts body codec n; codec 1 is zstd. `FEATURES` bit 0 is `TUNNEL`, bit 1 is `ADMISSION`. | 3 | `settings.rs` |

## Frames (FRAME)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-FRAME-00 | The frame vectors in `vectors/frames.txt` decode to the frames they describe, and those frames encode to the same bytes. | 4 | `tests/vectors.rs` |
| W-FRAME-01 | Every frame starts with a 9-byte header: 24-bit length, 8-bit type, 8-bit flags, 1 reserved bit, 31-bit stream ID, all big-endian. A frame longer than the receiver's `MAX_FRAME_SIZE` is a connection error (`FRAME_SIZE_ERROR`). | 4 | `frame.rs` |
| W-FRAME-02 | Unknown flags are ignored. DATA flag 0x2 is reserved: senders MUST NOT set it. | 4 | `frame.rs` |
| W-FRAME-03 | PING MUST be 8 bytes; RST\_STREAM and WINDOW\_UPDATE 4 bytes; GOAWAY at least 8 bytes; HEADERS at least 4 bytes; SETTINGS a multiple of 6. Anything else is a connection error (`FRAME_SIZE_ERROR`). | 4 | `frame.rs` |
| W-FRAME-04 | A frame of an unknown type is read and discarded without being buffered. | 4 | `frame.rs` |
| W-FRAME-05 | SETTINGS, PING, GOAWAY, HELLO, and PLACEMENT use stream 0 only. DATA, HEADERS, TRAILERS, and RST\_STREAM use a stream ID above 0 only. WINDOW\_UPDATE may use either. A violation is a connection error (`PROTOCOL_ERROR`). | 4 | `frame.rs` |
| W-FRAME-06 | The reserved bit of the stream ID, and of GOAWAY's `last_stream_id` and WINDOW\_UPDATE's increment, is sent as 0 and ignored on receipt. | 4 | `frame.rs` |
| W-FRAME-07 | Frame types: 0x0 DATA (`END_STREAM` 0x1), 0x1 HEADERS (`END_STREAM` 0x1, `TUNNEL` 0x2), 0x2 TRAILERS (`END_STREAM` 0x1, required), 0x3 RST\_STREAM, 0x4 SETTINGS, 0x5 PING (`ACK` 0x1), 0x6 GOAWAY, 0x7 WINDOW\_UPDATE, 0x8 HELLO, 0x9 PLACEMENT (`RELEASE` 0x1). | 4 | `tests/properties.rs` |
| W-STREAM-01 | Server-initiated streams use odd IDs and client-initiated streams use even IDs. ID 0 is the connection. | 5 | Phase 2 |

## Error codes (ERR)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-ERR-01 | Error codes are 0 `NO_ERROR`, 1 `PROTOCOL_ERROR`, 2 `INTERNAL_ERROR`, 3 `FLOW_CONTROL_ERROR`, 4 `STREAM_CLOSED`, 5 `FRAME_SIZE_ERROR`, 6 `REFUSED_STREAM`, 7 `CANCEL`, 8 `COMPRESSION_ERROR`, 9 `HEAD_TOO_LARGE`, 10 `ENHANCE_YOUR_CALM`, 11 `TUNNEL_ERROR`, 12 `UNSUPPORTED`, 13 `ADMISSION_FAILED`, 14 `SESSION_DISPLACED`. | 5 | `error.rs` |
| W-ERR-02 | An unknown error code is not a protocol violation; the receiver treats it like `INTERNAL_ERROR`. | 5 | `error.rs` |

## Cluster admission payloads (ADM)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-ADM-01 | HELLO and PLACEMENT fields MUST fill the payload exactly; a short or long payload is a connection error (`FRAME_SIZE_ERROR`). | 11 | `admission.rs`, `tests/properties.rs` |
| W-ADM-02 | Field ranges: HELLO `max_connections` at least 1, `client_id` 1 to 255 bytes of UTF-8, join token at most 512 bytes. PLACEMENT join token 1 to 512 bytes, at most 32 entries, entry strings UTF-8, `connections` 1 to 8. A violation is a connection error (`PROTOCOL_ERROR`). | 11 | `admission.rs` |

## HPACK (HPACK)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-HPACK-00 | The RFC 7541 appendix C examples decode exactly. They also encode byte for byte, except where Weft's policy differs from the RFC's choices: C.2 (single representations), C.6.2 (Huffman that is not shorter), and C.5.3 and C.6.3 (`set-cookie` indexed). | 7 | `tests/vectors.rs` |
| W-HPACK-01 | One encoder and one decoder exist per direction, shared by all streams. A block is encoded only when its frame is written, and blocks are decoded in arrival order. | 7 | `tests/properties.rs`; phase 2 for write-time encoding |
| W-HPACK-02 | A string is Huffman-coded only when that is strictly shorter. An encoded block is never larger than its counted size plus 5 bytes for a table size update. | 7 | `tests/properties.rs` |
| W-HPACK-03 | A Huffman string containing EOS, or with padding longer than 7 bits or not made of ones, is a decoding error. | 7 | `hpack/huffman.rs` |
| W-HPACK-04 | `authorization`, `proxy-authorization`, `set-cookie`, `x-api-key`, `x-auth-token`, `x-csrf-token`, `x-xsrf-token`, and any configured name are sent as never-indexed literals; so is a `cookie` value (or crumb) shorter than 20 bytes. A received never-indexed field stays never-indexed. | 7 | `head.rs` |
| W-HPACK-05 | The decoder counts `name + value + 32` per field while decoding. Past the limit it stops keeping fields but finishes the block, so the table stays in sync, and the stream is reset with `HEAD_TOO_LARGE`. | 7 | `hpack/decoder.rs` |
| W-HPACK-06 | A malformed block, an index out of range, or a table size update above the advertised size or after the first field is a connection error (`COMPRESSION_ERROR`). | 7 | `hpack/decoder.rs` |

## Heads and HTTP mapping (HEAD)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-HEAD-00 | A request that passes validation survives encoding and decoding as the fidelity policy promises: method, target, and header values, with repeated fields in order. | 6 | `tests/properties.rs`, `tests/vectors.rs` |
| W-HEAD-01 | The HEADERS payload starts with `kind` (0 request, 1 informational, 2 response), `http_version` (0 unknown, 1 HTTP/1.0, 2 HTTP/1.1, 3 HTTP/2, 4 HTTP/3; unknown maps to HTTP/1.1), `body_codec` (0 none, 1 zstd), and a reserved byte. An unknown `kind` or `body_codec` is a stream error (`PROTOCOL_ERROR`). | 4 | `head.rs` |
| W-HEAD-02 | `body_codec` MUST be 0 for `kind` 1, on a head with `END_STREAM`, on a head with `TUNNEL`, and on a response that cannot have a body (to HEAD, or 204 or 304). A violation is a stream error (`PROTOCOL_ERROR`). | 4 | `head.rs`; phase 2 for HEAD, 204, 304 |
| W-HEAD-03 | A request head carries `:method`; `:scheme` (`http` or `https`) and `:path` (starting with `/`, or `*` for OPTIONS) except on CONNECT; and `:authority` when known. The `Host` header is folded into `:authority` and never sent. | 6 | `head.rs` |
| W-HEAD-04 | A response head carries exactly `:status`, three digits from 100 to 599. `kind` 1 carries a 1xx other than 101; `kind` 2 carries 200 to 599, or 101 only with `TUNNEL`. A head with `TUNNEL` accepts a tunnel only with 101 or 2xx. | 6 | `head.rs` |
| W-HEAD-05 | Pseudo-headers appear once each, are known, are allowed for the message type, and come before all regular fields. Regular names are non-empty, lowercase tokens. | 6 | `head.rs`, `validate.rs` |
| W-HEAD-06 | Field values contain no NUL, CR, or LF and have no leading or trailing space or tab. | 6 | `validate.rs` |
| W-HEAD-07 | The encoder removes `connection`, `keep-alive`, `proxy-connection`, `transfer-encoding`, `upgrade`, `te` unless it is exactly `trailers`, `host`, and any header named in `connection`. The decoder rejects them. | 6 | `head.rs` |
| W-HEAD-08 | `content-length` appears at most once and is only digits. The encoder collapses repeated equal values and refuses different ones. | 6 | `head.rs` |
| W-HEAD-09 | An Upgrade tunnel request has the `TUNNEL` flag, a method other than CONNECT, and `:protocol` (the Upgrade token). `:protocol` is not allowed on any other request. | 6 | `head.rs` |
| W-HEAD-10 | A CONNECT request has the `TUNNEL` flag and `:authority`, and no `:scheme`, `:path`, or `:protocol`. | 6 | `head.rs` |
| W-HEAD-11 | Trailers carry no pseudo-headers. The encoder drops fields that govern framing, routing, authentication, or content metadata (`content-length`, `content-encoding`, `content-range`, `content-type`, `host`, `transfer-encoding`, `te`, `trailer`, `authorization`, `proxy-authorization`, `cookie`, `set-cookie`, and connection-specific fields); the decoder rejects them. | 6 | `head.rs` |
| W-HEAD-12 | A head's counted size is the sum of `name + value + 32` over its fields, pseudo-headers included. The sender's limit is `min(peer MAX_HEAD_SIZE, peer MAX_FRAME_SIZE − 16)`. | 7 | `head.rs` |
| W-HEAD-13 | A head over the limit is not encoded at all, leaving the HPACK state untouched; the error is `HEAD_TOO_LARGE`. | 7 | `head.rs` |

## Bodies (BODY)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-BODY-01 | When `body_codec` is 1, the half's DATA payloads, concatenated, MUST form exactly one complete zstd frame (RFC 8878), or zero bytes for an empty body. | 7 | `body.rs`, `tests/properties.rs` |
| W-BODY-02 | DATA boundaries carry no meaning; any slicing of the compressed stream is valid. | 7 | `body.rs`, `tests/properties.rs` |
| W-BODY-03 | The frame MUST NOT reference a dictionary, MUST NOT be skippable or legacy, and MUST NOT be followed by any bytes. A frame still incomplete at the end of the half is an error. Each is a stream error (`COMPRESSION_ERROR`). | 7 | `body.rs` |
| W-BODY-04 | The frame MUST NOT need a window larger than `2^MAX_BODY_WINDOW_LOG` of the receiver. Decoded bytes may not exceed `max_decompression_ratio` times the compressed bytes consumed, plus a grace allowance. Each is a stream error (`COMPRESSION_ERROR`). | 7 | `body.rs` |
| W-BODY-05 | A sender uses zstd for a half only if the peer accepts it, compression is enabled, the half may have a body and is not a tunnel, the message has no `Content-Encoding`, its type is compressible, its length is unknown or at least `min_compress_size`, fewer than `min(local, peer MAX_COMPRESSED_STREAMS)` halves are already compressed, and the `should_compress` hook agrees. | 7 | `body.rs` |
