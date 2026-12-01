# WEFT/1 normative rules

This file holds the protocol's normative rules, each with a stable ID that tests cite. The rationale, the Rust API, and the plan stay in [DESIGN.md](../DESIGN.md). Where the two disagree, this file wins, and the disagreement is a bug to fix in one of them.

MUST, MUST NOT, SHOULD, and MAY are used as in RFC 2119 and RFC 8174.

**How tests cite rules.** A test named `w_frame_03_...` checks rule `W-FRAME-03`. A rule ending in `-00` covers the shared test vectors of its area. The "Checked by" column names the test file, or the phase that will add the test. Rules are added as phases implement them; this version covers phases 1 to 5: the wire format, heads, and bodies (DESIGN.md sections 3, 4, 6, and 7); streams, flow control, shutdown, and abuse limits (sections 3, 5, 8, and 10); tunnels (section 6); and the cluster (section 11).

Vectors live in [`vectors/`](vectors/): `frames.txt` (DESIGN.md section 4), `hpack-rfc7541.txt` (RFC 7541 appendix C, extracted from the RFC text), and `placement.txt` (DESIGN.md section 11, with the algorithm written out).

## Connection setup (CONN)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-CONN-01 | Each peer MUST first write the 8 bytes `WEFT/1\r\n` (`57 45 46 54 2F 31 0D 0A`) without waiting for the other side. A peer that reads anything else MUST close the transport without sending a frame. | 3 | `frame.rs`, `tests/vectors.rs` |
| W-CONN-02 | Right after its preface, each peer MUST send exactly one SETTINGS frame. A first frame of any other type is a connection error (`PROTOCOL_ERROR`). | 3 | `weftmux-core` `tests/protocol.rs` |
| W-CONN-03 | Before the peer's SETTINGS arrive, a peer MAY send WINDOW\_UPDATE on stream 0 and PING, and MUST NOT open a stream. A peer keeps reading while it writes its preface and SETTINGS, so two peers with small transport buffers cannot block each other. | 3 | `handshake()` returns only after the peer's SETTINGS; `tests/chaos.rs` (1-byte pipes) |
| W-CONN-04 | If the peer's preface and SETTINGS have not both arrived within the handshake timeout, the connection is closed. | 3 | `handshake()` |

## Settings (SET)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-SET-01 | The SETTINGS payload is a list of 6-byte entries, `id: u16` then `value: u32`, big-endian. Unknown IDs are ignored. | 3 | `settings.rs` |
| W-SET-02 | An ID absent from the frame takes its protocol default: `MAX_FRAME_SIZE` 16,384; `INITIAL_STREAM_WINDOW` 65,535; `MAX_CONCURRENT_STREAMS` 100; `MAX_HEAD_SIZE` 16,384; `HEADER_TABLE_SIZE` 4,096; `BODY_CODECS` 0; `MAX_BODY_WINDOW_LOG` 17; `FEATURES` 0; `MAX_COMPRESSED_STREAMS` 16. | 3 | `settings.rs` |
| W-SET-03 | A length that is not a multiple of 6 is a connection error (`FRAME_SIZE_ERROR`). An ID that appears twice, or a value outside its range, is a connection error (`PROTOCOL_ERROR`). Ranges: `MAX_FRAME_SIZE` 16,384 to 16,777,215; `INITIAL_STREAM_WINDOW` 1 to 2^31−1; `MAX_CONCURRENT_STREAMS` 0 to 2^31−1; `MAX_HEAD_SIZE` 1,024 to 16,777,215; `HEADER_TABLE_SIZE` 0 to 1,048,576; `MAX_BODY_WINDOW_LOG` 10 to 27; `MAX_COMPRESSED_STREAMS` 0 to 65,535; `BODY_CODECS` and `FEATURES` are bitmasks. | 3 | `settings.rs`, `tests/properties.rs` |
| W-SET-04 | Settings are fixed for the life of the connection. A second SETTINGS frame is a connection error (`PROTOCOL_ERROR`). Each peer applies the other's settings to what it sends. | 3 | `weftmux-core` `tests/protocol.rs` |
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

## Streams (STREAM)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-STREAM-01 | Server-initiated streams use odd IDs and client-initiated streams use even IDs. ID 0 is the connection. Each side's IDs strictly increase in wire order; an ID is assigned when its first HEADERS frame is written. | 5 | `stream.rs` |
| W-STREAM-02 | A side retires its connection (graceful shutdown) once its next ID passes 2^31 − 1 − 2^24, well before IDs run out. | 3, 5 | `stream.rs`, `weftmux-core` `tests/lifecycle.rs` |
| W-STREAM-03 | Request HEADERS with a reused or lower ID, or with the receiver's own parity, is a connection error (`PROTOCOL_ERROR`). Any frame other than request HEADERS on a never-used ID is a connection error (`PROTOCOL_ERROR`). | 5 | `stream.rs`, `weftmux-core` `tests/protocol.rs` |
| W-STREAM-04 | Each half follows its grammar: initiator `HEADERS(request) DATA* TRAILERS?`; responder `HEADERS(informational)* HEADERS(response) DATA* TRAILERS?`, with at most 16 informational heads (more is `ENHANCE_YOUR_CALM`); after a tunnel is accepted, `DATA*` only. Informational heads never carry `END_STREAM`; TRAILERS always does. A frame out of sequence is a stream error (`PROTOCOL_ERROR`). | 5 | `stream.rs`, `tests/state.rs` |
| W-STREAM-05 | Frames on a closed or skipped stream are absorbed: WINDOW\_UPDATE and RST\_STREAM ignored, HEADERS and TRAILERS HPACK-decoded then discarded, DATA charged to the connection window and refunded at once. No RST\_STREAM is sent in reply to RST\_STREAM. | 5 | `weftmux-core` `tests/protocol.rs` |
| W-STREAM-06 | Opening a stream beyond `MAX_CONCURRENT_STREAMS`, or when the accept queue is full, is refused with `REFUSED_STREAM`; the refused request was not processed. A sender queues local requests until a slot is free, within `max_pending_opens` and `open_timeout`. | 5 | `weftmux-core` `tests/streams.rs` |
| W-STREAM-07 | Early responses: a responder that drops an unread request body stops returning stream credit for it, keeps refunding connection credit, and sends RST\_STREAM (`NO_ERROR`) once its response has ended. An initiator receiving RST\_STREAM (`NO_ERROR`) after the complete response stops sending and treats the exchange as successful. | 5 | `weftmux-core` `tests/streams.rs` |

## Flow control (FLOW)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-FLOW-01 | Only DATA is flow-controlled, counted by payload length on the wire, compressed or not. There is one window per stream and one for the connection. | 8 | `tests/state.rs` |
| W-FLOW-02 | A WINDOW\_UPDATE increment of 0, or one that pushes a window above 2^31 − 1, is a `FLOW_CONTROL_ERROR`: a stream error for a stream window, a connection error for stream 0. | 8 | `flow.rs` |
| W-FLOW-03 | DATA beyond a window is a `FLOW_CONTROL_ERROR`, scoped the same way. | 8 | `flow.rs`, `weftmux-core` `tests/protocol.rs` |
| W-FLOW-04 | Credit is returned when the application consumes bytes (for compressed bodies, when the decoder takes them in). Discarded DATA is refunded at once. | 8 | `tests/state.rs`, `weftmux-core` `tests/streams.rs` |
| W-FLOW-05 | A WINDOW\_UPDATE goes out once half a window is pending, or sooner when the peer holds less than a quarter of the window, so a sender never waits on credit the receiver already has. | 8 | `flow.rs`, `weftmux-core` `tests/lifecycle.rs` |
| W-FLOW-06 | Credit reclaim: when the peer's connection credit falls below a quarter of the window, the stream holding the most bytes unread for `reclaim_after` is reset with `CANCEL` and its credit refunded, until credit is above a quarter again. | 8 | `flow.rs`, `weftmux-core` `tests/lifecycle.rs` |
| W-FLOW-07 | Credit stall: a stream that has buffered data but no credit to send it, at the stream or the connection level, for `credit_stall_timeout` is reset with `CANCEL`. | 8 | `weftmux-core` `tests/lifecycle.rs`, `tests/security.rs` |

## Shutdown and liveness (LIVE)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-LIVE-01 | Graceful shutdown is two-phase: GOAWAY with `last_stream_id` 2^31 − 1 and `NO_ERROR`, then a PING; on its ACK or after the notice timeout, a second GOAWAY with the highest peer-initiated stream received. Streams at or below it complete; streams above it were not processed. Neither side opens streams after the notice. | 3 | `weftmux-core` `tests/protocol.rs`, `tests/lifecycle.rs` |
| W-LIVE-02 | `last_stream_id` is 0, 2^31 − 1, or an ID of the receiver's parity, and MUST NOT increase between GOAWAY frames (`PROTOCOL_ERROR`). | 3 | `weftmux-core` driver |
| W-LIVE-03 | A PING MUST be echoed with `ACK`. After `ping_interval` without receiving anything, a side sends a PING and closes if nothing arrives within `ping_timeout`. It also closes when the transport accepts no bytes for `write_timeout` while data waits. | 3 | `weftmux-core` `tests/lifecycle.rs` |
| W-LIVE-04 | A connection error sends one GOAWAY with the code and the real `last_stream_id`, flushes for at most 1 s, then closes. | 3 | `weftmux-core` `tests/protocol.rs` |

## Abuse limits (ABUSE)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-ABUSE-01 | More than 200 peer resets of streams the application has not accepted, within 10 s, is a connection error (`ENHANCE_YOUR_CALM`). | 10 | `weftmux-core` `tests/protocol.rs`, `tests/security.rs` |
| W-ABUSE-02 | Of the last 1,000 peer-opened streams, counted when they open, more than 50% reset by the peer after the application accepted them (judged from 100 streams on) is a connection error (`ENHANCE_YOUR_CALM`). Streams still running count as not reset. | 10 | `abuse.rs`, `weftmux-core` `tests/protocol.rs`, `tests/security.rs` |
| W-ABUSE-03 | More than 10,000 junk frames (unknown types, empty DATA without `END_STREAM`, any frame absorbed on a closed stream including RST\_STREAM and WINDOW\_UPDATE, and PING acknowledgements of nothing this side sent) within 10 s, when they also outnumber useful frames, is a connection error (`ENHANCE_YOUR_CALM`). | 10 | `abuse.rs`, `weftmux-core` `tests/protocol.rs`, `tests/security.rs` |
| W-ABUSE-04 | More than 1,000 queued control replies (PING acknowledgements, and RST\_STREAM provoked by the peer's frames, such as refusals) is a connection error (`ENHANCE_YOUR_CALM`). | 10 | `weftmux-core` `tests/protocol.rs`, `tests/security.rs` |

## Tunnels (TUN)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-TUN-01 | A tunnel request (Upgrade or CONNECT) carries the `TUNNEL` flag. A receiver that did not advertise `FEATURES.TUNNEL` resets it with `UNSUPPORTED`; a sender never opens one toward such a peer. | 6 | `weftmux-core` `tests/tunnels.rs` |
| W-TUN-02 | A tunnel request never carries `END_STREAM` and has no body. The initiator MUST NOT send DATA before it sees the accepting response; DATA before acceptance is a stream error (`PROTOCOL_ERROR`). | 6 | `weftmux-core` `tests/tunnels.rs` |
| W-TUN-03 | Accepting: HEADERS `kind` 2 with the `TUNNEL` flag and status 101 (Upgrade) or 2xx (CONNECT). The head carries no `upgrade` or `connection` field; the edge rebuilds them from the request's `:protocol`. | 6 | `weftmux-core` `tests/tunnels.rs`, `weftmux-hyper` `tests/interop.rs` |
| W-TUN-04 | Rejecting: any other final response, without the `TUNNEL` flag, with an ordinary body. The initiator then ends its half with an empty DATA with `END_STREAM`, and the responder discards that half. | 6 | `weftmux-core` `tests/tunnels.rs` |
| W-TUN-05 | After acceptance, DATA in both directions carries raw bytes: no body codec, no `Content-Length`, no trailers. `END_STREAM` is a half-close; RST\_STREAM aborts both directions; DATA stays under flow control. | 6 | `weftmux-core` `tests/tunnels.rs`, `weftmux-hyper` `tests/interop.rs` |

## Error codes (ERR)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-ERR-01 | Error codes are 0 `NO_ERROR`, 1 `PROTOCOL_ERROR`, 2 `INTERNAL_ERROR`, 3 `FLOW_CONTROL_ERROR`, 4 `STREAM_CLOSED`, 5 `FRAME_SIZE_ERROR`, 6 `REFUSED_STREAM`, 7 `CANCEL`, 8 `COMPRESSION_ERROR`, 9 `HEAD_TOO_LARGE`, 10 `ENHANCE_YOUR_CALM`, 11 `TUNNEL_ERROR`, 12 `UNSUPPORTED`, 13 `ADMISSION_FAILED`, 14 `SESSION_DISPLACED`. | 5 | `error.rs` |
| W-ERR-02 | An unknown error code is not a protocol violation; the receiver treats it like `INTERNAL_ERROR`. | 5 | `error.rs` |

## Cluster admission (ADM)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-ADM-01 | HELLO and PLACEMENT fields MUST fill the payload exactly; a short or long payload is a connection error (`FRAME_SIZE_ERROR`). | 11 | `admission.rs`, `tests/properties.rs` |
| W-ADM-02 | Field ranges: HELLO `max_connections` at least 1, `client_id` 1 to 255 bytes of UTF-8, join token at most 512 bytes. PLACEMENT join token 1 to 512 bytes, at most 32 entries, entry strings UTF-8, `connections` 1 to 8. A violation is a connection error (`PROTOCOL_ERROR`). | 11 | `admission.rs` |
| W-ADM-03 | Admission runs only when both peers set `FEATURES.ADMISSION`. The client's first frame after its SETTINGS MUST be HELLO, sent without waiting for the node's SETTINGS; a node that negotiated admission and reads any other frame first closes the connection (`PROTOCOL_ERROR`). A node that did not set `ADMISSION` ignores HELLO, and the connection runs without placement. | 11 | `weftmux-core` `tests/admission.rs` |
| W-ADM-04 | Neither side opens a stream before admission completes: the node until it has sent PLACEMENT, the client until it has received it. Before PLACEMENT the node MAY send WINDOW\_UPDATE on stream 0, PING, and GOAWAY; any other frame is a connection error (`PROTOCOL_ERROR`). Admission MUST complete within the handshake timeout. | 11 | `weftmux-core` `tests/admission.rs` |
| W-ADM-05 | After admission, a second HELLO, a HELLO sent by the node, or a PLACEMENT sent by the client is a connection error (`PROTOCOL_ERROR`). A side that did not negotiate admission ignores both frame types. | 11 | `weftmux-core` `tests/admission.rs` |
| W-ADM-06 | A node refuses admission with GOAWAY: `ADMISSION_FAILED` when the client must authenticate again (refused by the `Admit` hook, revoked, an unknown HELLO version, or over its connection caps), `ENHANCE_YOUR_CALM` when the client should back off (admission rate or memory). | 11 | `weftmux-core` `tests/admission.rs`, `weftmux-cluster` `tests/admission.rs` |

## Cluster (CLU)

These rules bind every node of one cluster and every client pool, so that nodes from different releases, or another implementation, agree. Rules about one node's local policy (timers, limits) say SHOULD.

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-CLU-00 | The vectors in `vectors/placement.txt` give the placement and view digest for their candidates exactly. | 11 | `weftmux-cluster` `tests/placement.rs` |
| W-CLU-01 | A client's placement is computed from the candidates (live nodes that are not draining, accept clients, and have capacity above 0) by weighted rendezvous hashing over the client ID, as `vectors/placement.txt` defines for version 1. Every node computes it the same way. | 11 | `placement.rs`, `tests/placement.rs` |
| W-CLU-02 | The placement takes the best-ranked node of each zone in rank order until every zone is used, then continues in rank order, up to `min(pool_size, max_connections)` nodes. | 11 | `placement.rs` |
| W-CLU-03 | The view digest is the first 8 bytes of SHA-256 over the algorithm version and the candidates sorted by node ID (ID, zone, capacity), as `vectors/placement.txt` defines. It carries no time and no order. | 11 | `placement.rs`, `tests/placement.rs` |
| W-CLU-04 | Each node advertises the placement versions it supports, and every node computes with the lowest of the newest versions the live nodes advertise. A release that adds a version MUST still support the previous one. | 11 | `placement.rs`, `tests/placement.rs` |
| W-CLU-05 | A join token is an expiry and the session's first-admission time plus an HMAC-SHA256 under the cluster key over the client ID, session ID, expiry, and first-admission time, and over the SHA-256 of the client's certificate when it presented one. A node accepts it under the current or previous key, until `token_skew` past its expiry, and a certificate-bound token only with the same certificate. A valid token never overrides the revocation list. | 11 | `token.rs`, `tests/admission.rs`, `tests/failures.rs` |
| W-CLU-06 | A PLACEMENT never lists the node that sends it, and carries `RELEASE` when that node is not in the placement by its own view. Such a node closes the connection gracefully only once the directory shows the client admitted on `min(2, |P|)` nodes of the placement, never on a timer alone. A node sends a fresh PLACEMENT whenever the placement or its view changes, and before the join token expires. | 11 | `tests/admission.rs` |
| W-CLU-07 | A revocation names a client ID or one session. Every node checks it at admission and on every join token, closes matching connections with GOAWAY `ADMISSION_FAILED`, and publishes known entries again under its own name, so an entry outlives the node that issued it. Session entries expire after `join_token_ttl + token_skew`. | 11 | `revoke.rs`, `tests/failures.rs` |
| W-CLU-08 | Of two live sessions with one client ID, the one first admitted most recently wins, ties broken by the larger session ID. A session's first-admission time is set by the first node to admit it and carried in its join tokens, so every node publishes the same value; nodes close the other's connections with two-phase GOAWAY `SESSION_DISPLACED` and revoke that session. A displaced client pool does not reconnect. Unless `duplicate_client_ids` is `Allow`. | 11 | `directory.rs`, `tests/failures.rs` |
| W-CLU-09 | The edge removes `weft-hop`, `weft-deadline`, and `weft-route` from every request it receives, and nodes accept them only on peer links. A request with `weft-hop` is never forwarded again: a node that does not hold its route refuses it with `REFUSED_STREAM`, and a holder removes the three headers before sending it to the client. Tunnels are relayed hop by hop. | 11 | `tests/forwarding.rs` |
| W-CLU-10 | `weft-deadline` is the time left until the response head, in milliseconds. No hop queues, forwards, or retries a request whose deadline has passed; the first node answers 504, and a holder resets the stream toward its client with `CANCEL`. After the head, the body is not bound by the deadline. | 11 | `tests/forwarding.rs` |
| W-CLU-11 | A refused attempt is retried at another holder only if its body can be replayed, up to `forward_attempts`; then the first node answers 502, or 503 if every attempt was `Overloaded`. A node SHOULD choose holders by power of two choices on streams in flight, preferring a local holder within `local_slack`. | 11 | `tests/forwarding.rs` |
| W-CLU-12 | A client pool applies its first PLACEMENT at once. Later it adopts a new view when two connections report it, when one has reported it unchanged for `placement_dwell`, or when no connection reports the adopted view any more; it changes its set of nodes at most once per `placement_dwell` otherwise. It closes a connection only to stay within `max_connections`, and never its last one. | 11 | `tests/placement.rs`, `tests/exit_criteria.rs` |

## HPACK (HPACK)

| ID | Rule | DESIGN.md | Checked by |
| --- | --- | --- | --- |
| W-HPACK-00 | The RFC 7541 appendix C examples decode exactly. They also encode byte for byte, except where Weft's policy differs from the RFC's choices: C.2 (single representations), C.6.2 (Huffman that is not shorter), and C.5.3 and C.6.3 (`set-cookie` indexed). | 7 | `tests/vectors.rs` |
| W-HPACK-01 | One encoder and one decoder exist per direction, shared by all streams. A block is encoded only when its frame is written, and blocks are decoded in arrival order. | 7 | `tests/properties.rs`; phase 2 for write-time encoding |
| W-HPACK-02 | A string is Huffman-coded only when that is strictly shorter. An encoded block is never larger than its counted size plus 5 bytes for a table size update. | 7 | `tests/properties.rs` |
| W-HPACK-03 | A Huffman string containing EOS, or with padding longer than 7 bits or not made of ones, is a decoding error. | 7 | `hpack/huffman.rs` |
| W-HPACK-04 | `authorization`, `proxy-authorization`, `set-cookie`, `x-api-key`, `x-auth-token`, `x-csrf-token`, `x-xsrf-token`, and any configured name are sent as never-indexed literals; so is a `cookie` value (or crumb) shorter than 20 bytes. A received never-indexed field stays never-indexed. | 7 | `head.rs` |
| W-HPACK-05 | The decoder counts `name + value + 32` per field while decoding. Past the limit it stops keeping fields but finishes the block, so the table stays in sync, and the stream is reset with `HEAD_TOO_LARGE`. | 7 | `hpack/decoder.rs`, `weftmux-core` `tests/security.rs` |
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
| W-BODY-04 | The frame MUST NOT need a window larger than `2^MAX_BODY_WINDOW_LOG` of the receiver. Decoded bytes may not exceed `max_decompression_ratio` times the compressed bytes consumed, plus a grace allowance. Each is a stream error (`COMPRESSION_ERROR`). | 7 | `body.rs`, `weftmux-core` `tests/security.rs` |
| W-BODY-05 | A sender uses zstd for a half only if the peer accepts it, compression is enabled, the half may have a body and is not a tunnel, the message has no `Content-Encoding`, its type is compressible, its length is unknown or at least `min_compress_size`, fewer than `min(local, peer MAX_COMPRESSED_STREAMS)` halves are already compressed, and the `should_compress` hook agrees. | 7 | `body.rs` |
