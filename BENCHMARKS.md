# Benchmarks

The performance baseline for 0.1.0, recorded on 30 November 2026. Later changes are compared against it:

```sh
cargo bench -p weftmux-proto -- --baseline v0.1.0
cargo bench -p weftmux-core -- --baseline v0.1.0
```

Criterion keeps baselines under `target/criterion`, which is not committed. To recreate this one on another machine, check out the 0.1.0 commit and run the same commands with `--save-baseline v0.1.0`.

**Machine.** Apple M4 (10 cores), macOS, rustc 1.100.0, release profile. The weftmux-core benchmarks run on a two-worker tokio runtime. The machine was otherwise idle apart from background processes (load average about 4). Numbers are medians from criterion; treat differences under about 5% as noise.

**What the transport is.** The weftmux-core benchmarks run both peers in one process over a tokio `duplex` pipe. They measure the protocol stack (framing, HPACK, flow control, zstd, scheduling, and the tasks between them), not a network. On a real network, window size divided by round-trip time bounds each stream (DESIGN.md section 8).

## Codecs (`weftmux-proto`, `benches/codec.rs`)

| Benchmark | Result |
| --- | --- |
| Encode DATA, 16 KiB | 4.47 M frames/s |
| Decode DATA, 16 KiB | 52.1 M frames/s (payloads are zero-copy slices) |
| Encode DATA, 1 KiB | 39.6 M frames/s |
| Decode DATA, 1 KiB | 52.1 M frames/s |
| Encode HEADERS, 200-byte block | 102 M frames/s |
| Decode HEADERS, 200-byte block | 48.8 M frames/s |
| Encode WINDOW\_UPDATE | 232 M frames/s |
| Decode WINDOW\_UPDATE | 63.6 M frames/s |
| HPACK encode, one page load (16 blocks) | 19.7 µs (814 k blocks/s) |
| HPACK decode, one page load (16 blocks) | 30.8 µs (520 k blocks/s) |
| zstd level 3, compress 1 MiB of JSON lines | 1.52 GiB/s |
| zstd level 3, decompress | 3.14 GiB/s |
| zstd level 1, compress | 1.60 GiB/s |
| zstd level 1, decompress | 3.12 GiB/s |

**Compression ratios** (printed by the benchmark):

- **HPACK, page-load corpus (`benches/data/page-load.txt`).** 16 header blocks from one browser page load: the document, CSS, JavaScript, images, and API calls, with their responses.
  - The whole page load encodes to 31.1% of its size as HTTP/1.1 text (10,243 bytes to 3,189).
  - The first request and the first response encode to 66% and 64% of their text size: only Huffman coding helps until the tables fill.
  - From the second exchange on, blocks encode to 26–30% of their text size.
- **zstd on 1 MiB of JSON lines.** 5.8% of the original size at level 3, and 5.6% at level 1.

## Connections (`weftmux-core`, `benches/connection.rs`)

| Benchmark | Result |
| --- | --- |
| Download 8 MiB of JSON, zstd | 7.70 ms (1.01 GiB/s of decoded body) |
| Download 8 MiB of JSON, compression off | 1.07 ms (7.33 GiB/s) |
| Download 8 MiB of incompressible data | 1.07 ms (7.28 GiB/s) |
| Small request, one at a time | 21.5 µs round trip |
| 10 small requests at once | 106 µs (94 k requests/s) |
| 100 small requests at once | 436 µs (229 k requests/s) |
| 4 / 16 / 64 concurrent 1 MiB downloads, incompressible | 0.42 / 1.67 / 6.89 ms (9.3, 9.4, 9.1 GiB/s) |
| 4 / 16 / 64 concurrent 1 MiB downloads, JSON with zstd | 2.04 / 7.84 / 15.6 ms (1.9, 2.0, 4.0 GiB/s) |
| Small request beside 4 bulk downloads | 195 µs |

**Fairness** (Jain's index of per-stream rates over one round, 1.0 being perfectly fair):

| Streams | Incompressible | JSON with zstd |
| --- | --- | --- |
| 4 | 1.000 | 0.993 |
| 16 | 0.997 | 0.544 |
| 64 | 0.995 | 0.724 |

The DATA scheduler is fair: with incompressible bodies, the first and last of 64 downloads finish within 4.5 and 7.2 ms of the start. With compression, finishing times spread out. Each compressed body is produced by its own pump task, and two runtime workers run 16 zstd encoders, so streams progress at the speed the runtime schedules their pumps, not the speed the scheduler grants them. At 64 streams only 16 are compressed (`MAX_COMPRESSED_STREAMS`), and the uncompressed ones finish first. That is the intended trade-off, but it is a candidate for tuning: for example, bound pump CPU time per turn.

**Latency under load.** Small requests timed while four streams download 8 MiB bodies continuously:

| Percentile | Latency |
| --- | --- |
| p50 | 196 µs |
| p90 | 256 µs |
| p99 | 349 µs |
| max | 583 µs |

A small request waits behind at most one 16 KiB DATA frame per busy stream each scheduling round, so its latency stays bounded while bulk transfers run.
