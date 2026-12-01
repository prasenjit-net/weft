//! Connection configuration (DESIGN.md sections 3, 7, 8, and 10).

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use http::HeaderMap;
use http::header::HeaderName;
use http::uri::Scheme;
use weftmux_proto::body::DEFAULT_COMPRESSIBLE_TYPES;
use weftmux_proto::settings::{BodyCodecs, Features, MAX_WINDOW, Settings};

use crate::budget::MemoryBudget;
use crate::metrics::{NoopObserver, Observer};

/// The application's say on compressing one message, given its head.
pub type ShouldCompress = Arc<dyn Fn(&HeaderMap) -> bool + Send + Sync>;

/// Every tunable of a connection. Build one with [`Config::builder`].
#[derive(Clone)]
#[non_exhaustive]
pub struct Config {
    // ---- timers (section 3)
    /// Preface and SETTINGS must both arrive within this. Default 10 s.
    pub handshake_timeout: Duration,
    /// Send a PING after this long without receiving anything. Default 30 s.
    pub ping_interval: Duration,
    /// Close if nothing arrives this long after a keepalive PING. Default 10 s.
    pub ping_timeout: Duration,
    /// Close if the transport accepts no bytes for this long while there is
    /// data to write. Default 30 s.
    pub write_timeout: Duration,
    /// Longest wait for the PING that ends a GOAWAY notice. Default 5 s.
    pub goaway_notice_timeout: Duration,
    /// Streams still open this long after the final GOAWAY are cut. Default 30 s.
    pub drain_timeout: Duration,
    /// Reset a stream with buffered data but no stream credit after this. Default 5 minutes.
    pub credit_stall_timeout: Duration,
    /// An unread body becomes a credit-reclaim candidate after this. Default 30 s.
    pub reclaim_after: Duration,
    /// Reset a stream with no frames either way for this long. Default off.
    pub stream_idle_timeout: Option<Duration>,
    /// Longest wait for a stream slot before `Error::Overloaded`. Default 10 s.
    pub open_timeout: Duration,

    // ---- settings advertised to the peer (sections 3 and 8)
    /// Largest frame payload accepted. Default 16,384.
    pub max_frame_size: u32,
    /// Initial receive window per stream. Default 512 KiB.
    pub initial_stream_window: u32,
    /// Connection receive window. Default 16 MiB.
    pub initial_connection_window: u32,
    /// Peer-initiated streams kept open at once. Default 1,000.
    pub max_concurrent_streams: u32,
    /// Largest decoded head or trailers accepted. Default 16,384.
    pub max_head_size: u32,
    /// HPACK table size used when decoding. Default 4,096.
    pub header_table_size: u32,
    /// Largest HPACK table this side encodes with. Default 4,096.
    pub max_encoder_table_size: u32,

    // ---- compression (section 7)
    /// Compress bodies with zstd when the policy allows. Default on.
    pub compression: bool,
    /// zstd level. Default 3.
    pub body_level: i32,
    /// Bodies of known length below this are not compressed. Default 256.
    pub min_compress_size: u64,
    /// Encoder window log, capped by the peer. Default 17.
    pub body_window_log: u32,
    /// Largest window log decoded (advertised). Default 17.
    pub max_body_window_log: u32,
    /// Halves compressed at once toward the peer. Default 16.
    pub max_compressed_streams: u32,
    /// Halves decoded at once (advertised). Default 16.
    pub max_decoding_streams: u32,
    /// Decoded bytes per body read. Default 64 KiB.
    pub decode_chunk: usize,
    /// Decompression ratio limit. Default 200.
    pub max_decompression_ratio: u64,
    /// Decoded bytes allowed before the ratio applies. Default 1 MiB.
    pub decompression_grace: u64,
    /// Media types worth compressing; `type/*` matches a top-level type.
    pub compressible_types: Vec<String>,
    /// Optional per-message veto.
    pub should_compress: Option<ShouldCompress>,

    // ---- heads (sections 6 and 7)
    /// Accept Upgrade and CONNECT tunnels (advertised as `FEATURES.TUNNEL`).
    /// Default on.
    pub enable_tunnels: bool,
    /// Split `cookie` into crumbs for better HPACK reuse. Default off.
    pub split_cookies: bool,
    /// Extra header names always sent never-indexed.
    pub sensitive_headers: Vec<HeaderName>,
    /// `:scheme` for request URIs without one. Default `http`.
    pub default_scheme: Scheme,

    // ---- buffers and limits (sections 5, 8, and 10)
    /// Peer streams opened but not yet taken by the application. Default 256.
    pub accept_queue: usize,
    /// Local requests waiting for a stream slot. Default 1,024.
    pub max_pending_opens: usize,
    /// Outgoing body bytes buffered per stream. Default 64 KiB.
    pub stream_send_buffer: usize,
    /// Outgoing body bytes buffered per connection. Default 16 MiB.
    pub send_buffer_limit: usize,
    /// Transport write buffer high-water mark. Default 64 KiB.
    pub write_buffer_limit: usize,
    /// Resets of unaccepted streams allowed per 10 s. Default 200.
    pub max_unaccepted_resets: u32,
    /// Largest share (percent) of peer streams reset after acceptance,
    /// over the last 1,000. Default 50.
    pub max_accepted_reset_percent: u32,
    /// Junk frames allowed per 10 s, when they also outnumber useful ones. Default 10,000.
    pub max_junk_frames: u64,
    /// Queued control-frame replies. Default 1,000.
    pub max_control_queue: usize,
    /// Memory shared by every connection given the same budget. Default none.
    pub memory_budget: Option<MemoryBudget>,

    /// Metrics callbacks. Default: none.
    pub observer: Arc<dyn Observer>,
    /// First local stream ID; test-only, to exercise retirement.
    #[doc(hidden)]
    pub first_stream_id: Option<u32>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("max_frame_size", &self.max_frame_size)
            .field("initial_stream_window", &self.initial_stream_window)
            .field("initial_connection_window", &self.initial_connection_window)
            .field("max_concurrent_streams", &self.max_concurrent_streams)
            .field("compression", &self.compression)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::from_secs(10),
            ping_interval: Duration::from_secs(30),
            ping_timeout: Duration::from_secs(10),
            write_timeout: Duration::from_secs(30),
            goaway_notice_timeout: Duration::from_secs(5),
            drain_timeout: Duration::from_secs(30),
            credit_stall_timeout: Duration::from_secs(300),
            reclaim_after: Duration::from_secs(30),
            stream_idle_timeout: None,
            open_timeout: Duration::from_secs(10),
            max_frame_size: 16_384,
            initial_stream_window: 512 * 1024,
            initial_connection_window: 16 * 1024 * 1024,
            max_concurrent_streams: 1_000,
            max_head_size: 16_384,
            header_table_size: 4_096,
            max_encoder_table_size: 4_096,
            compression: cfg!(feature = "zstd"),
            body_level: 3,
            min_compress_size: 256,
            body_window_log: 17,
            max_body_window_log: 17,
            max_compressed_streams: 16,
            max_decoding_streams: 16,
            decode_chunk: 64 * 1024,
            max_decompression_ratio: 200,
            decompression_grace: 1024 * 1024,
            compressible_types: DEFAULT_COMPRESSIBLE_TYPES
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
            should_compress: None,
            enable_tunnels: true,
            split_cookies: false,
            sensitive_headers: Vec::new(),
            default_scheme: Scheme::HTTP,
            accept_queue: 256,
            max_pending_opens: 1_024,
            stream_send_buffer: 64 * 1024,
            send_buffer_limit: 16 * 1024 * 1024,
            write_buffer_limit: 64 * 1024,
            max_unaccepted_resets: 200,
            max_accepted_reset_percent: 50,
            max_junk_frames: 10_000,
            max_control_queue: 1_000,
            memory_budget: None,
            observer: Arc::new(NoopObserver),
            first_stream_id: None,
        }
    }
}

/// Why a configuration was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid weft config: {0}")]
pub struct ConfigError(pub &'static str);

impl Config {
    /// A builder starting from the defaults.
    pub fn builder() -> ConfigBuilder {
        ConfigBuilder {
            config: Config::default(),
        }
    }

    /// The SETTINGS this side advertises.
    pub fn local_settings(&self) -> Settings {
        let compression = self.compression && cfg!(feature = "zstd");
        Settings {
            max_frame_size: self.max_frame_size,
            initial_stream_window: self.initial_stream_window,
            max_concurrent_streams: self.max_concurrent_streams,
            max_head_size: self.max_head_size,
            header_table_size: self.header_table_size,
            body_codecs: if compression {
                BodyCodecs::ZSTD
            } else {
                BodyCodecs::NONE
            },
            max_body_window_log: self.max_body_window_log,
            features: if self.enable_tunnels {
                Features::TUNNEL
            } else {
                Features(0)
            },
            max_compressed_streams: if compression {
                self.max_decoding_streams
            } else {
                0
            },
        }
    }

    /// Checks ranges and combinations that would break the protocol or the
    /// memory budget.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.local_settings()
            .validate()
            .map_err(|_| ConfigError("a setting is outside its protocol range"))?;
        if self.initial_stream_window == 0 || self.initial_connection_window == 0 {
            return Err(ConfigError("windows must be above 0"));
        }
        if self.initial_connection_window > MAX_WINDOW {
            return Err(ConfigError("connection window above 2^31 - 1"));
        }
        if self.initial_connection_window < self.initial_stream_window {
            return Err(ConfigError(
                "connection window smaller than the stream window",
            ));
        }
        if !(10..=27).contains(&self.body_window_log) {
            return Err(ConfigError("body_window_log must be 10 to 27"));
        }
        if self.decode_chunk == 0 || self.stream_send_buffer == 0 || self.write_buffer_limit == 0 {
            return Err(ConfigError("buffer sizes must be above 0"));
        }
        if self.send_buffer_limit < self.stream_send_buffer {
            return Err(ConfigError(
                "send_buffer_limit smaller than stream_send_buffer",
            ));
        }
        if self.accept_queue == 0 {
            return Err(ConfigError("accept_queue must be above 0"));
        }
        Ok(())
    }
}

/// Builds a [`Config`]; every field has a setter with the field's name.
#[derive(Debug, Clone)]
pub struct ConfigBuilder {
    config: Config,
}

macro_rules! setters {
    ($($(#[$doc:meta])* $name:ident: $ty:ty),* $(,)?) => {
        impl ConfigBuilder {
            $(
                $(#[$doc])*
                #[must_use]
                pub fn $name(mut self, value: $ty) -> Self {
                    self.config.$name = value;
                    self
                }
            )*
        }
    };
}

setters! {
    /// See [`Config::handshake_timeout`].
    handshake_timeout: Duration,
    /// See [`Config::ping_interval`].
    ping_interval: Duration,
    /// See [`Config::ping_timeout`].
    ping_timeout: Duration,
    /// See [`Config::write_timeout`].
    write_timeout: Duration,
    /// See [`Config::goaway_notice_timeout`].
    goaway_notice_timeout: Duration,
    /// See [`Config::drain_timeout`].
    drain_timeout: Duration,
    /// See [`Config::credit_stall_timeout`].
    credit_stall_timeout: Duration,
    /// See [`Config::reclaim_after`].
    reclaim_after: Duration,
    /// See [`Config::stream_idle_timeout`].
    stream_idle_timeout: Option<Duration>,
    /// See [`Config::open_timeout`].
    open_timeout: Duration,
    /// See [`Config::max_frame_size`].
    max_frame_size: u32,
    /// See [`Config::initial_stream_window`].
    initial_stream_window: u32,
    /// See [`Config::initial_connection_window`].
    initial_connection_window: u32,
    /// See [`Config::max_concurrent_streams`].
    max_concurrent_streams: u32,
    /// See [`Config::max_head_size`].
    max_head_size: u32,
    /// See [`Config::header_table_size`].
    header_table_size: u32,
    /// See [`Config::max_encoder_table_size`].
    max_encoder_table_size: u32,
    /// See [`Config::compression`].
    compression: bool,
    /// See [`Config::body_level`].
    body_level: i32,
    /// See [`Config::min_compress_size`].
    min_compress_size: u64,
    /// See [`Config::body_window_log`].
    body_window_log: u32,
    /// See [`Config::max_body_window_log`].
    max_body_window_log: u32,
    /// See [`Config::max_compressed_streams`].
    max_compressed_streams: u32,
    /// See [`Config::max_decoding_streams`].
    max_decoding_streams: u32,
    /// See [`Config::decode_chunk`].
    decode_chunk: usize,
    /// See [`Config::max_decompression_ratio`].
    max_decompression_ratio: u64,
    /// See [`Config::decompression_grace`].
    decompression_grace: u64,
    /// See [`Config::compressible_types`].
    compressible_types: Vec<String>,
    /// See [`Config::enable_tunnels`].
    enable_tunnels: bool,
    /// See [`Config::split_cookies`].
    split_cookies: bool,
    /// See [`Config::sensitive_headers`].
    sensitive_headers: Vec<HeaderName>,
    /// See [`Config::default_scheme`].
    default_scheme: Scheme,
    /// See [`Config::accept_queue`].
    accept_queue: usize,
    /// See [`Config::max_pending_opens`].
    max_pending_opens: usize,
    /// See [`Config::stream_send_buffer`].
    stream_send_buffer: usize,
    /// See [`Config::send_buffer_limit`].
    send_buffer_limit: usize,
    /// See [`Config::write_buffer_limit`].
    write_buffer_limit: usize,
    /// See [`Config::max_unaccepted_resets`].
    max_unaccepted_resets: u32,
    /// See [`Config::max_accepted_reset_percent`].
    max_accepted_reset_percent: u32,
    /// See [`Config::max_junk_frames`].
    max_junk_frames: u64,
    /// See [`Config::max_control_queue`].
    max_control_queue: usize,
    /// See [`Config::observer`].
    observer: Arc<dyn Observer>,
}

impl ConfigBuilder {
    /// See [`Config::memory_budget`].
    #[must_use]
    pub fn memory_budget(mut self, budget: MemoryBudget) -> Self {
        self.config.memory_budget = Some(budget);
        self
    }

    /// See [`Config::should_compress`].
    #[must_use]
    pub fn should_compress(
        mut self,
        f: impl Fn(&HeaderMap) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.config.should_compress = Some(Arc::new(f));
        self
    }

    /// Test-only: the first local stream ID.
    #[doc(hidden)]
    #[must_use]
    pub fn first_stream_id(mut self, id: u32) -> Self {
        self.config.first_stream_id = Some(id);
        self
    }

    /// Validates and returns the config.
    pub fn build(self) -> Result<Config, ConfigError> {
        self.config.validate()?;
        Ok(self.config)
    }
}

impl fmt::Debug for dyn Observer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Observer")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        Config::builder().build().unwrap();
    }

    #[test]
    fn rejects_broken_combinations() {
        assert!(Config::builder().initial_stream_window(0).build().is_err());
        assert!(
            Config::builder()
                .initial_connection_window(1024)
                .build()
                .is_err()
        );
        assert!(Config::builder().max_frame_size(1000).build().is_err());
    }
}
