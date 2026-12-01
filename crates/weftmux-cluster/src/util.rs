//! Small shared pieces: boxed transports, rate limiting, and backoff.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::Instant;

/// A transport: anything that reads and writes bytes, such as a TLS stream.
pub trait Io: AsyncRead + AsyncWrite + Unpin + Send + 'static {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Io for T {}

/// A boxed transport.
pub type BoxIo = Box<dyn Io>;

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// Dials `(node or client name, address, TLS name)` and returns a transport.
pub(crate) type DialFn =
    std::sync::Arc<dyn Fn(String, String) -> BoxFuture<io::Result<BoxIo>> + Send + Sync>;

/// Wraps a dial closure returning any [`Io`].
pub(crate) fn dial_fn<F, Fut, I>(f: F) -> DialFn
where
    F: Fn(String, String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = io::Result<I>> + Send + 'static,
    I: Io,
{
    std::sync::Arc::new(move |a, b| {
        let fut = f(a, b);
        Box::pin(async move { fut.await.map(|io| Box::new(io) as BoxIo) })
    })
}

/// A token bucket: `rate` per second, bursts up to `burst`.
#[derive(Debug)]
pub(crate) struct TokenBucket {
    rate: f64,
    burst: f64,
    tokens: f64,
    at: Instant,
}

impl TokenBucket {
    pub(crate) fn new(rate: u32, burst: u32) -> Self {
        Self {
            rate: f64::from(rate),
            burst: f64::from(burst.max(1)),
            tokens: f64::from(burst.max(1)),
            at: Instant::now(),
        }
    }

    /// Takes one token if there is one.
    pub(crate) fn try_take(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.at).as_secs_f64();
        self.at = now;
        self.tokens = (self.tokens + elapsed * self.rate).min(self.burst);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Exponential backoff with full jitter (DESIGN.md section 11): the n-th
/// retry waits a random time in `[0, min(max, min_delay * 2^n)]`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Backoff {
    min: Duration,
    max: Duration,
    failures: u32,
}

impl Backoff {
    pub(crate) fn new(min: Duration, max: Duration) -> Self {
        Self {
            min,
            max,
            failures: 0,
        }
    }

    /// Records a failure and returns how long to wait before the next try.
    pub(crate) fn fail(&mut self) -> Duration {
        let cap = self
            .min
            .saturating_mul(1u32 << self.failures.min(20))
            .min(self.max);
        self.failures = self.failures.saturating_add(1);
        cap.mul_f64(rand::random::<f64>())
    }

    pub(crate) fn reset(&mut self) {
        self.failures = 0;
    }
}

/// A random delay in `[0, max)`, for spreading dials.
pub(crate) fn jitter(max: Duration) -> Duration {
    max.mul_f64(rand::random::<f64>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn bucket_refills_at_its_rate() {
        let mut b = TokenBucket::new(200, 1000);
        let now = Instant::now();
        assert_eq!((0..1500).filter(|_| b.try_take(now)).count(), 1000);
        let later = now + Duration::from_millis(500);
        assert_eq!((0..500).filter(|_| b.try_take(later)).count(), 100);
    }

    #[test]
    fn backoff_is_capped_and_jittered() {
        let mut b = Backoff::new(Duration::from_secs(1), Duration::from_secs(60));
        for n in 0..12 {
            let d = b.fail();
            let cap = Duration::from_secs(1u64 << n).min(Duration::from_secs(60));
            assert!(d <= cap, "{d:?} > {cap:?}");
        }
        b.reset();
        assert!(b.fail() <= Duration::from_secs(1));
    }
}
