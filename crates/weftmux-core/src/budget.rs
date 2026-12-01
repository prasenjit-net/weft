//! A memory budget shared by every connection in a process (DESIGN.md
//! section 10, "Memory budget per process").

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Semaphore;

/// Caps the bytes buffered across every connection that shares it.
///
/// Connection-level receive credit beyond 64 KiB is granted out of the
/// budget, and outgoing body bytes and zstd encoder contexts draw from it.
/// When it runs out, peers and application bodies slow down; nothing fails.
/// Clone it to share it.
#[derive(Clone, Debug)]
pub struct MemoryBudget {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    sem: Semaphore,
    total: usize,
    in_use: AtomicUsize,
}

/// Largest single reservation; keeps amounts within the semaphore's limits.
const MAX_CHUNK: usize = u32::MAX as usize;

impl MemoryBudget {
    /// A budget of `bytes`.
    pub fn new(bytes: usize) -> Self {
        let total = bytes.min(Semaphore::MAX_PERMITS);
        Self {
            inner: Arc::new(Inner {
                sem: Semaphore::new(total),
                total,
                in_use: AtomicUsize::new(0),
            }),
        }
    }

    /// The budget's size.
    pub fn total(&self) -> usize {
        self.inner.total
    }

    /// Bytes reserved right now.
    pub fn in_use(&self) -> usize {
        self.inner.in_use.load(Ordering::Relaxed)
    }

    /// Bytes still available.
    pub fn available(&self) -> usize {
        self.inner.sem.available_permits()
    }

    /// Reserves up to `n` bytes without waiting, and returns how many.
    pub(crate) fn reserve_up_to(&self, n: usize) -> usize {
        let mut want = n.min(self.available()).min(MAX_CHUNK);
        while want > 0 {
            if let Ok(p) = self.inner.sem.try_acquire_many(want as u32) {
                p.forget();
                self.inner.in_use.fetch_add(want, Ordering::Relaxed);
                return want;
            }
            want = want.min(self.available());
        }
        0
    }

    /// Reserves exactly `n` bytes without waiting, or nothing.
    pub(crate) fn try_reserve(&self, n: usize) -> bool {
        if n == 0 {
            return true;
        }
        match u32::try_from(n)
            .ok()
            .and_then(|n| self.inner.sem.try_acquire_many(n).ok())
        {
            Some(p) => {
                p.forget();
                self.inner.in_use.fetch_add(n, Ordering::Relaxed);
                true
            }
            None => false,
        }
    }

    /// Reserves `n` bytes, waiting for them. Amounts above the budget are
    /// capped at the budget, so a large chunk still makes progress.
    pub(crate) async fn reserve(&self, n: usize) -> usize {
        let n = n.min(self.inner.total).min(MAX_CHUNK);
        if n == 0 {
            return 0;
        }
        match self.inner.sem.acquire_many(n as u32).await {
            Ok(p) => {
                p.forget();
                self.inner.in_use.fetch_add(n, Ordering::Relaxed);
                n
            }
            Err(_) => 0,
        }
    }

    /// Returns `n` reserved bytes.
    pub(crate) fn release(&self, n: usize) {
        if n > 0 {
            self.inner.in_use.fetch_sub(n, Ordering::Relaxed);
            self.inner.sem.add_permits(n);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reserve_and_release() {
        let b = MemoryBudget::new(100);
        assert_eq!(b.reserve_up_to(60), 60);
        assert_eq!(b.reserve_up_to(60), 40);
        assert!(!b.try_reserve(1));
        assert_eq!(b.in_use(), 100);
        b.release(50);
        assert!(b.try_reserve(50));
        b.release(100);
        assert_eq!(b.reserve(1000).await, 100, "capped at the budget");
        b.release(100);
        assert_eq!(b.available(), 100);
    }
}
