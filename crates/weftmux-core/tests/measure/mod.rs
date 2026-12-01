//! Heap measurement for the security and memory tests. A test binary that
//! includes this module runs on a counting allocator.
#![allow(dead_code, unreachable_pub, clippy::print_stderr)]

use peak_alloc::PeakAlloc;

#[global_allocator]
pub static HEAP: PeakAlloc = PeakAlloc;

pub static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Runs one test alone, on its own runtime, and drops the runtime (and
/// everything it still holds) before the next test may start measuring.
pub fn run(paused: bool, test: impl std::future::Future<Output = ()>) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(paused)
        .build()
        .unwrap();
    rt.block_on(test);
    drop(rt);
}

pub const KIB: usize = 1024;
pub const MIB: usize = 1024 * 1024;

/// Peak heap growth from the moment it was started.
pub struct Meter {
    pub base: usize,
}

impl Meter {
    pub fn start() -> Self {
        HEAP.reset_peak_usage();
        Self {
            base: HEAP.current_usage(),
        }
    }

    /// Asserts the peak stayed within `bound`, and reports it.
    pub fn check(&self, what: &str, bound: usize) {
        let peak = HEAP.peak_usage().saturating_sub(self.base);
        eprintln!(
            "{what}: peak heap growth {:.2} MiB (bound {:.2} MiB)",
            peak as f64 / MIB as f64,
            bound as f64 / MIB as f64
        );
        assert!(
            peak <= bound,
            "{what}: peak {peak} bytes is over the {bound}-byte bound"
        );
    }
}

impl Meter {
    /// Peak growth so far, in bytes.
    pub fn peak(&self) -> usize {
        HEAP.peak_usage().saturating_sub(self.base)
    }

    /// Growth still held now, in bytes.
    pub fn held(&self) -> usize {
        HEAP.current_usage().saturating_sub(self.base)
    }
}

/// Bytes as MiB, for reports.
pub fn mib(bytes: usize) -> f64 {
    bytes as f64 / MIB as f64
}
