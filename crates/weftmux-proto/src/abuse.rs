//! Abuse counters (DESIGN.md section 10). Time is passed in, so the
//! counters are deterministic and testable.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Counts events over a sliding window, in one-second buckets.
#[derive(Clone, Debug)]
pub struct SlidingCount {
    origin: Instant,
    buckets: VecDeque<(u64, u32)>,
    span_secs: u64,
}

impl SlidingCount {
    /// A counter over `span` (rounded up to whole seconds), starting at `now`.
    pub fn new(span: Duration, now: Instant) -> Self {
        let span_secs = span.as_secs().max(1) + u64::from(span.subsec_nanos() > 0);
        Self {
            origin: now,
            buckets: VecDeque::new(),
            span_secs,
        }
    }

    fn second(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.origin).as_secs()
    }

    fn expire(&mut self, sec: u64) {
        while let Some(&(s, _)) = self.buckets.front() {
            if s + self.span_secs <= sec {
                self.buckets.pop_front();
            } else {
                break;
            }
        }
    }

    /// Adds `n` events at `now` and returns the total in the window.
    pub fn add(&mut self, now: Instant, n: u32) -> u64 {
        let sec = self.second(now);
        self.expire(sec);
        match self.buckets.back_mut() {
            Some((s, count)) if *s == sec => *count = count.saturating_add(n),
            _ => self.buckets.push_back((sec, n)),
        }
        self.total(now)
    }

    /// Events in the window ending at `now`.
    pub fn total(&mut self, now: Instant) -> u64 {
        self.expire(self.second(now));
        self.buckets.iter().map(|&(_, c)| u64::from(c)).sum()
    }
}

/// The share of peer-opened streams the peer reset after the application
/// accepted them, over the last `window` streams opened (W-ABUSE-02).
///
/// Every stream counts when it opens, and is marked if the peer later
/// resets it. Counting streams only when they finish would let resets of
/// long-lived streams (event streams, long polls) outweigh the healthy ones
/// that are still running, and flag ordinary browser navigation.
#[derive(Clone, Debug)]
pub struct ResetShare {
    /// Whether each of the last `window` opened streams was reset.
    outcomes: VecDeque<bool>,
    /// Sequence number of `outcomes[0]`.
    base: u64,
    resets: usize,
    window: usize,
}

impl ResetShare {
    /// Tracks the last `window` streams.
    pub fn new(window: usize) -> Self {
        Self {
            outcomes: VecDeque::with_capacity(window.min(4096)),
            base: 0,
            resets: 0,
            window: window.max(1),
        }
    }

    /// Records a newly opened stream; returns its sequence number for
    /// [`ResetShare::reset`].
    pub fn open(&mut self) -> u64 {
        if self.outcomes.len() == self.window {
            if self.outcomes.pop_front() == Some(true) {
                self.resets -= 1;
            }
            self.base += 1;
        }
        self.outcomes.push_back(false);
        self.base + self.outcomes.len() as u64 - 1
    }

    /// Marks the stream with sequence number `seq` as reset by the peer.
    /// A stream that has left the window, or was already marked, is ignored.
    pub fn reset(&mut self, seq: u64) {
        let Some(i) = seq.checked_sub(self.base) else {
            return;
        };
        if let Some(slot) = usize::try_from(i)
            .ok()
            .and_then(|i| self.outcomes.get_mut(i))
            && !*slot
        {
            *slot = true;
            self.resets += 1;
        }
    }

    /// True if more than `max_percent` of the window was reset. Judged only
    /// once at least `min_samples` streams have opened, so one early
    /// cancellation does not count as an attack.
    pub fn exceeds(&self, max_percent: u32, min_samples: usize) -> bool {
        let n = self.outcomes.len();
        n >= min_samples && self.resets * 100 > n * max_percent as usize
    }
}

/// The junk-frame budget (W-ABUSE-03): exceeded when more than `limit` junk
/// frames arrive within the window *and* they outnumber useful frames in the
/// same window.
#[derive(Clone, Debug)]
pub struct JunkBudget {
    junk: SlidingCount,
    useful: SlidingCount,
    limit: u64,
}

impl JunkBudget {
    /// A budget of `limit` junk frames per `span`.
    pub fn new(limit: u64, span: Duration, now: Instant) -> Self {
        Self {
            junk: SlidingCount::new(span, now),
            useful: SlidingCount::new(span, now),
            limit,
        }
    }

    /// Records a useful frame.
    pub fn useful(&mut self, now: Instant) {
        self.useful.add(now, 1);
    }

    /// Records a junk frame; returns true if the budget is now exceeded.
    pub fn junk(&mut self, now: Instant) -> bool {
        let junk = self.junk.add(now, 1);
        junk > self.limit && junk > self.useful.total(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliding_count_expires() {
        let t0 = Instant::now();
        let mut c = SlidingCount::new(Duration::from_secs(10), t0);
        assert_eq!(c.add(t0, 5), 5);
        assert_eq!(c.add(t0 + Duration::from_secs(9), 1), 6);
        assert_eq!(c.total(t0 + Duration::from_secs(10)), 1);
        assert_eq!(c.total(t0 + Duration::from_secs(30)), 0);
    }

    #[test]
    fn w_abuse_02_reset_share() {
        let mut s = ResetShare::new(1000);
        for i in 0..200 {
            let seq = s.open();
            if i % 3 == 0 {
                s.reset(seq);
                s.reset(seq); // counted once
            }
        }
        assert!(!s.exceeds(50, 100), "a third reset is fine");
        for _ in 0..300 {
            let seq = s.open();
            s.reset(seq);
        }
        assert!(s.exceeds(50, 100));
        let mut early = ResetShare::new(1000);
        let seq = early.open();
        early.reset(seq);
        assert!(!early.exceeds(50, 100), "too few samples");
    }

    #[test]
    fn w_abuse_02_streams_still_running_count() {
        // 100 long-lived streams open; 40 are cancelled while the other 60
        // are still running. 40% is under the limit.
        let mut s = ResetShare::new(1000);
        let seqs: Vec<u64> = (0..100).map(|_| s.open()).collect();
        for &seq in &seqs[..40] {
            s.reset(seq);
        }
        assert!(!s.exceeds(50, 100));
    }

    #[test]
    fn w_abuse_02_old_streams_leave_the_window() {
        let mut s = ResetShare::new(10);
        let old: Vec<u64> = (0..10).map(|_| s.open()).collect();
        for &seq in &old {
            s.reset(seq);
        }
        assert!(s.exceeds(50, 10));
        for _ in 0..10 {
            s.open();
        }
        assert!(!s.exceeds(50, 10), "resets aged out with their streams");
        s.reset(old[0]); // left the window: ignored
        assert!(!s.exceeds(0, 10));
    }

    #[test]
    fn w_abuse_03_junk_needs_both_conditions() {
        let t0 = Instant::now();
        let mut b = JunkBudget::new(10, Duration::from_secs(10), t0);
        for _ in 0..20 {
            b.useful(t0);
        }
        for _ in 0..15 {
            assert!(!b.junk(t0), "junk is outnumbered by useful frames");
        }
        let mut hit = false;
        for _ in 0..10 {
            hit |= b.junk(t0);
        }
        assert!(hit);
    }
}
