//! Property tests for the stream grammar and flow-control windows.

use proptest::prelude::*;
use regex::Regex;
use weftmux_proto::ErrorCode;
use weftmux_proto::flow::{RecvWindow, SendWindow};
use weftmux_proto::head::HeadKind;
use weftmux_proto::stream::{Half, HalfFrame, MAX_INFORMATIONAL};

/// Frames as letters: r/R request head with/without END_STREAM, I
/// informational, s/S response head with/without END_STREAM, d/D DATA
/// with/without END_STREAM, T/t TRAILERS with/without END_STREAM.
fn frame(c: char) -> HalfFrame {
    let head = |kind, end_stream| HalfFrame::Headers { kind, end_stream };
    match c {
        'r' => head(HeadKind::Request, true),
        'R' => head(HeadKind::Request, false),
        'I' => head(HeadKind::Informational, false),
        's' => head(HeadKind::Response, true),
        'S' => head(HeadKind::Response, false),
        'd' => HalfFrame::Data { end_stream: true },
        'D' => HalfFrame::Data { end_stream: false },
        'T' => HalfFrame::Trailers { end_stream: true },
        _ => HalfFrame::Trailers { end_stream: false },
    }
}

/// The index of the first rejected frame, or `None`.
fn first_rejection(mut half: Half, word: &str) -> Option<(usize, ErrorCode)> {
    for (i, c) in word.chars().enumerate() {
        if let Err(e) = half.on_frame(frame(c)) {
            return Some((i, e.code));
        }
    }
    None
}

/// The longest prefix of `word` in the prefix-closed language `prefixes`.
fn first_outside(prefixes: &Regex, word: &str) -> Option<usize> {
    (1..=word.len())
        .find(|&n| !prefixes.is_match(&word[..n]))
        .map(|n| n - 1)
}

proptest! {
    /// W-STREAM-04, initiator: `HEADERS(request) DATA* TRAILERS?`, checked
    /// against an independent regular expression of its valid prefixes.
    #[test]
    fn initiator_grammar_matches_the_spec(word in "[rRIsSdDTt]{0,12}") {
        let prefixes = Regex::new("^(|r|RD*|RD*d|RD*T)$").unwrap();
        let got = first_rejection(Half::initiator(), &word).map(|(i, _)| i);
        prop_assert_eq!(got, first_outside(&prefixes, &word));
    }

    /// W-STREAM-04, responder: `HEADERS(informational)* HEADERS(response)
    /// DATA* TRAILERS?`, with at most 16 informational heads.
    #[test]
    fn responder_grammar_matches_the_spec(word in "[rRIsSdDTt]{0,12}|I{10,20}[sSdDT]{0,3}") {
        let prefixes = Regex::new("^(I*|I*s|I*SD*|I*SD*d|I*SD*T)$").unwrap();
        let mut expected = first_outside(&prefixes, &word);
        let seventeenth = word.match_indices('I').nth(MAX_INFORMATIONAL as usize).map(|(i, _)| i);
        if let Some(i) = seventeenth
            && expected.is_none_or(|e| i < e)
        {
            expected = Some(i);
        }
        let got = first_rejection(Half::responder(), &word);
        prop_assert_eq!(got.map(|(i, _)| i), expected);
        if let (Some((i, code)), Some(s)) = (got, seventeenth)
            && i == s
        {
            prop_assert_eq!(code, ErrorCode::ENHANCE_YOUR_CALM);
        }
    }
}

#[derive(Debug, Clone)]
enum Op {
    Receive(u32),
    Release(u32),
    Update(u32),
    Grow(u32),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u32..200_000).prop_map(Op::Receive),
        (0u32..200_000).prop_map(Op::Release),
        (0u32..300_000).prop_map(Op::Update),
        (0u32..100_000).prop_map(Op::Grow),
    ]
}

proptest! {
    /// W-FLOW-01 to W-FLOW-05: credit is conserved exactly. Whatever the
    /// order of receives, releases, updates, and growth, the peer's credit,
    /// the pending credit, and the bytes in use always add up to the
    /// window, and the peer can never send more than it was granted.
    #[test]
    fn receive_window_conserves_credit(initial in 1u32..1_000_000, ops in prop::collection::vec(op(), 0..200)) {
        let mut w = RecvWindow::new(initial);
        let mut granted_to_peer: u64 = u64::from(initial);
        let mut received: u64 = 0;
        for op in ops {
            match op {
                Op::Receive(n) => {
                    let before = w;
                    match w.receive(n) {
                        Ok(()) => received += u64::from(n),
                        Err(_) => {
                            prop_assert!(n > before.remaining());
                            prop_assert_eq!(w, before, "a failed receive changes nothing");
                        }
                    }
                }
                Op::Release(n) => {
                    let n = n.min(w.in_use());
                    w.release(n);
                }
                Op::Update(threshold) => {
                    if let Some(inc) = w.take_update(threshold) {
                        prop_assert!(inc > 0 && inc >= threshold);
                        granted_to_peer += u64::from(inc);
                    }
                }
                Op::Grow(n) => w.grow(n),
            }
            prop_assert_eq!(
                u64::from(w.remaining()) + u64::from(w.pending()) + u64::from(w.in_use()),
                u64::from(w.capacity())
            );
            prop_assert!(received <= granted_to_peer, "the peer never sends more than it was granted");
            prop_assert_eq!(granted_to_peer - received, u64::from(w.remaining()));
        }
    }

    /// The send side never exceeds its window or 2^31 - 1.
    #[test]
    fn send_window_stays_in_range(initial in 0u32..=0x7fff_ffff, ops in prop::collection::vec((any::<bool>(), 0u32..=0x7fff_ffff), 0..100)) {
        let mut w = SendWindow::new(initial);
        for (grant, n) in ops {
            if grant {
                let before = w;
                if w.grant(n).is_err() {
                    prop_assert_eq!(w, before);
                }
            } else {
                let n = n.min(w.available());
                w.consume(n);
            }
            prop_assert!(w.available() <= 0x7fff_ffff);
        }
    }
}
