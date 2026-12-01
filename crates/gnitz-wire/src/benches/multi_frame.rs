use super::*;
use crate::peek_control_block;
use gnitz_foundation::perf::Counter;
use std::hint::black_box;

/// Instructions per request, into a buffer the rounds reuse: a `SCAN_MULTI` of
/// one and of four relations and a `DELTA_POLL` of four views encoded, then
/// peeked, checked as a client frame and decoded, as the server reads one.
#[test]
#[ignore = "benchmark; run with --release --ignored --nocapture --test-threads=1"]
fn request_codec_bench() {
    const ROUNDS: u64 = 20_000;
    let counter = Counter::instructions();
    let spec = [0u8; 48];
    let scans: Vec<ScanItem<'_>> = (1..=4)
        .map(|tid| ScanItem {
            target: Target { tid, token: 9 },
            reply_layout: 3,
            spec: &spec,
        })
        .collect();
    let polls: Vec<DeltaPollItem<'_>> = (1..=4)
        .map(|tid| DeltaPollItem {
            view: Target { tid, token: 9 },
            from: DeltaCursor::from_pair(5, 6),
            reply_layout: 3,
            spec: &spec,
        })
        .collect();
    let mut out = Vec::new();
    let mut run = |name: &str, encode: &dyn Fn(&mut Vec<u8>), decode: &dyn Fn(&[u8], &ControlHeader) -> usize| {
        let (mut enc, mut dec) = (0, 0);
        for _ in 0..ROUNDS {
            out.clear();
            enc += counter.measure(|| encode(black_box(&mut out))).1;
            dec += counter
                .measure(|| {
                    let ctrl = peek_control_block(black_box(&out)).unwrap();
                    ctrl.client_verb().unwrap();
                    black_box(decode(&out[ctrl.body.clone()], &ctrl.hdr))
                })
                .1;
        }
        println!(
            "request_codec_bench {name}: encode {} instr, decode {} instr",
            enc / ROUNDS,
            dec / ROUNDS
        );
    };
    let scan = |b: &[u8], _: &ControlHeader| decode_scan_multi(b).unwrap().len();
    run("scan x1", &|out| encode_scan_multi(out, &scans[..1]), &scan);
    run("scan x4", &|out| encode_scan_multi(out, &scans), &scan);
    run("delta x4", &|out| encode_delta_poll(out, &polls, None), &|b, h| {
        decode_delta_poll(b, h).unwrap().items.len()
    });
}
