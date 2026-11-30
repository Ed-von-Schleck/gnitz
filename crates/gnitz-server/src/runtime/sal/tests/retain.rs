use super::*;
use crate::runtime::sal::fixtures::test_log;
use crate::runtime::sal::writer::SalWriter;
use gnitz_wire::{WireStatus, peek_control_block};

const SIZE: usize = 1 << 20;
const NW: usize = 3;

/// A writer at epoch 1 keeping its closed epochs under a fresh data directory.
fn retaining(budget: u64) -> (tempfile::TempDir, SalWriter) {
    let dir = tempfile::tempdir().unwrap();
    let retention = Retention::open(dir.path().to_str().unwrap(), budget).unwrap();
    (dir, test_log(SIZE, NW, 1).retaining(retention))
}

/// The pieces of `framed` frames, each with whether it carries rows.
fn pieces(framed: &[u8]) -> Vec<(Piece, bool)> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < framed.len() {
        let len = u32::from_le_bytes(framed[at..at + 4].try_into().unwrap()) as usize;
        let frame = &framed[at + 4..at + 4 + len];
        let ctrl = peek_control_block(frame).unwrap();
        out.push((Piece::read(&ctrl.hdr).unwrap(), ctrl.data.is_some()));
        at += 4 + len;
    }
    out
}

/// The zone positions `framed` holds, each once.
fn zones(framed: &[u8]) -> Vec<u64> {
    pieces(framed)
        .into_iter()
        .filter(|(p, _)| p.zone_end)
        .map(|(p, _)| p.position)
        .collect()
}

fn checkpoint(w: &SalWriter) {
    w.excl().checkpoint_reset();
}

#[test]
fn the_history_is_minted_once_and_kept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let first = Retention::open(path, 1).unwrap().history();
    assert_ne!(first, 0);
    assert_eq!(Retention::open(path, 1).unwrap().history(), first);
    let other = tempfile::tempdir().unwrap();
    assert_ne!(
        Retention::open(other.path().to_str().unwrap(), 1).unwrap().history(),
        first
    );
}

/// Each zone a follower is sent arrives whole, in log order, with every
/// member's payloads as frames, the non-zone groups between passed over.
#[test]
fn zones_are_read_whole_across_a_kept_epoch_into_the_live_one() {
    let (_dir, w) = retaining(u64::MAX);
    let start = w.position();
    let (first, _) = w.push_zone(&[16, 17]);
    w.command();
    let (second, _) = w.push_zone(&[18]);
    w.make_durable();
    checkpoint(&w);
    let (third, _) = w.push_zone(&[16]);
    w.make_durable();

    let mut out = Vec::new();
    let (reached, n) = w.cork_after(start, usize::MAX, &mut out).unwrap();
    assert_eq!((n, zones(&out)), (3, vec![first, second, third]));
    assert_eq!(reached, w.position());
    // Every worker's payload of each member, each carrying its rows.
    let first_zone: Vec<_> = pieces(&out).into_iter().filter(|(p, _)| p.position == first).collect();
    assert_eq!(first_zone.len(), 2 * NW);
    assert!(first_zone.iter().all(|(_, rows)| *rows));
    assert_eq!(
        first_zone.iter().map(|(p, _)| (p.group, p.target)).collect::<Vec<_>>(),
        [(0, 16), (0, 16), (0, 16), (1, 17), (1, 17), (1, 17)]
    );
    // From the kept epoch's last zone, the read goes on into the live epoch.
    let mut out = Vec::new();
    assert_eq!(w.cork_after(second, usize::MAX, &mut out).unwrap(), (reached, 1));
    assert_eq!(zones(&out), vec![third]);
    // Nothing more: the position stays.
    let mut out = Vec::new();
    assert_eq!(w.cork_after(reached, usize::MAX, &mut out).unwrap(), (reached, 0));
    assert!(out.is_empty());
}

#[test]
fn a_zone_not_yet_durable_is_not_sent() {
    let (_dir, w) = retaining(u64::MAX);
    let start = w.position();
    let (first, _) = w.push_zone(&[16]);
    w.make_durable();
    w.push_zone(&[17]);
    let mut out = Vec::new();
    let (reached, n) = w.cork_after(start, usize::MAX, &mut out).unwrap();
    assert_eq!((n, zones(&out)), (1, vec![first]));
    assert_eq!(reached, first);
}

#[test]
fn a_budget_ends_the_read_after_a_whole_zone() {
    let (_dir, w) = retaining(u64::MAX);
    let start = w.position();
    let (first, _) = w.push_zone(&[16]);
    let (second, _) = w.push_zone(&[17]);
    w.make_durable();
    let mut out = Vec::new();
    assert_eq!(w.cork_after(start, 1, &mut out).unwrap(), (first, 1));
    let mut out = Vec::new();
    assert_eq!(w.cork_after(first, 1, &mut out).unwrap(), (second, 1));
}

#[test]
fn a_catalog_zone_is_sent_as_its_families_rows() {
    let (_dir, w) = retaining(u64::MAX);
    let start = w.position();
    let rows = crate::test_support::table_tab_batch(&[(40, "t", 1)]);
    w.ddl_zone(&[(crate::catalog::SysFamily::Table, &rows)]);
    w.make_durable();
    let mut out = Vec::new();
    w.cork_after(start, usize::MAX, &mut out).unwrap();
    let got = pieces(&out);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0.target, crate::catalog::SysFamily::Table.id());
    assert!(got[0].1 && got[0].0.zone_end);
}

#[test]
fn a_position_no_group_starts_at_is_expired() {
    let (_dir, w) = retaining(u64::MAX);
    let start = w.position();
    w.push_zone(&[16]);
    w.make_durable();
    let mut out = Vec::new();
    // Inside the first group.
    let inside = start + 8;
    assert!(matches!(
        w.cork_after(inside, usize::MAX, &mut out),
        Err(f) if f.status == WireStatus::ReplExpired
    ));
    // Past the published end.
    let past = w.position() + 64;
    assert!(matches!(
        w.cork_after(past, usize::MAX, &mut out),
        Err(f) if f.status == WireStatus::ReplExpired
    ));
    // An epoch the server never kept.
    assert!(matches!(
        w.cork_after(epoch_word(0, 0), usize::MAX, &mut out),
        Err(f) if f.status == WireStatus::ReplExpired
    ));
}

/// Past the budget the oldest epochs go, the newest always stays, and a
/// position in a dropped one is expired.
#[test]
fn epochs_past_the_budget_are_dropped_oldest_first() {
    let (_dir, w) = retaining(1);
    let start = w.position();
    w.push_zone(&[16]);
    w.make_durable();
    checkpoint(&w);
    let second = w.position();
    w.push_zone(&[17]);
    w.make_durable();
    checkpoint(&w);
    let mut out = Vec::new();
    assert!(matches!(
        w.cork_after(start, usize::MAX, &mut out),
        Err(f) if f.status == WireStatus::ReplExpired
    ));
    let (_, n) = w.cork_after(second, usize::MAX, &mut out).unwrap();
    assert_eq!(n, 1);
}

/// A position past a kept epoch's end — the base of a group after the
/// committed tail a boot kept — is that epoch's end.
#[test]
fn a_position_past_a_kept_epochs_end_reads_on_in_the_next() {
    let (_dir, w) = retaining(u64::MAX);
    w.push_zone(&[16]);
    w.make_durable();
    let past = w.position() + 4096;
    checkpoint(&w);
    let (live, _) = w.push_zone(&[17]);
    w.make_durable();
    let mut out = Vec::new();
    assert_eq!(w.cork_after(past, usize::MAX, &mut out).unwrap(), (live, 1));
}

#[test]
fn a_writer_keeping_nothing_refuses() {
    let w = test_log(SIZE, NW, 1);
    let mut out = Vec::new();
    assert!(matches!(
        w.cork_after(w.position(), usize::MAX, &mut out),
        Err(f) if f.status == WireStatus::Error
    ));
}

/// A payload larger than one frame is cut into frames of whole rows, every
/// row in one of them once.
#[test]
fn a_payload_past_one_frame_is_cut_into_frames() {
    use crate::runtime::sal::Routed;
    use crate::runtime::sal::group::Group;
    use crate::test_support::{encode_schema_record, make_batch_bytes, make_schema_pk_u64_payload_string};
    use gnitz_store::relation::PkRule;

    let dir = tempfile::tempdir().unwrap();
    let retention = Retention::open(dir.path().to_str().unwrap(), u64::MAX).unwrap();
    let w = test_log(128 << 20, 1, 1).retaining(retention);
    let schema = make_schema_pk_u64_payload_string();
    let wide = vec![b'x'; 1 << 20];
    let rows: Vec<(u64, i64, &[u8])> = (0..70).map(|pk| (pk, 1, wide.as_slice())).collect();
    let batch = make_batch_bytes(&schema, &rows);
    let record = encode_schema_record(&schema);
    let start = w.position();
    w.commit_zone(&[Group::push(
        16,
        PkRule::Enforce,
        &record,
        Routed::Same(batch.as_mem_batch().wire_whole()),
    )]);
    w.make_durable();

    let mut out = Vec::new();
    w.cork_after(start, usize::MAX, &mut out).unwrap();
    let (mut at, mut frames, mut seen) = (0, 0, 0);
    while at < out.len() {
        let len = u32::from_le_bytes(out[at..at + 4].try_into().unwrap()) as usize;
        assert!(len <= MAX_FRAME_PAYLOAD);
        let frame = &out[at + 4..at + 4 + len];
        let ctrl = peek_control_block(frame).unwrap();
        let block = &frame[ctrl.data.unwrap()];
        seen += gnitz_zset::repr::MemBatch::of_wal_block(block, &schema).unwrap().len();
        frames += 1;
        at += 4 + len;
    }
    assert!(frames > 1);
    assert_eq!(seen, 70);
    assert!(pieces(&out).last().unwrap().0.zone_end);
}
