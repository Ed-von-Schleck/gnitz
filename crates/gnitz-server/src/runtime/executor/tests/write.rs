use super::*;
use crate::runtime::reactor::Budget;
use crate::test_support::{make_batch, make_schema_u64_i64};
use gnitz_wire::WireConflictMode::{Error, Update};
use gnitz_zset::repr::Batch;

/// A stream is append-only and nothing clamps its weights, so every weight `>= 1`
/// is admitted and the first `<= 0` one is named. `Error` mode is refused whatever
/// the rows, an empty delta included.
#[test]
fn a_stream_push_admits_only_positive_weights_outside_error_mode() {
    let weighted = |weights: &[i64]| {
        let rows: Vec<(u64, i64, i64)> = weights.iter().enumerate().map(|(i, &w)| (i as u64, w, 0)).collect();
        make_batch(&make_schema_u64_i64(), &rows)
    };
    assert_eq!(check_stream_push(None, Update, 0), Ok(()));
    assert_eq!(
        check_stream_push(Some(weighted(&[1, 5, 1]).as_mem_batch()), Update, 0),
        Ok(())
    );
    for (weights, row) in [(&[0][..], 0), (&[-1], 0), (&[1, 1, -3], 2), (&[2, 0, -1], 1)] {
        let e =
            check_stream_push(Some(weighted(weights).as_mem_batch()), Update, 0).expect_err("a non-positive weight");
        let w = weights[row];
        assert!(e.contains(&format!("row {row} of this push carries weight {w}")), "{e}");
    }
    for batch in [None, Some(weighted(&[1]))] {
        let e = check_stream_push(batch.as_ref().map(Batch::as_mem_batch), Error, 0).expect_err("Error mode");
        assert!(e.contains("conflict mode 'error'"), "{e}");
    }
}

/// A PUSH frame of `rows` u64 keys under `hdr`.
fn frame_of(rows: u64, hdr: ControlHeader) -> RecvBuf {
    let schema = make_schema_u64_i64();
    let batch = make_batch(&schema, &(0..rows).map(|pk| (pk, 1, 0)).collect::<Vec<_>>());
    let mut frame = Vec::new();
    // The blob stands in for a shape record: the open write reads none.
    gnitz_wire::append_frame(&mut frame, &hdr, b"shape", Some(&batch.regions()));
    RecvBuf::detached(&frame)
}

/// A PUSH frame of `rows` u64 keys naming table 7, `more` setting
/// `continuation`.
fn push_frame(rows: u64, more: bool) -> RecvBuf {
    let mut hdr = ControlHeader::naming(ClientVerb::Push, 7.into(), 0);
    hdr.flags.continuation = more;
    frame_of(rows, hdr)
}

/// The write the frame `buf` heads.
fn open(buf: RecvBuf, spans: &Rc<Budget>) -> OpenWrite {
    let ctrl = gnitz_wire::peek_control_block(buf.as_slice()).unwrap();
    OpenWrite::new(buf, ctrl, spans)
}

/// An open write holds its frames in arrival order until its last, each
/// charged to the budget every open write shares until the write is done.
#[test]
fn an_open_write_holds_its_frames_in_order() {
    let spans = Budget::new(usize::MAX);
    let head = push_frame(3, true);
    let mut bytes = head.as_slice().len();
    let mut w = open(head, &spans);
    for (rows, more) in [(1, true), (2, false)] {
        let buf = push_frame(rows, more);
        bytes += buf.as_slice().len();
        assert_eq!(w.take(buf, &spans), Some(more));
    }
    assert_eq!(spans.held(), bytes);
    let frames = w.finish().unwrap();
    assert_eq!(spans.held(), 0, "a finished write releases its charges");
    let blocks: Vec<usize> = frames.iter().map(|(_, c)| c.data.clone().unwrap().len()).collect();
    assert_eq!(frames.len(), 3);
    assert!(blocks[0] > blocks[2] && blocks[2] > blocks[1], "{blocks:?}");
}

/// A frame the shared budget has no room for, one that is no client frame, or
/// one whose header is not its head's but for `continuation` refuses the
/// write: every frame it holds is released at once, the ones after it are
/// dropped as they arrive, and the first reason is the answer. Another
/// write's frames take the room the budget has left. A frame of another verb
/// breaks the write off.
#[test]
fn an_open_write_past_the_shared_limit_releases_every_frame() {
    let buf = push_frame(10, true);
    let spans = Budget::new(buf.as_slice().len() + 1);
    let mut w = open(buf, &spans);
    let other = open(push_frame(1, true), &spans);
    assert!(other.finish().is_err(), "the other write finds no room");
    w.take(push_frame(10, true), &spans);
    assert_eq!(spans.held(), 0, "the frames held are released");
    w.take(push_frame(1, false), &spans);
    assert_eq!(spans.held(), 0, "a frame after the refusal is dropped");
    let why = w.finish().err().expect("refused");
    assert!(
        why.text.contains(&format!("{}-byte limit", spans.cap())),
        "{}",
        why.text
    );

    let head = ControlHeader::naming(ClientVerb::Push, 7.into(), 0);
    let more = WireFlags { continuation: true, ..head.flags };
    for (hdr, want) in [
        (
            ControlHeader {
                flags: WireFlags { scan_last: true, ..more },
                ..head
            },
            "decode error",
        ),
        (
            ControlHeader {
                flags: more,
                ..ControlHeader::naming(ClientVerb::Push, 8.into(), 0)
            },
            "head's header",
        ),
        (
            ControlHeader {
                flags: WireFlags { conflict_mode: Error, ..more },
                ..head
            },
            "head's header",
        ),
    ] {
        let mut w = open(push_frame(1, true), &spans);
        assert_eq!(w.take(frame_of(1, hdr), &spans), Some(true));
        let why = w.finish().err().expect("refused");
        assert!(why.text.contains(want), "{}", why.text);
    }
    let mut w = open(push_frame(1, true), &spans);
    let txn = frame_of(1, ControlHeader::naming(ClientVerb::PushTxn, 0.into(), 0));
    assert_eq!(w.take(txn, &spans), None, "another verb breaks the write off");
}

/// An `Update` family of table 7 holding the keys `pks`.
fn family_of(pks: &[u64]) -> TxnFamily {
    let rows: Vec<(u64, i64, i64)> = pks.iter().map(|&pk| (pk, 1, 0)).collect();
    let batch = make_batch(&make_schema_u64_i64(), &rows);
    TxnFamily::new(7, Update, FamilyRows::Built(batch))
}

/// A family conflicts with a commit after its basis that wrote one of its keys,
/// and with none that wrote only other keys; after a read of the whole table,
/// with any commit to it. A basis below the boot seed, or below a commit the
/// table's log dropped, conflicts with any commit to the table after it.
#[test]
fn a_family_conflicts_with_a_later_commit_of_its_keys() {
    let writes = Writes::new(100, 2);
    writes.table(7);
    let conflicts = |pks: &[u64], lsn, whole_table| {
        let mut family = family_of(pks);
        family.read = Some(ReadBasis { lsn, whole_table });
        writes.conflict(&[family]).is_some()
    };
    assert!(!conflicts(&[1], 100, false), "no commit this boot");
    assert!(!conflicts(&[1], 100, true), "no commit this boot");
    assert!(conflicts(&[1], 99, false), "a basis from before the boot");

    writes.committed(7, family_of(&[1]).rows.view(), 110);
    assert!(conflicts(&[1], 105, false), "the same key");
    assert!(conflicts(&[3, 1], 105, false), "one of its keys");
    assert!(!conflicts(&[2], 105, false), "another key");
    assert!(conflicts(&[2], 105, true), "a whole-table read");
    assert!(!conflicts(&[1], 110, true), "the read saw the commit");

    // Two keys held: the commit at 110 is dropped.
    writes.committed(7, family_of(&[3, 4]).rows.view(), 120);
    assert!(conflicts(&[2], 105, false), "a basis older than the log");
    assert!(!conflicts(&[2], 110, false), "the log answers from its horizon");
    assert!(conflicts(&[4], 110, false));
}
