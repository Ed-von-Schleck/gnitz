use super::*;
use crate::test_support::{await_reply, encode_frame, kv_rows, named_record, reply_ctrl, session_pair};
use gnitz_wire::repl::{Piece, ReplPoll};
use gnitz_wire::{ControlHeader, WireStatus};

fn piece(target: u64, position: u64, group: u32, zone_end: bool) -> ControlHeader {
    Piece { target, position, group, zone_end }.header()
}

fn poll() -> ReplPoll {
    ReplPoll {
        history: 1,
        after: 0,
        wait_ms: 0,
        budget: 1 << 20,
    }
}

/// Two zones: the first with one member split over two frames and a second
/// member without rows, the second with one member.
#[test]
fn a_poll_answer_decodes_into_zones_and_members() {
    let (mut s, peer) = session_pair();
    let sent = s.submit_repl_poll(&poll());
    let rows = kv_rows(&[(1, 10, 1), (2, 20, 1)]);
    let more = kv_rows(&[(3, 30, -1)]);
    let record = named_record(rows.schema());
    peer.send(&encode_frame(piece(40, 100, 0, false), &record, Some(&rows)));
    peer.send(&encode_frame(piece(40, 100, 0, false), &record, Some(&more)));
    peer.send(&encode_frame(piece(41, 100, 1, true), &record, None));
    peer.send(&encode_frame(piece(40, 200, 0, true), &record, Some(&rows)));
    peer.send(&reply_ctrl(0, 300));
    let reply = await_reply(&mut s, sent).unwrap();
    assert_eq!(reply.reached, 300);
    assert_eq!(reply.zones.len(), 2);
    let first = &reply.zones[0];
    assert_eq!(first.position, 100);
    // The second member carries no rows, so the zone holds the first alone,
    // its two frames' rows in one batch.
    assert_eq!(first.groups.len(), 1);
    assert_eq!((first.groups[0].target, first.groups[0].rows.len()), (40, 3));
    assert_eq!((reply.zones[1].position, reply.zones[1].groups.len()), (200, 1));
}

#[test]
fn a_zone_left_open_is_a_protocol_error() {
    let (mut s, peer) = session_pair();
    let sent = s.submit_repl_poll(&poll());
    let rows = kv_rows(&[(1, 10, 1)]);
    peer.send(&encode_frame(
        piece(40, 100, 0, false),
        &named_record(rows.schema()),
        Some(&rows),
    ));
    peer.send(&reply_ctrl(0, 300));
    assert!(matches!(
        await_reply(&mut s, sent),
        Err(ClientError::ConnectionLost(_) | ClientError::Protocol(_))
    ));
}

#[test]
fn an_expired_position_is_refused_with_its_status() {
    let (mut s, peer) = session_pair();
    let sent = s.submit_repl_poll(&poll());
    peer.send(&encode_frame(
        ControlHeader::fault(0, WireStatus::ReplExpired),
        b"gone",
        None,
    ));
    match await_reply(&mut s, sent) {
        Err(ClientError::Refused(f)) => assert_eq!(f.status, WireStatus::ReplExpired),
        other => panic!("expected the refusal, got {other:?}"),
    }
}
