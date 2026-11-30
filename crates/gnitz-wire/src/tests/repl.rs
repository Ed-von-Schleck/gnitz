use super::*;

#[test]
fn poll_round_trips() {
    let poll = ReplPoll {
        history: 7,
        after: (3 << 32) | 4096,
        wait_ms: 250,
        budget: 1 << 20,
    };
    assert_eq!(ReplPoll::decode(&poll.encode()).unwrap(), poll);
    assert!(ReplPoll::decode(&poll.encode()[..31]).is_err());
}

#[test]
fn piece_header_round_trips() {
    for zone_end in [false, true] {
        let piece = Piece {
            target: 42,
            position: (9 << 32) | 64,
            group: u32::MAX,
            zone_end,
        };
        let hdr = piece.header();
        assert!(hdr.flags.continuation);
        assert_eq!(Piece::read(&hdr).unwrap(), piece);
    }
}

#[test]
fn piece_refuses_unknown_bits() {
    let mut hdr = Piece {
        target: 1,
        position: 1,
        group: 0,
        zone_end: false,
    }
    .header();
    hdr.arg1 |= 1 << 9;
    assert!(Piece::read(&hdr).is_err());
}
