use super::*;
use crate::runtime::sal::fixtures::test_log;
use crate::runtime::sal::{CommittedTail, epoch_word};

fn lineage() -> Lineage {
    Lineage {
        target: "tls://db1.example.com:7543".into(),
        history: 0x1234_5678_9abc_def1,
        cut: epoch_word(3, 64),
        base: epoch_word(5, 0),
        through: epoch_word(4, 128),
        promoted: false,
        replay_limit: Some(epoch_word(5, 4096)),
    }
}

#[test]
fn a_lineage_reads_back_as_written_and_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    assert_eq!(Lineage::read(path).unwrap(), None);
    for written in [
        lineage(),
        Lineage {
            promoted: true,
            replay_limit: None,
            ..lineage()
        },
    ] {
        written.write(path).unwrap();
        assert_eq!(Lineage::read(path).unwrap(), Some(written));
    }
    Lineage::remove(path).unwrap();
    assert_eq!(Lineage::read(path).unwrap(), None);
    Lineage::remove(path).unwrap();
}

#[test]
fn a_torn_lineage_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    lineage().write(path).unwrap();
    let file = Lineage::path(path);
    let mut bytes = std::fs::read(&file).unwrap();
    bytes.truncate(bytes.len() - 1);
    std::fs::write(&file, &bytes).unwrap();
    assert!(Lineage::read(path).is_err());
}

/// A follower rolls back to the last zone whose origin is at or below the
/// fork, keeping every zone up to its lineage's base; one whose stores hold
/// past the fork cannot, whether its `through` says so or the fold mark.
#[test]
fn a_follower_rolls_back_to_its_last_zone_at_or_below_the_fork() {
    let w = test_log(1 << 20, 2, 1);
    let bootstrap = w.zone(&[16]).0;
    let base = w.position();
    let ten = w.replicated_zone(&[17], 10);
    let twenty = w.replicated_zone(&[18], 20);
    w.replicated_zone(&[19], 30);
    let tail = CommittedTail::read(*w.log()).unwrap();
    let followed = Lineage { base, through: 5, ..lineage() };
    for (fork, limit) in [(25, twenty), (20, twenty), (10, ten), (5, bootstrap)] {
        assert_eq!(
            rollback_limit(&tail, Some(&followed), 0, fork),
            Some(limit),
            "fork {fork}"
        );
    }
    let folded = Lineage { through: 15, ..followed.clone() };
    assert_eq!(rollback_limit(&tail, Some(&folded), 0, 10), None);
    // The system stores flushed past the limit: a zone there is in a store.
    assert_eq!(rollback_limit(&tail, Some(&followed), twenty, 10), None);
    assert_eq!(rollback_limit(&tail, Some(&followed), ten, 10), Some(ten));
}

/// A server known by its own history rolls back to the fork only where no
/// store may hold a zone past it.
#[test]
fn a_primary_rolls_back_to_the_fork_while_no_store_holds_past_it() {
    let w = test_log(1 << 20, 2, 1);
    let first = w.zone(&[17]).0;
    let second = w.zone(&[18]).0;
    let tail = CommittedTail::read(*w.log()).unwrap();
    assert_eq!(rollback_limit(&tail, None, 0, first), Some(first));
    assert_eq!(rollback_limit(&tail, None, first, first), Some(first));
    assert_eq!(rollback_limit(&tail, None, second, first), None);
    // A fork before the tail drops all of it, while nothing past it is folded.
    let before = tail.start() - 8;
    assert_eq!(rollback_limit(&tail, None, before, before), Some(tail.start()));
}

/// The fold mark is the floor the system stores were last flushed at.
#[test]
fn the_fold_mark_is_the_system_stores_floor() {
    let (dir, mut catalog) = crate::test_support::empty_catalog(1);
    let path = dir.path().to_str().unwrap();
    assert_eq!(folded(path).unwrap(), 0);
    let zone = epoch_word(3, 4096);
    catalog.flush_all_system_tables(zone).unwrap();
    assert_eq!(folded(path).unwrap(), zone);
}
