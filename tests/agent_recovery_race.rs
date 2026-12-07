//! Recovery ordering for conditional-version races.
//!
//! These tests craft the durable artifacts of two contenders that were launched
//! from the same logical version.  Physical frame placement is deliberately
//! reversed relative to journal arbitration order; reopening must restore the
//! transaction that actually won the conditional commit.

mod common;

use common::TempStore;
use orbitstripe::device::ZonedDevice;
use orbitstripe::recovery::{Journal, JournalRecord};
use orbitstripe::types::{FaultPoint, Frame, FrameKind};
use orbitstripe::{OpenMode, Store};

fn contender_frame(seq: u64, value: &[u8], request_id: &str) -> Frame {
    // Both contenders base on key `k` at version 1, so both target version 2.
    Frame {
        kind: FrameKind::Data,
        commit_seq: seq,
        version: 2,
        key: "k".to_string(),
        value: value.to_vec(),
        request_id: request_id.to_string(),
    }
}

/// Build a store with `k` at version 1, then append two same-version contender
/// frames directly to the device.  `physical_first` is appended at the lower
/// offset; `physical_second` at the higher offset.  Journal records are added
/// by the caller to express the arbitration outcome.
fn build_race_store(label: &str) -> (TempStore, orbitstripe::StoreConfig, (orbitstripe::types::Extent, orbitstripe::types::Extent)) {
    let temp = TempStore::new(label);
    let config = temp.config();
    {
        let mut store = temp.create();
        store.put("k", b"base", "r-base").unwrap();
    }
    let root = temp.root.clone();
    let mut device = ZonedDevice::open(&root, false).unwrap();
    // Physical order is deliberately opposite to commit/arbitration order:
    // the seq-3 loser frame lands at offset 512 first, the seq-2 winner frame
    // at offset 1024 second.
    let loser = device.append(0, &contender_frame(3, b"LOSER-VALUE", "r-lose"), FaultPoint::None).unwrap().extent;
    let winner = device.append(0, &contender_frame(2, b"WINNER-VALUE", "r-win"), FaultPoint::None).unwrap().extent;
    drop(device);
    (temp, config, (winner, loser))
}

fn append_journal(root: &std::path::Path, records: Vec<JournalRecord>) {
    let mut journal = Journal::open(root, false).unwrap();
    for record in &records {
        journal.append(record).unwrap();
    }
    drop(journal);
}

#[test]
fn loser_frame_without_commit_is_not_restored_after_reopen() {
    let (temp, config, (winner_extent, _loser_extent)) = build_race_store("recovery-order-prepare-only");
    let root = temp.root.clone();
    // The winner has prepare + commit naming its exact (physically later) extent;
    // the loser has only a prepare (its conditional check lost before commit).
    append_journal(
        &root,
        vec![
            JournalRecord::Prepare { seq: 2, kind: FrameKind::Data, key: "k".into(), version: 2, request_id: "r-win".into() },
            JournalRecord::Commit { seq: 2, extent: winner_extent.clone() },
            JournalRecord::Prepare { seq: 3, kind: FrameKind::Data, key: "k".into(), version: 2, request_id: "r-lose".into() },
        ],
    );

    let mut reopened = Store::open(&root, config, OpenMode::ReadWrite).expect("recovery must succeed with race artifacts");
    assert_eq!(reopened.get("k").unwrap(), b"WINNER-VALUE");
    assert_eq!(reopened.version("k"), 2);
    assert!(reopened.recovery_report().ignored_prepares >= 1);

    // The winning request is durably idempotent after reopen.
    let retry = reopened.put_if_version("k", b"WINNER-VALUE", "r-win", 1).unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.commit_seq, 2);
    assert_eq!(retry.extent.as_ref(), Some(&winner_extent));

    // The loser request never became an outcome.
    let fresh = reopened.put_if_version("k", b"newer", "r-lose", 2).unwrap();
    assert!(!fresh.duplicate);
    assert_eq!(fresh.version, 3);
}

#[test]
fn double_durable_same_version_commit_resolves_to_journal_winner() {
    let (temp, config, (winner_extent, loser_extent)) = build_race_store("recovery-order-double-commit");
    let root = temp.root.clone();
    // Both contenders reached the commit log (an optimistic interleaving).
    // Journal/arbitration order is seq 2 (the actual winner) then seq 3; the
    // physical frames are laid out in the reverse order.
    append_journal(
        &root,
        vec![
            JournalRecord::Prepare { seq: 2, kind: FrameKind::Data, key: "k".into(), version: 2, request_id: "r-win".into() },
            JournalRecord::Commit { seq: 2, extent: winner_extent.clone() },
            JournalRecord::Prepare { seq: 3, kind: FrameKind::Data, key: "k".into(), version: 2, request_id: "r-lose".into() },
            JournalRecord::Commit { seq: 3, extent: loser_extent.clone() },
        ],
    );

    let mut reopened = Store::open(&root, config, OpenMode::ReadWrite).expect("same-version race must resolve, not fail recovery");
    // The first journal-committed conditional winner is restored even though
    // the loser's frame sits at the lower physical offset.
    assert_eq!(reopened.get("k").unwrap(), b"WINNER-VALUE");
    assert_eq!(reopened.version("k"), 2);
    assert_eq!(reopened.recovery_report().ignored_race_commits, 1);

    let retry = reopened.put_if_version("k", b"WINNER-VALUE", "r-win", 1).unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.extent.as_ref(), Some(&winner_extent));

    // The late contender's request was never registered as a committed outcome.
    assert!(!reopened.is_request_committed("r-lose"));
    assert!(reopened.is_request_committed("r-win"));
}

#[test]
fn product_race_then_reopen_verifies_clean() {
    let temp = TempStore::new("recovery-order-product-race");
    let config = temp.config();
    let mut store = temp.create();
    store.put("k", b"base", "r-base").unwrap();
    let winner = store.put_if_version("k", b"actual-winner", "r-win", 1).unwrap();
    let loser = store.put_if_version("k", b"actual-loser", "r-lose", 1);
    assert!(matches!(loser, Err(orbitstripe::Error::VersionConflict { .. })));
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.get("k").unwrap(), b"actual-winner");
    assert_eq!(reopened.version("k"), 2);
    let report = reopened.verify().unwrap();
    assert!(report.ok(), "issues: {:?}", report.issues);

    // Repeating the winning request after reopen returns the original receipt.
    let retry = reopened.put_if_version("k", b"actual-winner", "r-win", 1).unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.commit_seq, winner.commit_seq);
    assert_eq!(retry.extent, winner.extent);
}
