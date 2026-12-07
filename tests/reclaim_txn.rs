mod common;

use common::TempStore;
use orbitstripe::types::FaultPoint;
use orbitstripe::{OpenMode, ReclaimTxnState, Store};

fn seed_garbage(store: &mut Store) {
    for index in 0..6 {
        store.put(&format!("k{index}"), &vec![index as u8; 300], &format!("seed-{index}")).unwrap();
    }
    for index in 0..4 {
        store.put(&format!("k{index}"), &vec![9u8; 300], &format!("update-{index}")).unwrap();
    }
}

#[test]
fn phased_transaction_publishes_all_mappings_in_one_epoch() {
    let temp = TempStore::new("txn-phases");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();
    let epoch_before = store.status().mutation_epoch;

    let begun = store.reclaim_begin().unwrap();
    assert_eq!(begun.state, ReclaimTxnState::Moving);
    assert_eq!(begun.moves_recorded, 0);
    // During the move phase every key still reads its old extent.
    let moving = store.reclaim_continue(FaultPoint::None).unwrap();
    assert_eq!(moving.state, ReclaimTxnState::Moving);
    assert!(moving.moves_recorded > 0);
    for (key, value) in &before {
        assert_eq!(store.get(key).unwrap(), *value, "moving phase changed the mapping of {key}");
    }
    // The transaction is queryable through the store status too.
    assert_eq!(store.status().reclaim.unwrap().state, ReclaimTxnState::Moving);

    let committed = store.reclaim_commit(FaultPoint::None).unwrap();
    assert_eq!(committed.state, ReclaimTxnState::Committed);
    let epoch_after_commit = store.status().mutation_epoch;
    assert_eq!(epoch_after_commit - epoch_before, 1, "the whole directory must switch inside one mutation epoch");

    let report = store.reclaim_finish_reset(FaultPoint::None).unwrap();
    assert!(report.reset_generation > 1);
    for (key, value) in &before {
        assert_eq!(store.get(key).unwrap(), *value);
    }
    assert!(store.reclaim_transaction().is_none());
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(reopened.reclaim_transaction().is_none());
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn second_reclaim_begin_is_rejected_while_transaction_active() {
    let temp = TempStore::new("txn-busy");
    let mut store = temp.create();
    seed_garbage(&mut store);
    store.reclaim_begin().unwrap();
    let err = store.reclaim_begin().unwrap_err();
    assert!(err.to_string().contains("reclaim transaction"), "got {err}");
    // Foreground writes are blocked too; readers still work.
    let write_err = store.put("new", b"x", "r-new").unwrap_err();
    assert!(write_err.to_string().contains("reclaim transaction"), "got {write_err}");
    assert!(store.get("k0").is_ok());
}

#[test]
fn aborted_transaction_keeps_old_mappings_and_classifies_orphans() {
    let temp = TempStore::new("txn-abort");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();

    store.reclaim_begin().unwrap();
    let moving = store.reclaim_continue(FaultPoint::None).unwrap();
    assert!(moving.moves_recorded > 0);
    let abort = store.reclaim_abort().unwrap();
    assert_eq!(abort.orphan_frames, moving.moves_recorded);
    assert!(abort.orphan_bytes > 0);
    let status = store.reclaim_transaction().unwrap();
    assert_eq!(status.state, ReclaimTxnState::Aborted);
    assert_eq!(status.orphan_frames, abort.orphan_frames);
    // No partial new mapping: every key still resolves through its old extent.
    for (key, value) in &before {
        assert_eq!(store.get(key).unwrap(), *value);
    }
    // A committed transaction cannot be reconstructed, and verify stays clean:
    // orphans are warnings with an explanation, not anonymous errors.
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    assert!(verify.reclaim_orphan_frames >= abort.orphan_frames);
    assert!(verify.issues.iter().any(|i| i.code == "RECLAIMABLE_ORPHAN"));
    // After abort, foreground writes resume.
    store.put("after-abort", b"v", "r-after").unwrap();

    store.reclaim_forget().unwrap();
    assert!(store.reclaim_transaction().is_none());
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert!(reopened.reclaim_transaction().is_none());
    assert_eq!(reopened.get("after-abort").unwrap(), b"v");
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
}

#[test]
fn interrupted_move_phase_reopens_into_moving_state_without_partial_mapping() {
    let temp = TempStore::new("txn-crash-moving");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();
    store.reclaim_begin().unwrap();
    let fault = store.reclaim_continue(FaultPoint::AfterRelocateOne).unwrap_err();
    assert!(fault.to_string().contains("fault injected"));
    let partial = store.reclaim_transaction().unwrap();
    assert_eq!(partial.state, ReclaimTxnState::Moving);
    let recorded_before = partial.moves_recorded;
    assert!(recorded_before >= 1);
    drop(store);

    // Reopen: the transaction state is queryable and the catalog has no partial map.
    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    let recovered = reopened.reclaim_transaction().unwrap();
    assert_eq!(recovered.state, ReclaimTxnState::Moving);
    assert_eq!(recovered.moves_recorded, recorded_before);
    assert!(reopened.recovery_report().recovered_reclaims >= 1);
    for (key, value) in &before {
        assert_eq!(reopened.get(key).unwrap(), *value);
    }
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);

    // Resume: already-copied frames are not duplicated.
    let resumed = reopened.reclaim_continue(FaultPoint::None).unwrap();
    let live_in_victim = reopened.status().usage.iter().find(|(z, _)| *z == recovered.victim).map(|(_, u)| u.live_segments).unwrap();
    assert_eq!(resumed.moves_recorded as u64, live_in_victim);
    reopened.reclaim_commit(FaultPoint::None).unwrap();
    reopened.reclaim_finish_reset(FaultPoint::None).unwrap();
    for (key, value) in &before {
        assert_eq!(reopened.get(key).unwrap(), *value);
    }
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn reopened_moving_transaction_can_be_aborted() {
    let temp = TempStore::new("txn-reopen-abort");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::AfterRelocateOne).unwrap_err();
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.reclaim_transaction().unwrap().state, ReclaimTxnState::Moving);
    let abort = reopened.reclaim_abort().unwrap();
    assert!(abort.orphan_frames >= 1);
    for (key, value) in &before {
        assert_eq!(reopened.get(key).unwrap(), *value);
    }
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    assert!(verify.reclaim_orphan_frames >= 1);
}

#[test]
fn crash_before_catalog_commit_survives_checkpoint_and_resumes() {
    let temp = TempStore::new("txn-checkpoint-moving");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::None).unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    // Fault right before the durable commit; no mapping may be published.
    let fault = store.reclaim_commit(FaultPoint::BeforeCatalogRelocateCommit).unwrap_err();
    assert!(fault.to_string().contains("fault injected"));
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    let status = reopened.reclaim_transaction().unwrap();
    assert_eq!(status.state, ReclaimTxnState::Moving);
    assert!(status.moves_recorded > 0);
    for (key, value) in &before {
        assert_eq!(reopened.get(key).unwrap(), *value);
    }
    reopened.reclaim_commit(FaultPoint::None).unwrap();
    reopened.reclaim_finish_reset(FaultPoint::None).unwrap();
    for (key, value) in &before {
        assert_eq!(reopened.get(key).unwrap(), *value);
    }
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn committed_phase_reopens_committed_and_reset_needs_zero_references() {
    let temp = TempStore::new("txn-committed-reopen");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::None).unwrap();
    store.reclaim_commit(FaultPoint::None).unwrap();
    drop(store);

    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    let status = reopened.reclaim_transaction().unwrap();
    assert_eq!(status.state, ReclaimTxnState::Committed);
    // New mappings are live; old extents remain only as dead bytes.
    for (key, value) in &before {
        assert_eq!(reopened.get(key).unwrap(), *value);
    }
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    let report = reopened.reclaim_finish_reset(FaultPoint::None).unwrap();
    assert!(report.reset_generation > 1);
    assert!(reopened.reclaim_transaction().is_none());
    drop(reopened);

    let mut read_only = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(read_only.verify().unwrap().ok());
}

#[test]
fn crash_before_victim_reset_reopens_committed_and_resets() {
    let temp = TempStore::new("txn-reset-fault");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::None).unwrap();
    store.reclaim_commit(FaultPoint::None).unwrap();
    let fault = store.reclaim_finish_reset(FaultPoint::BeforeVictimReset).unwrap_err();
    assert!(fault.to_string().contains("fault injected"));
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.reclaim_transaction().unwrap().state, ReclaimTxnState::Committed);
    let report = reopened.reclaim_finish_reset(FaultPoint::None).unwrap();
    assert!(report.reset_generation > 1);
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn committed_transaction_cannot_be_aborted() {
    let temp = TempStore::new("txn-abort-committed");
    let mut store = temp.create();
    seed_garbage(&mut store);
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::None).unwrap();
    store.reclaim_commit(FaultPoint::None).unwrap();
    let err = store.reclaim_abort().unwrap_err();
    assert!(err.to_string().contains("committed"), "got {err}");
    // The transaction still finishes normally.
    store.reclaim_finish_reset(FaultPoint::None).unwrap();
    assert!(store.verify().unwrap().ok());
}

#[test]
fn aborted_transaction_allows_a_fresh_reclaim_after_forget() {
    let temp = TempStore::new("txn-abort-then-reclaim");
    let mut store = temp.create();
    seed_garbage(&mut store);
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::AfterRelocateOne).unwrap_err();
    store.reclaim_abort().unwrap();
    let err = store.reclaim_begin().unwrap_err();
    assert!(err.to_string().contains("aborted"));
    store.reclaim_forget().unwrap();
    let report = store.reclaim().unwrap();
    assert!(report.segments_moved > 0);
    assert!(store.verify().unwrap().ok());
}

#[test]
fn foreground_writes_reject_when_reclaim_is_committed() {
    let temp = TempStore::new("txn-committed-writes");
    let mut store = temp.create();
    seed_garbage(&mut store);
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::None).unwrap();
    store.reclaim_commit(FaultPoint::None).unwrap();
    let err = store.put("intruder", b"x", "r-intruder").unwrap_err();
    assert!(err.to_string().contains("reclaim transaction"));
    store.reclaim_finish_reset(FaultPoint::None).unwrap();
    store.put("intruder", b"x", "r-intruder").unwrap();
}

#[test]
fn one_shot_reclaim_still_reports_transaction_phase_faults() {
    let temp = TempStore::new("txn-oneshot-fault");
    let mut store = temp.create();
    seed_garbage(&mut store);
    let before = store.get("k3").unwrap();
    let err = store.reclaim_with_fault(FaultPoint::BeforeCatalogRelocateCommit).unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    // The failed one-shot call leaves a queryable moving transaction behind.
    assert_eq!(store.reclaim_transaction().unwrap().state, ReclaimTxnState::Moving);
    assert_eq!(store.get("k3").unwrap(), before);
    // It can be driven to completion through the phased API.
    store.reclaim_continue(FaultPoint::None).unwrap();
    store.reclaim_commit(FaultPoint::None).unwrap();
    store.reclaim_finish_reset(FaultPoint::None).unwrap();
    assert_eq!(store.get("k3").unwrap(), before);
    assert!(store.verify().unwrap().ok());
}

#[test]
fn recovery_report_counts_reclaimable_orphans() {
    let temp = TempStore::new("txn-recovery-report");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::None).unwrap();
    let abort = store.reclaim_abort().unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);

    let reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    let report = reopened.recovery_report();
    assert!(report.recovered_reclaims >= 1);
    assert!(report.reclaimed_orphan_frames >= abort.orphan_frames);
    assert_eq!(reopened.reclaim_transaction().unwrap().state, ReclaimTxnState::Aborted);
}

#[test]
fn aborted_sequence_is_never_reused_across_reopen() {
    let temp = TempStore::new("txn-seq-gap");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    let begun = store.reclaim_begin().unwrap();
    let aborted_seq = begun.seq;
    store.reclaim_continue(FaultPoint::AfterRelocateOne).unwrap_err();
    store.reclaim_abort().unwrap();
    store.reclaim_forget().unwrap();
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    let fresh = reopened.reclaim_begin().unwrap();
    assert_ne!(fresh.seq, aborted_seq, "aborted sequence {aborted_seq} was reallocated");
    assert!(fresh.seq > aborted_seq);
    let report = reopened.reclaim().unwrap_err();
    // The begin above already owns a transaction; a one-shot run must not start a parallel one.
    assert!(report.to_string().contains("reclaim transaction"));
    reopened.reclaim_abort().unwrap();
    reopened.reclaim_forget().unwrap();
    let completed = reopened.reclaim().unwrap();
    assert_ne!(completed.seq, aborted_seq);
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
}

#[test]
fn forgotten_abort_orphans_remain_classified_from_journal_history() {
    let temp = TempStore::new("txn-history-orphans");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    store.reclaim_begin().unwrap();
    let moving = store.reclaim_continue(FaultPoint::None).unwrap();
    store.reclaim_abort().unwrap();
    store.reclaim_forget().unwrap();
    assert!(store.reclaim_transaction().is_none());
    // The transaction record is gone, but verify still explains the frames.
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    assert!(verify.reclaim_orphan_frames >= moving.moves_recorded);
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    assert!(verify.reclaim_orphan_frames >= moving.moves_recorded);
    assert!(reopened.recovery_report().reclaimed_orphan_frames >= moving.moves_recorded);
}

#[test]
fn reset_is_refused_while_any_reference_remains() {
    let temp = TempStore::new("txn-zero-ref");
    let mut store = temp.create();
    seed_garbage(&mut store);
    // A moving transaction cannot reset: its keys still reference the victim.
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::AfterRelocateOne).unwrap_err();
    let seq = store.reclaim_transaction().unwrap().seq;
    let err = store.reclaim_finish_reset(FaultPoint::None).unwrap_err();
    assert!(err.to_string().contains("not committed"), "got {err}");
    assert_eq!(seq, store.reclaim_transaction().unwrap().seq);
    // After abort the reset path is still unavailable through the transaction;
    // the catalog-level invariant independently rejects a referenced zone.
    store.reclaim_abort().unwrap();
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
}

#[test]
fn moving_transaction_reopens_and_can_drive_to_completion_after_checkpoint() {
    let temp = TempStore::new("txn-checkpoint-resume");
    let config = temp.config();
    let mut store = temp.create();
    seed_garbage(&mut store);
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();
    store.reclaim_begin().unwrap();
    store.reclaim_continue(FaultPoint::None).unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    let status = reopened.reclaim_transaction().unwrap();
    assert_eq!(status.state, ReclaimTxnState::Moving);
    assert!(status.moves_recorded > 0);
    // Repeated continue is idempotent: no duplicate moves.
    let again = reopened.reclaim_continue(FaultPoint::None).unwrap();
    assert_eq!(again.moves_recorded, status.moves_recorded);
    reopened.reclaim_commit(FaultPoint::None).unwrap();
    reopened.reclaim_finish_reset(FaultPoint::None).unwrap();
    for (key, value) in &before { assert_eq!(reopened.get(key).unwrap(), *value); }
    assert!(reopened.verify().unwrap().ok());
}
