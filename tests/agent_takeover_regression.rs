mod common;

use common::TempStore;
use orbitstripe::device::ZonedDevice;
use orbitstripe::types::{FaultPoint, ScannedFrame};
use orbitstripe::{OpenMode, Store};
use std::path::Path;

/// Open the device independently and return the complete frame carrying the
/// given request id.  This is the same authority the scanner/verifier uses.
fn scanned_frame_for(root: &Path, request_id: &str) -> ScannedFrame {
    let mut device = ZonedDevice::open(root, true).unwrap();
    let scans = device.scan_all(true).unwrap();
    scans
        .into_iter()
        .flat_map(|scan| scan.frames)
        .find(|frame| frame.frame.request_id == request_id)
        .expect("durable frame for the pending request")
}

fn journal_lines(root: &Path, prefix: &str) -> usize {
    let journal = std::fs::read_to_string(root.join("journal.log")).unwrap();
    journal.lines().filter(|line| line.starts_with(prefix)).count()
}

#[test]
fn matching_retry_in_same_process_takes_over_original_frame() {
    let temp = TempStore::new("takeover-inproc");
    let config = temp.config();
    let mut store = temp.create();

    let fault = store
        .put_with_fault("tenant/a", b"hello", "req-1", FaultPoint::BeforeJournalCommit)
        .unwrap_err();
    assert!(fault.to_string().contains("fault injected"));

    // The stranded frame is fully durable and already covered by the zone
    // write pointer (zone report was persisted before the commit gap).
    let stranded = scanned_frame_for(&temp.root, "req-1");
    assert_eq!(stranded.frame.key, "tenant/a");
    assert_eq!(stranded.frame.value, b"hello");
    assert_eq!(stranded.frame.version, 1);
    assert_eq!(stranded.frame.commit_seq, 1);
    assert_eq!(stranded.extent.zone, 0);
    assert_eq!(stranded.extent.offset, 0);
    let write_pointer_before = store.status().zones[0].write_pointer;
    assert_eq!(write_pointer_before, stranded.extent.end().unwrap());

    // The retry with identical key/value/request/version adopts the frame.
    let receipt = store.put("tenant/a", b"hello", "req-1").unwrap();
    assert!(receipt.duplicate, "takeover of a retry must be reported as a duplicate");
    assert_eq!(receipt.key, "tenant/a");
    assert_eq!(receipt.version, 1);
    assert_eq!(receipt.commit_seq, 1);
    assert_eq!(receipt.extent, Some(stranded.extent.clone()), "the original extent must be reused");

    // No second frame was appended: the frontier and the catalog accounting
    // each count the single frame exactly once.
    let status = store.status();
    assert_eq!(status.zones[0].write_pointer, write_pointer_before);
    assert_eq!(status.physical_bytes, stranded.extent.physical_len);
    assert_eq!(status.dead_bytes, 0);
    let usage0 = status.usage.iter().find(|(zone, _)| *zone == 0).unwrap().1.clone();
    assert_eq!(usage0.frame_count, 1);
    assert_eq!(usage0.physical_bytes, stranded.extent.physical_len);
    assert_eq!(usage0.live_bytes, stranded.extent.physical_len);
    assert_eq!(usage0.live_segments, 1);

    assert_eq!(store.get("tenant/a").unwrap(), b"hello");
    let report = store.verify().unwrap();
    assert!(report.ok(), "verify issues: {:?}", report.issues);
    assert_eq!(report.frames_scanned, 1);
    assert_eq!(report.live_records_checked, 1);
    assert_eq!(report.orphan_frames, 0);

    // Exactly one prepare (from the failed attempt) and one commit (filled in
    // by the takeover); the retry must not duplicate the prepare.
    assert_eq!(journal_lines(&temp.root, "prepare|"), 1);
    assert_eq!(journal_lines(&temp.root, "commit|"), 1);

    // Reopen with no checkpoint: the single commit replays exactly once and
    // the pending prepare is gone.
    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.get("tenant/a").unwrap(), b"hello");
    let recovery = reopened.recovery_report();
    assert_eq!(recovery.replayed_commits, 1);
    assert_eq!(recovery.ignored_prepares, 0);
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn mismatched_retry_is_rejected_and_does_not_publish_orphan() {
    let temp = TempStore::new("takeover-mismatch");
    let mut store = temp.create();

    store
        .put_with_fault("alpha", b"one", "req-1", FaultPoint::BeforeJournalCommit)
        .unwrap_err();
    let wp_after_fault = store.status().zones[0].write_pointer;

    // Same request id and key but a different value digest -> hard reject.
    let err = store.put("alpha", b"two", "req-1").unwrap_err();
    let message = err.to_string();
    assert!(message.contains("already used for another operation"), "message={message}");
    assert!(message.contains("value digest"), "message={message}");

    // Same request id and value but a different key -> hard reject.
    let err = store.put("beta", b"one", "req-1").unwrap_err();
    assert!(err.to_string().contains("key mismatch"), "message={err}");

    // Deleting a key that has no committed catalog record is a normal
    // SegmentNotFound guard and must not touch the pending data write.
    let err = store.delete("alpha", "req-1").unwrap_err();
    assert!(matches!(err, orbitstripe::Error::SegmentNotFound(_)), "message={err}");

    // Rejections mutate nothing: frontier unchanged and the key is still not
    // published in the catalog.
    assert_eq!(store.status().zones[0].write_pointer, wp_after_fault);
    assert!(store.get("alpha").is_err());
    assert_eq!(journal_lines(&temp.root, "commit|"), 0);

    // The exact original retry still takes over and yields a clean store.
    let receipt = store.put("alpha", b"one", "req-1").unwrap();
    assert!(receipt.duplicate);
    assert_eq!(receipt.extent.as_ref().unwrap().offset, 0);
    assert_eq!(store.get("alpha").unwrap(), b"one");
    assert!(store.verify().unwrap().ok());
}

#[test]
fn mismatch_after_restart_is_rejected_before_matching_takeover() {
    let temp = TempStore::new("takeover-mismatch-restart");
    let config = temp.config();
    {
        let mut store = temp.create();
        store
            .put_with_fault("alpha", b"one", "req-1", FaultPoint::BeforeJournalCommit)
            .unwrap_err();
    }

    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    assert!(reopened.recovery_report().ignored_prepares >= 1);
    let wp = reopened.status().zones[0].write_pointer;

    // Wrong value digest against the stranded frame.
    let err = reopened.put("alpha", b"two", "req-1").unwrap_err();
    assert!(err.to_string().contains("value digest"), "message={err}");
    // Wrong key against the stranded prepare/frame.
    let err = reopened.put("other", b"one", "req-1").unwrap_err();
    assert!(err.to_string().contains("key mismatch"), "message={err}");
    // Nothing was written or committed by the rejected retries.
    assert_eq!(reopened.status().zones[0].write_pointer, wp);
    assert!(reopened.get("alpha").is_err());
    assert_eq!(journal_lines(&temp.root, "commit|"), 0);

    // The matching retry takes over the original frame after restart.
    let receipt = reopened.put("alpha", b"one", "req-1").unwrap();
    assert!(receipt.duplicate);
    assert_eq!(receipt.extent.as_ref().unwrap().zone, 0);
    assert_eq!(receipt.extent.as_ref().unwrap().offset, 0);
    assert_eq!(reopened.get("alpha").unwrap(), b"one");
    assert!(reopened.verify().unwrap().ok());

    drop(reopened);
    let mut final_open = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert_eq!(final_open.get("alpha").unwrap(), b"one");
    assert!(final_open.verify().unwrap().ok());
}

#[test]
fn retry_after_reopen_adopts_frame_then_checkpoint_counts_once() {
    let temp = TempStore::new("takeover-reopen");
    let config = temp.config();

    // Crash-style boundary: the fault process exits after the injected error.
    {
        let mut store = temp.create();
        store
            .put_with_fault("key/value", b"payload-bytes", "req-pending", FaultPoint::BeforeJournalCommit)
            .unwrap_err();
    }

    // A fresh open runs recovery: the prepare is unresolved and the frame is
    // an orphan to the catalog.
    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    assert!(reopened.recovery_report().ignored_prepares >= 1);
    assert!(reopened.get("key/value").is_err());

    // Capture the original extent through the independent scanner.
    let stranded = scanned_frame_for(&temp.root, "req-pending");
    assert_eq!(stranded.frame.value, b"payload-bytes");

    // The retried request takes over the exact frame discovered after reopen.
    let receipt = reopened.put("key/value", b"payload-bytes", "req-pending").unwrap();
    assert!(receipt.duplicate);
    assert_eq!(receipt.extent, Some(stranded.extent.clone()));
    assert_eq!(reopened.status().zones[0].write_pointer, stranded.extent.end().unwrap());

    // Checkpoint persists the single outcome and single accounting entry.
    reopened.checkpoint(FaultPoint::None).unwrap();
    drop(reopened);

    let mut checkpointed = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert_eq!(checkpointed.get("key/value").unwrap(), b"payload-bytes");
    let status = checkpointed.status();
    let usage0 = status.usage.iter().find(|(zone, _)| *zone == 0).unwrap().1.clone();
    assert_eq!(usage0.frame_count, 1);
    assert_eq!(usage0.physical_bytes, stranded.extent.physical_len);
    assert_eq!(status.last_commit_seq, 1);
    assert!(checkpointed.verify().unwrap().ok());
}

#[test]
fn prepare_only_fault_still_allows_same_request_fresh_append() {
    let temp = TempStore::new("takeover-prepare-only");
    let mut store = temp.create();
    store
        .put_with_fault("lost", b"never", "r-lost", FaultPoint::AfterJournalPrepare)
        .unwrap_err();
    // No frame exists for the prepare, so the identical retry performs a fresh
    // append at the unchanged frontier instead of failing or duplicating space.
    let receipt = store.put("lost", b"never", "r-lost").unwrap();
    assert!(!receipt.duplicate);
    assert_eq!(receipt.version, 1);
    assert_eq!(receipt.extent.as_ref().unwrap().offset, 0);
    assert_eq!(store.get("lost").unwrap(), b"never");
    assert!(store.verify().unwrap().ok());
}

#[test]
fn delete_takeover_publishes_tombstone_exactly_once() {
    let temp = TempStore::new("takeover-delete");
    let config = temp.config();
    let mut store = temp.create();

    store.put("del-key", b"alive", "put-1").unwrap();
    store
        .delete_with_fault("del-key", "del-2", FaultPoint::BeforeJournalCommit)
        .unwrap_err();

    // Catalog still shows the pre-delete value while the tombstone frame is
    // already durable.
    assert_eq!(store.get("del-key").unwrap(), b"alive");
    let tombstone = scanned_frame_for(&temp.root, "del-2");
    assert_eq!(tombstone.frame.kind, orbitstripe::types::FrameKind::Tombstone);
    assert_eq!(tombstone.frame.version, 2);

    // Reusing the delete request id for a data write (even with an empty
    // value so the digest coordinate matches) must be rejected on kind.
    let wp_before_kind_reject = store.status().zones[0].write_pointer;
    let err = store.put("del-key", b"", "del-2").unwrap_err();
    assert!(err.to_string().contains("operation kind"), "message={err}");
    assert_eq!(store.status().zones[0].write_pointer, wp_before_kind_reject);

    let receipt = store.delete("del-key", "del-2").unwrap();
    assert!(receipt.duplicate);
    assert_eq!(receipt.version, 2);
    assert_eq!(receipt.commit_seq, 2);
    assert!(receipt.extent.is_none());
    assert!(store.get("del-key").is_err());

    // The committed tombstone is accounted once and verification stays clean
    // (tombstone/orphan frames are expected; accounting still matches).
    let report = store.verify().unwrap();
    assert!(report.ok(), "verify issues: {:?}", report.issues);
    assert_eq!(journal_lines(&temp.root, "prepare|"), 2);
    assert_eq!(journal_lines(&temp.root, "commit|"), 2);

    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert!(reopened.get("del-key").is_err());
    assert_eq!(reopened.status().deleted_segments, 1);
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn takeover_then_checkpoint_reopen_and_reclaim_count_each_frame_once() {
    let temp = TempStore::new("takeover-reclaim-chain");
    let config = temp.config();

    // First seed write is stranded at the commit gap and taken over by retry.
    let mut store = temp.create();
    store
        .put_with_fault("k0", &vec![0u8; 300], "seed-0", FaultPoint::BeforeJournalCommit)
        .unwrap_err();
    let takeover = store.put("k0", &vec![0u8; 300], "seed-0").unwrap();
    assert!(takeover.duplicate);
    assert_eq!(takeover.extent.as_ref().unwrap().offset, 0);
    assert!(store.verify().unwrap().ok());
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);

    // Reopen from the checkpoint carrying the single taken-over frame, then
    // build the same garbage-heavy zone layout as the baseline reclaim test.
    let mut store = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    assert_eq!(store.get("k0").unwrap(), vec![0u8; 300]);
    for index in 1..6 {
        store.put(&format!("k{index}"), &vec![index as u8; 300], &format!("seed-{index}")).unwrap();
    }
    for index in 0..4 {
        store.put(&format!("k{index}"), &vec![9u8; 300], &format!("update-{index}")).unwrap();
    }
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();

    let report = store.reclaim().unwrap();
    // Zone 0 holds eight 512-byte frames; its four live records move once.
    assert_eq!(report.victim, 0);
    assert_eq!(report.segments_moved, 4, "each live extent must be relocated exactly once");
    assert_eq!(report.physical_bytes_written, 4 * 512, "relocation writes each moved frame once");
    assert_eq!(report.reset_generation, 2);
    for (key, value) in &before {
        assert_eq!(&store.get(key).unwrap(), value, "key {key} changed across reclaim");
    }
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "verify issues after reclaim: {:?}", verify.issues);

    // Catalog accounting after the reset settles to the destination zone only:
    // two updated frames plus four relocated frames = six frames / 3072 bytes.
    let status = store.status();
    assert_eq!(status.physical_bytes, 6 * 512);
    let usage0 = status.usage.iter().find(|(zone, _)| *zone == 0).unwrap().1.clone();
    assert_eq!(usage0.frame_count, 0);
    assert_eq!(usage0.physical_bytes, 0);
    let usage1 = status.usage.iter().find(|(zone, _)| *zone == 1).unwrap().1.clone();
    assert_eq!(usage1.frame_count, 6);
    assert_eq!(usage1.physical_bytes, 6 * 512);
    assert_eq!(usage1.live_bytes, 6 * 512);

    // Reopen from the journal (no extra checkpoint) and verify both authorities
    // agree; the takeover commit is an ordinary single replay.
    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(reopened.verify().unwrap().ok());
    for (key, value) in before {
        assert_eq!(&reopened.get(&key).unwrap(), &value);
    }
}
