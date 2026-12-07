mod common;

use common::TempStore;
use orbitstripe::device::ZonedDevice;
use orbitstripe::error::Error;
use orbitstripe::recovery::{Journal, JournalRecord};
use orbitstripe::types::{AppendReceipt, Extent, FaultPoint, Frame, FrameKind, ScannedFrame};
use orbitstripe::verify::rebuild_records;
use orbitstripe::{OpenMode, Store};
use std::sync::{Arc, Mutex};

fn version_conflict(err: &Error) -> bool {
    matches!(err, Error::VersionConflict { .. }) || err.to_string().contains("version conflict")
}

#[test]
fn conditional_put_commits_only_when_version_matches() {
    let temp = TempStore::new("cas-basic");
    let config = temp.config();
    let mut store = temp.create();

    let seed = store.put("alpha", b"base", "req-seed").unwrap();
    assert_eq!(seed.version, 1);
    assert_eq!(store.version("alpha"), 1);

    let win = store.put_if_version("alpha", b"winner", "req-win", 1).unwrap();
    assert_eq!(win.version, 2);
    assert_eq!(win.commit_seq, seed.commit_seq + 1);
    assert!(!win.duplicate);
    assert_eq!(store.get("alpha").unwrap(), b"winner");
    assert_eq!(store.version("alpha"), 2);

    // The same stale base version can no longer commit: the competing call loses.
    let lose = store.put_if_version("alpha", b"loser", "req-lose", 1);
    assert!(lose.is_err());
    assert!(version_conflict(lose.as_ref().unwrap_err()));
    assert_eq!(store.get("alpha").unwrap(), b"winner");
    assert_eq!(store.version("alpha"), 2);

    // The loser registered no request outcome: reusing its request id as a
    // brand-new unconditional write is a fresh commit, not a duplicate.
    let later = store.put("alpha", b"after", "req-lose").unwrap();
    assert!(!later.duplicate);
    assert_eq!(later.version, 3);
    assert_eq!(store.get("alpha").unwrap(), b"after");

    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.get("alpha").unwrap(), b"after");
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn expected_version_zero_means_key_must_be_absent() {
    let temp = TempStore::new("cas-zero");
    let mut store = temp.create();
    let first = store.put_if_version("new-key", b"one", "r0", 0).unwrap();
    assert_eq!(first.version, 1);
    let stale = store.put_if_version("new-key", b"two", "r1", 0);
    assert!(version_conflict(stale.as_ref().unwrap_err()));
    let exact = store.put_if_version("new-key", b"two", "r1b", 1).unwrap();
    assert_eq!(exact.version, 2);
    assert_eq!(store.get("new-key").unwrap(), b"two");
}

#[test]
fn repeated_winning_request_returns_original_receipt() {
    let temp = TempStore::new("cas-retry");
    let mut store = temp.create();
    store.put("alpha", b"base", "req-seed").unwrap();
    let original = store.put_if_version("alpha", b"chosen", "req-win", 1).unwrap();

    // Exact retry with the same expected version used by the winner.
    let retry = store.put_if_version("alpha", b"chosen", "req-win", 1).unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.version, original.version);
    assert_eq!(retry.commit_seq, original.commit_seq);
    assert_eq!(retry.extent, original.extent);

    // A retry whose caller no longer knows the current version still returns
    // the original outcome instead of a version conflict.
    let retry_stale_expectation = store.put_if_version("alpha", b"chosen", "req-win", 999).unwrap();
    assert!(retry_stale_expectation.duplicate);
    assert_eq!(retry_stale_expectation.extent, original.extent);
    assert_eq!(store.get("alpha").unwrap(), b"chosen");

    // Same request id reused for a different key/operation is rejected.
    let cross = store.put_if_version("beta", b"other", "req-win", 0);
    assert!(cross.is_err());
}

#[test]
fn conditional_delete_competes_but_keeps_versions_contiguous() {
    let temp = TempStore::new("cas-delete");
    let config = temp.config();
    let mut store = temp.create();
    store.put("alpha", b"base", "req-seed").unwrap();

    // A stale delete based on v0 (key exists at v1) loses.
    let stale_del = store.delete_if_version("alpha", "req-stale-del", 0);
    assert!(version_conflict(stale_del.as_ref().unwrap_err()));
    assert!(store.get("alpha").is_ok());

    // The conditioned delete wins at exactly v2.
    let deleted = store.delete_if_version("alpha", "req-del", 1).unwrap();
    assert_eq!(deleted.version, 2);
    assert!(deleted.extent.is_none());
    assert!(store.get("alpha").is_err());
    assert_eq!(store.version("alpha"), 2);

    // Any contender still based on v1 (put or delete) now loses: versions
    // cannot skip over the tombstone.
    let stale_put = store.put_if_version("alpha", b"resurrect", "req-r1", 1);
    assert!(version_conflict(stale_put.as_ref().unwrap_err()));
    let stale_del2 = store.delete_if_version("alpha", "req-del2", 1);
    assert!(version_conflict(stale_del2.as_ref().unwrap_err()));

    // A conditional write based on the tombstone version 2 creates v3.
    let reborn = store.put_if_version("alpha", b"reborn", "req-reborn", 2).unwrap();
    assert_eq!(reborn.version, 3);
    assert_eq!(store.get("alpha").unwrap(), b"reborn");

    // The winning delete request still replays its original tombstone outcome.
    let del_retry = store.delete_if_version("alpha", "req-del", 2);
    // The request outcome is the delete at v2; idempotent replay wins even
    // though expected=2 now corresponds to... current is 3.
    let retry = del_retry.unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.version, 2);
    assert!(retry.extent.is_none());

    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert_eq!(reopened.get("alpha").unwrap(), b"reborn");
    let report = reopened.verify().unwrap();
    assert!(report.ok(), "issues: {:?}", report.issues);
}

#[test]
fn threaded_same_version_race_has_exactly_one_winner() {
    let temp = TempStore::new("cas-threads");
    let config = temp.config();
    let mut store = temp.create();
    let seed = store.put("key", b"seed-value", "seed").unwrap();
    let base_version = seed.version;
    drop(store);

    let shared = Arc::new(Mutex::new(Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap()));
    let values = ["value-A", "value-B"];
    let handles: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(i, value)| {
            let shared = Arc::clone(&shared);
            let value = value.to_string();
            let request = format!("race-req-{i}");
            std::thread::spawn(move || {
                let mut store = shared.lock().unwrap();
                let result = store.put_if_version("key", value.as_bytes(), &request, base_version);
                (i, request, value, result)
            })
        })
        .collect();

    let mut oks = 0usize;
    let mut conflicted = 0usize;
    let mut winner: Option<(String, String, AppendReceipt)> = None;
    for handle in handles {
        let (i, request, value, result) = handle.join().unwrap();
        match result {
            Ok(receipt) => {
                oks += 1;
                assert_eq!(receipt.version, base_version + 1);
                assert!(!receipt.duplicate);
                assert!(winner.is_none(), "two conditional commits won the same version race");
                winner = Some((request, value, receipt));
                let _ = i;
            }
            Err(err) => {
                assert!(version_conflict(&err), "unexpected error: {err}");
                conflicted += 1;
            }
        }
    }
    assert_eq!(oks, 1, "exactly one conditional commit may win");
    assert_eq!(conflicted, 1);

    let (winner_request, winner_value, receipt) = winner.unwrap();
    {
        let mut store = shared.lock().unwrap();
        assert_eq!(store.get("key").unwrap(), winner_value.as_bytes());
        assert_eq!(store.version("key"), base_version + 1);
        // The winner request id replays to the same receipt.
        let retry = store
            .put_if_version("key", winner_value.as_bytes(), &winner_request, base_version)
            .unwrap();
        assert!(retry.duplicate);
        assert_eq!(retry.commit_seq, receipt.commit_seq);
        assert_eq!(retry.extent, receipt.extent);
    }

    drop(shared);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.get("key").unwrap(), winner_value.as_bytes());
    let report = reopened.verify().unwrap();
    assert!(report.ok(), "issues: {:?}", report.issues);
    // The loser's request id was never committed.
    let loser_request = if winner_request == "race-req-0" { "race-req-1" } else { "race-req-0" };
    let fresh = reopened.put("key", b"loser-only-later", loser_request).unwrap();
    assert!(!fresh.duplicate);
}

#[test]
fn conditional_api_works_through_aliases() {
    let temp = TempStore::new("cas-aliases");
    let mut store = temp.create();
    store.put("k", b"v0", "r0").unwrap();
    let a = store.put_conditional("k", b"v1", "r1", 1).unwrap();
    assert_eq!(a.version, 2);
    assert!(store.put_cas("k", b"v2", "r2", 1).is_err());
    let d = store.delete_conditional("k", "rd", 2).unwrap();
    assert_eq!(d.version, 3);
    assert!(store.delete_cas("k", "rd2", 2).is_err());
    let c = store.compare_and_put("k", b"v3", "r3", 3).unwrap();
    assert_eq!(c.version, 4);
    let p = store.put_with_expected_version("k", b"v4", "r4", 4).unwrap();
    assert_eq!(p.version, 5);
    assert_eq!(store.get("k").unwrap(), b"v4");
}

fn scanned(zone: u32, offset: u64, version: u64, seq: u64, key: &str, value: &[u8]) -> ScannedFrame {
    ScannedFrame {
        extent: Extent { zone, offset, physical_len: 512, logical_len: value.len() as u64, checksum: 0, generation: 1 },
        frame: Frame {
            kind: FrameKind::Data,
            commit_seq: seq,
            version,
            key: key.to_string(),
            value: value.to_vec(),
            request_id: format!("req-{seq}"),
        },
    }
}

#[test]
fn rebuild_selection_is_independent_of_physical_frame_order() {
    // Two same-version contenders for one key; physical offsets put the
    // higher-sequence candidate first.  Selection must follow the logical
    // ordering key (version, commit sequence), never scan/offset order.
    let phys_first = scanned(0, 0, 2, 9, "k", b"physically-earlier-high-seq");
    let phys_second = scanned(0, 512, 2, 3, "k", b"physically-later-low-seq");
    let reversed_slice = vec![phys_first.clone(), phys_second.clone()];
    let rebuilt = rebuild_records(&reversed_slice);
    assert_eq!(rebuilt["k"].commit_seq, 9);
    assert_eq!(rebuilt["k"].version, 2);
    assert_eq!(rebuilt["k"].extent.as_ref().unwrap().offset, 0);

    let forward_slice = vec![phys_second, phys_first];
    let rebuilt_forward = rebuild_records(&forward_slice);
    assert_eq!(rebuilt_forward["k"].commit_seq, 9);
}

#[test]
fn conditional_fault_after_prepare_leaves_nothing_readable() {
    let temp = TempStore::new("cas-fault-prepare");
    let config = temp.config();
    let mut store = temp.create();
    store.put("k", b"base", "r0").unwrap();
    let err = store
        .put_if_version_with_fault("k", b"doomed", "r-fault", 1, FaultPoint::AfterJournalPrepare)
        .unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    // The prepare is not a commit: the key stays at the seeded value/version.
    assert_eq!(store.get("k").unwrap(), b"base");
    assert_eq!(store.version("k"), 1);

    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.get("k").unwrap(), b"base");
    assert!(reopened.recovery_report().ignored_prepares >= 1);
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn workload_runner_supports_conditional_lines() {
    let temp = TempStore::new("cas-workload");
    let mut store = temp.create();
    let report = store.run_workload(
        "put w base w0\n\
         put-if-version w one w1 1\n\
         put-conditional w two w2 2\n\
         put-cas w three w3 3\n\
         delete-if-version w wd 4\n\
         checkpoint\n",
    ).unwrap();
    assert_eq!(report.operations, 6);
    assert_eq!(report.puts, 4);
    assert_eq!(report.deletes, 1);
    assert!(store.get("w").is_err());
    assert_eq!(store.version("w"), 5);
    assert!(store.verify().unwrap().ok());
}

#[test]
fn cli_supports_conditional_put_and_delete() {
    let temp = TempStore::new("cli-cas");
    let root = temp.root.clone();
    let bin = env!("CARGO_BIN_EXE_orbitstripe");

    let init = std::process::Command::new(bin).args(["init", root.to_str().unwrap(), "6", "4096", "512", "2"]).output().unwrap();
    assert!(init.status.success(), "init failed: {}", String::from_utf8_lossy(&init.stderr));

    let run_cli = |args: &[&str]| std::process::Command::new(bin).args(args).output().unwrap();
    let out = run_cli(&["put", root.to_str().unwrap(), "alpha", "base", "r0"]);
    assert!(out.status.success(), "seed put failed: {}", String::from_utf8_lossy(&out.stderr));

    let win = run_cli(&["put-if-version", root.to_str().unwrap(), "alpha", "winner", "r-win", "1"]);
    assert!(win.status.success(), "cas put failed: {}", String::from_utf8_lossy(&win.stderr));
    let stdout = String::from_utf8_lossy(&win.stdout);
    assert!(stdout.contains("version=2"), "receipt: {stdout}");

    let lose = run_cli(&["put-if-version", root.to_str().unwrap(), "alpha", "loser", "r-lose", "1"]);
    assert!(!lose.status.success());
    let stderr = String::from_utf8_lossy(&lose.stderr);
    assert!(stderr.contains("version conflict"), "stderr: {stderr}");

    let get = run_cli(&["get", root.to_str().unwrap(), "alpha"]);
    assert!(get.status.success());
    assert_eq!(String::from_utf8_lossy(&get.stdout).trim(), "winner");

    let del = run_cli(&["delete-if-version", root.to_str().unwrap(), "alpha", "r-del", "2"]);
    assert!(del.status.success(), "cas delete failed: {}", String::from_utf8_lossy(&del.stderr));
    let get_del = run_cli(&["get", root.to_str().unwrap(), "alpha"]);
    assert!(!get_del.status.success());

    let verify = run_cli(&["verify", root.to_str().unwrap()]);
    assert!(verify.status.success(), "verify failed: {}", String::from_utf8_lossy(&verify.stderr));
}

#[test]
fn repeated_race_waves_each_have_one_winner_and_chain_versions() {
    let temp = TempStore::new("cas-waves");
    let config = temp.config();
    let mut store = temp.create();
    store.put("wave-key", b"seed", "wave-seed").unwrap();
    drop(store);

    let shared = Arc::new(Mutex::new(Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap()));
    const WAVES: u64 = 8;
    const CONTENDERS: usize = 5;
    for wave in 0..WAVES {
        let base = shared.lock().unwrap().version("wave-key");
        assert_eq!(base, wave + 1, "wave {wave} must start from the contiguous version chain");
        let handles: Vec<_> = (0..CONTENDERS)
            .map(|i| {
                let shared = Arc::clone(&shared);
                let request = format!("wave-{wave}-req-{i}");
                let value = format!("wave-{wave}-winner-{i}");
                std::thread::spawn(move || {
                    let mut store = shared.lock().unwrap();
                    store.put_if_version("wave-key", value.as_bytes(), &request, base)
                })
            })
            .collect();
        let mut wins = 0;
        let mut conflicts = 0;
        for handle in handles {
            match handle.join().unwrap() {
                Ok(receipt) => {
                    wins += 1;
                    assert_eq!(receipt.version, base + 1);
                    assert!(!receipt.duplicate);
                }
                Err(err) => {
                    assert!(version_conflict(&err), "wave {wave} unexpected error: {err}");
                    conflicts += 1;
                }
            }
        }
        assert_eq!(wins, 1, "wave {wave}: exactly one winner");
        assert_eq!(conflicts, CONTENDERS - 1);
        assert_eq!(shared.lock().unwrap().version("wave-key"), base + 1);
    }

    drop(shared);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.version("wave-key"), WAVES + 1);
    let report = reopened.verify().unwrap();
    assert!(report.ok(), "issues: {:?}", report.issues);
}

#[test]
fn losing_conditional_call_leaves_no_journal_or_device_artifacts() {
    let temp = TempStore::new("cas-no-artifacts");
    let config = temp.config();
    let mut store = temp.create();
    store.put("k", b"base", "r-base").unwrap();
    let win = store.put_if_version("k", b"winner", "r-win", 1).unwrap();
    let err = store.put_if_version("k", b"loser", "r-lose", 1).unwrap_err();
    assert!(version_conflict(&err));
    assert_eq!(store.get("k").unwrap(), b"winner");
    drop(store);

    // Journal: no prepare (and therefore no commit) for the loser request.
    let journal = Journal::open(&temp.root, true).unwrap();
    let read = journal.records(false).unwrap();
    let loser_prepares: Vec<_> = read
        .records
        .iter()
        .filter_map(|record| match record {
            JournalRecord::Prepare { request_id, .. } if request_id == "r-lose" => Some(record),
            _ => None,
        })
        .collect();
    assert!(loser_prepares.is_empty(), "loser wrote a journal prepare: {loser_prepares:?}");
    let winner_commits = read.records.iter().filter(|r| r.seq() == win.commit_seq).count();
    assert_eq!(winner_commits, 2, "winner must have prepare+commit at seq {}", win.commit_seq);

    // Device: the loser value/request never reached a frame.
    let mut device = ZonedDevice::open(&temp.root, true).unwrap();
    let scans = device.scan_all(true).unwrap();
    let mut key_frames = Vec::new();
    for scan in &scans {
        for scanned in &scan.frames {
            if scanned.frame.key == "k" {
                key_frames.push((scanned.frame.version, scanned.frame.commit_seq, scanned.frame.request_id.clone(), scanned.frame.value.clone()));
            }
        }
    }
    assert_eq!(key_frames.len(), 2, "expected only seed and winner frames, got {key_frames:?}");
    assert!(key_frames.iter().all(|(_, _, req, _)| req != "r-lose"));
    assert!(key_frames.iter().any(|(v, seq, req, value)| *v == 2 && *seq == win.commit_seq && req == "r-win" && value == b"winner"));

    // Reopen restores the winner and verification is clean.
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert_eq!(reopened.get("k").unwrap(), b"winner");
    assert!(reopened.verify().unwrap().ok());
}
