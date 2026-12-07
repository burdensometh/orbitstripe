mod common;

use common::TempStore;
use orbitstripe::degraded::{
    diagnose, repair_journal_tail, reconcile, Correspondence, KeyTrust, RequestKind,
    RequestVisibility,
};
use orbitstripe::recovery::JournalDamageKind;
use orbitstripe::types::FaultPoint;
use orbitstripe::{OpenMode, Store};
use std::fs;
use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::path::Path;
use std::process::Command;

fn append_bytes(root: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new().append(true).open(root.join("journal.log")).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

fn flip_device_byte(root: &Path, offset: u64) {
    use std::io::{Seek, SeekFrom};
    let mut file = OpenOptions::new().read(true).write(true).open(root.join("device.bin")).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[byte[0] ^ 0xff]).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn degraded_report_lists_boundary_affected_requests_and_trusted_keys_and_blocks_writes() {
    let temp = TempStore::new("degraded-report");
    let config = temp.config();
    let mut store = temp.create();
    store.put("cp-key", b"cp-value", "req-cp").unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    store.put("hidden-key", b"hidden-value", "req-hidden").unwrap();
    drop(store);

    // A torn, checksum-less journal fragment after the last durable record.
    append_bytes(&temp.root, b"prepare|999|1|1|dead");

    let report = diagnose(&temp.root).unwrap();
    assert!(report.degraded);
    assert!(report.ready_after_repair, "blockers: {:?}", report.blockers);
    assert!(report.blockers.is_empty());

    let boundary = report.boundary.clone().expect("boundary must be classified");
    assert_eq!(boundary.kind, JournalDamageKind::TruncatedLine);
    assert_eq!(boundary.line, 8, "magic + checkpoint0 + prepare/commit cp + checkpoint1 + prepare/commit hidden + fragment");
    assert_eq!(boundary.removed_bytes, 20);
    assert!(boundary.final_fragment);
    assert!(boundary.byte_offset + boundary.removed_bytes == boundary.file_len);
    assert!(boundary.fragment_preview.contains("prepare|999"));

    // The post-checkpoint committed request is enumerated and correlated.
    let hidden = report
        .affected_requests
        .iter()
        .find(|r| r.request_id.as_deref() == Some("req-hidden"))
        .expect("affected request req-hidden");
    assert_eq!(hidden.visibility, RequestVisibility::HiddenCommitted);
    assert_eq!(hidden.correspondence, Correspondence::Correlated);
    assert_eq!(hidden.key.as_deref(), Some("hidden-key"));
    assert!(hidden.committed);
    assert!(hidden.extent.is_some());

    // The damaged fragment itself is recorded as its own tail-fragment entry.
    assert!(report
        .affected_requests
        .iter()
        .any(|r| r.visibility == RequestVisibility::TailFragment && r.seq == 999));

    // The checkpoint key remains trusted and is the only trusted current key; the
    // post-checkpoint key is not part of the checkpoint view.
    let cp = report.trusted_keys.iter().find(|k| k.key == "cp-key").expect("trusted cp-key");
    assert_eq!(cp.trust, KeyTrust::VerifiedCurrent);
    assert!(report.trusted_keys.iter().all(|k| k.key != "hidden-key"));
    assert!(report.untrusted_keys.is_empty());
    assert_eq!(report.safe_keys(), vec!["cp-key"]);

    // Opening DegradedReadOnly serves the checkpoint snapshot only.
    let mut degraded = Store::open(&temp.root, config.clone(), OpenMode::DegradedReadOnly).unwrap();
    assert!(degraded.degraded_report().unwrap().boundary.is_some());
    assert_eq!(degraded.get("cp-key").unwrap(), b"cp-value");
    assert!(degraded.get("hidden-key").is_err(), "hidden post-checkpoint write must not be served");

    // Every mutating operation is rejected in degraded mode.
    let put_err = degraded.put("new", b"v", "req-new").unwrap_err().to_string();
    assert!(put_err.contains("degraded read-only"), "{put_err}");
    let delete_err = degraded.delete("cp-key", "req-del").unwrap_err().to_string();
    assert!(delete_err.contains("degraded read-only"), "{delete_err}");
    let checkpoint_err = degraded.checkpoint(FaultPoint::None).unwrap_err().to_string();
    assert!(checkpoint_err.contains("degraded read-only"), "{checkpoint_err}");
    let reclaim_err = degraded.reclaim().unwrap_err().to_string();
    assert!(reclaim_err.contains("degraded read-only"), "{reclaim_err}");
    let offline_err = degraded.mark_zone_offline(0).unwrap_err().to_string();
    assert!(offline_err.contains("degraded read-only"), "{offline_err}");
    drop(degraded);

    // ReadWrite open is refused while the boundary persists.
    let rw_err = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).err().unwrap().to_string();
    assert!(rw_err.contains("refusing ReadWrite"), "{rw_err}");
    assert!(rw_err.contains("DegradedReadOnly"), "{rw_err}");

    // Repair removes exactly the fragment and preserves the valid prefix + evidence.
    let outcome = repair_journal_tail(&temp.root).unwrap();
    assert!(outcome.applied);
    assert_eq!(outcome.removed_bytes, 20);
    assert!(temp.root.join("journal.damaged-tail").exists());
    let repaired = diagnose(&temp.root).unwrap();
    assert!(repaired.boundary.is_none());
    assert!(repaired.ready_after_repair);

    let reconciliation = reconcile(&temp.root, false).unwrap();
    assert!(reconciliation.ready_for_read_write, "blockers: {:?}", reconciliation.blockers);
    assert!(reconciliation.blockers.is_empty());

    // ReadWrite can now open; the hidden commit is replayed and new writes work.
    let mut rw = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(rw.get("cp-key").unwrap(), b"cp-value");
    assert_eq!(rw.get("hidden-key").unwrap(), b"hidden-value");
    rw.put("after-repair", b"recovered", "req-after").unwrap();
    assert_eq!(rw.get("after-repair").unwrap(), b"recovered");
    rw.checkpoint(FaultPoint::None).unwrap();
    drop(rw);

    // Reopen again in ReadOnly and verify the whole lineage.
    let mut ro = Store::open(&temp.root, temp.config(), OpenMode::ReadOnly).unwrap();
    assert_eq!(ro.get("hidden-key").unwrap(), b"hidden-value");
    assert!(ro.verify().unwrap().ok());
}

#[test]
fn checksum_bad_final_line_is_repaired_by_truncating_it() {
    let temp = TempStore::new("degraded-checksum");
    let config = temp.config();
    let mut store = temp.create();
    store.put("cp-a", b"a", "req-a").unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    store.put("post-b", b"b", "req-b").unwrap();
    drop(store);

    // Corrupt one nibble of the final commit record's checksum.
    let path = temp.root.join("journal.log");
    let bytes = fs::read(&path).unwrap();
    let mut lines: Vec<Vec<u8>> = bytes.split_inclusive(|b| *b == b'\n').map(|s| s.to_vec()).collect();
    let last = lines.last_mut().unwrap();
    let newline = last.pop().unwrap();
    let cut = last.iter().rposition(|b| *b == b'|').unwrap();
    let checksum = &mut last[cut + 1..];
    let flip = if checksum[0] == b'0' { b'1' } else { b'0' };
    checksum[0] = flip;
    last.push(newline);
    fs::write(&path, lines.concat()).unwrap();

    let report = diagnose(&temp.root).unwrap();
    let boundary = report.boundary.clone().unwrap();
    assert_eq!(boundary.kind, JournalDamageKind::ChecksumMismatch);
    assert!(boundary.final_fragment);
    assert!(report.repair_plan.repairable());

    let outcome = repair_journal_tail(&temp.root).unwrap();
    assert!(outcome.applied);
    let recon = reconcile(&temp.root, false).unwrap();
    assert!(recon.ready_for_read_write, "blockers: {:?}", recon.blockers);

    // The corrupted commit is gone; its prepare is an ignored in-flight record, so
    // the key is not resurrected. ReadWrite still opens safely.
    let mut rw = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(rw.get("cp-a").unwrap(), b"a");
    assert!(rw.get("post-b").is_err());
    // The request id can be reused for a fresh attempt after the bad commit was removed.
    rw.put("post-b", b"b2", "req-b-retry").unwrap();
    assert_eq!(rw.get("post-b").unwrap(), b"b2");
}

#[test]
fn mid_file_journal_damage_requires_manual_intervention_and_keeps_rw_closed() {
    let temp = TempStore::new("degraded-mid");
    let config = temp.config();
    let mut store = temp.create();
    store.put("a", b"va", "req-a").unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    store.put("b", b"vb", "req-b").unwrap();
    store.put("c", b"vc", "req-c").unwrap();
    drop(store);

    // Corrupt the checksum of the prepare|2 line while later records remain.
    let path = temp.root.join("journal.log");
    let bytes = fs::read(&path).unwrap();
    let mut lines: Vec<Vec<u8>> = bytes.split_inclusive(|b| *b == b'\n').map(|s| s.to_vec()).collect();
    for line in lines.iter_mut() {
        if line.starts_with(b"prepare|2|") {
            let cut = line.iter().rposition(|b| *b == b'|').unwrap();
            let end = line.len() - 1; // exclude the trailing newline
            let checksum = &mut line[cut + 1..end];
            checksum[0] = if checksum[0] == b'0' { b'1' } else { b'0' };
            break;
        }
    }
    fs::write(&path, lines.concat()).unwrap();

    let report = diagnose(&temp.root).unwrap();
    assert!(!report.ready_after_repair);
    assert_eq!(report.repair_plan.action, orbitstripe::degraded::RepairAction::ManualIntervention);
    assert!(report.blockers.iter().any(|b| b.contains("not at end-of-file")));

    let repair_err = repair_journal_tail(&temp.root).unwrap_err().to_string();
    assert!(repair_err.contains("refusing automatic journal repair"), "{repair_err}");

    let rw_err = Store::open(&temp.root, config, OpenMode::ReadWrite).err().unwrap().to_string();
    assert!(rw_err.contains("refusing ReadWrite"), "{rw_err}");

    // Degraded diagnosis still opens and explains.
    let degraded = Store::open(&temp.root, TempStore::new("mid-deg").config(), OpenMode::DegradedReadOnly).unwrap();
    assert!(degraded.degraded_report().unwrap().boundary.is_some());
}

#[test]
fn device_frame_corruption_breaks_unique_correspondence_and_keeps_degraded() {
    let temp = TempStore::new("degraded-device");
    let config = temp.config();
    let mut store = temp.create();
    store.put("committed-key", b"stable-value", "req-1").unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);

    // Flip a payload byte inside the first frame (header 64 + key 13 ("committed-key")
    // puts the value at offset 77; flip at 82, well inside the value region).
    flip_device_byte(&temp.root, 82);

    let report = diagnose(&temp.root).unwrap();
    assert!(!report.ready_after_repair, "blockers: {:?}", report.blockers);
    assert!(report.blockers.iter().any(|b| b.contains("not uniquely readable") || b.contains("torn")));
    assert!(report.untrusted_keys.iter().any(|k| k.key == "committed-key"));

    let recon = reconcile(&temp.root, false).unwrap();
    assert!(!recon.ready_for_read_write);
    assert!(!recon.blockers.is_empty());

    let rw_err = Store::open(&temp.root, config, OpenMode::ReadWrite).err().unwrap().to_string();
    assert!(rw_err.contains("refusing ReadWrite"), "{rw_err}");
}

#[test]
fn healthy_store_degraded_report_is_ready_and_cli_flow_works() {
    let temp = TempStore::new("degraded-cli");
    let bin = env!("CARGO_BIN_EXE_orbitstripe");
    let root = temp.root.display().to_string();
    let run = |args: &[&str]| Command::new(bin).args(args).output().unwrap();

    let init = run(&["init", &root, "6", "4096", "512", "2"]);
    assert!(init.status.success(), "{}", String::from_utf8_lossy(&init.stderr));
    assert!(run(&["put", &root, "cp-key", "cp-value", "req-cp"]).status.success());
    assert!(run(&["checkpoint", &root]).status.success());
    assert!(run(&["put", &root, "hidden-key", "hidden-value", "req-hidden"]).status.success());

    // Corrupt the tail out-of-band.
    append_bytes(&temp.root, b"prepare|999|1|1|dead");

    let degraded = run(&["degraded", &root]);
    assert!(degraded.status.success());
    let stdout = String::from_utf8_lossy(&degraded.stdout);
    assert!(stdout.contains("code=JOURNAL_BOUNDARY kind=truncated-line"));
    assert!(stdout.contains("line=8"));
    assert!(stdout.contains("req-hidden"));
    assert!(stdout.contains("hidden-key"));
    assert!(stdout.contains("cp-key"));
    assert!(stdout.contains("trust=verified-current"));
    assert!(stdout.contains("action=truncate-tail"));
    assert!(stdout.contains("ready_after_repair=true"));

    let json = run(&["degraded", &root, "--json"]);
    assert!(json.status.success());
    let json_text = String::from_utf8_lossy(&json.stdout);
    assert!(json_text.contains("\"kind\":\"truncated-line\""));
    assert!(json_text.contains("\"ready_after_repair\":true"));

    // The RW CLI write path is refused before repair.
    let put = run(&["put", &root, "rogue", "x", "req-rogue"]);
    assert!(!put.status.success());
    let stderr = String::from_utf8_lossy(&put.stderr);
    assert!(stderr.contains("refusing ReadWrite"), "{stderr}");

    // Repair via CLI and reconcile.
    let repair = run(&["repair-journal", &root]);
    assert!(repair.status.success(), "{}", String::from_utf8_lossy(&repair.stderr));
    let repair_out = String::from_utf8_lossy(&repair.stdout);
    assert!(repair_out.contains("repaired journal"));
    assert!(repair_out.contains("RESULT=READY_FOR_READ_WRITE"));

    // The hidden write is now served and a fresh RW write succeeds through the CLI.
    let get = run(&["get", &root, "hidden-key"]);
    assert!(get.status.success(), "{}", String::from_utf8_lossy(&get.stderr));
    assert_eq!(String::from_utf8_lossy(&get.stdout).trim(), "hidden-value");
    assert!(run(&["put", &root, "after", "ok", "req-after"]).status.success());
    let verify = run(&["verify", &root]);
    assert!(verify.status.success(), "{}", String::from_utf8_lossy(&verify.stdout));

    // A second degraded diagnosis on the repaired store reports a clean boundary.
    let after = run(&["degraded", &root]);
    assert!(after.status.success());
    let after_out = String::from_utf8_lossy(&after.stdout);
    assert!(after_out.contains("code=JOURNAL_HEALTHY") || after_out.contains("journal boundary: clean") || after_out.contains("no journal boundary damage"));
}

#[test]
fn degraded_report_explains_hidden_relocation_and_reset_lineage() {
    let temp = TempStore::new("degraded-relocation");
    let config = temp.config();
    let mut store = temp.create();
    for index in 0..6 {
        store.put(&format!("k{index}"), &vec![index as u8; 300], &format!("seed-{index}")).unwrap();
    }
    for index in 0..4 {
        store.put(&format!("k{index}"), &vec![9u8; 300], &format!("update-{index}")).unwrap();
    }
    // Checkpoint BEFORE the reclaim: its catalog still references the pre-relocation
    // extents in the soon-to-be-reset victim zone.
    store.checkpoint(FaultPoint::None).unwrap();
    let report = store.reclaim().unwrap();
    assert!(report.segments_moved >= 4);
    assert!(report.reset_generation > 1);
    drop(store);

    // Damage the tail after the complete relocation/reset transaction.
    append_bytes(&temp.root, b"relocate-commit|11|dead");

    let diagnosis = diagnose(&temp.root).unwrap();
    assert!(diagnosis.boundary.is_some());
    assert!(diagnosis.ready_after_repair, "blockers: {:?}", diagnosis.blockers);

    // The hidden relocation transaction is enumerated with its moved keys and the new
    // extents correlate with the independent device scan.
    let relocation = diagnosis
        .affected_requests
        .iter()
        .find(|request| request.kind == RequestKind::Relocation && request.visibility == RequestVisibility::HiddenRelocation)
        .expect("hidden relocation request");
    assert!(relocation.committed);
    assert!(relocation.keys.len() >= 4);
    assert_eq!(relocation.correspondence, Correspondence::Correlated);
    assert!(relocation.related_extents.len() >= 4);

    // The checkpoint keys still in the untouched zone remain trusted-current; the
    // keys whose checkpoint extents were invalidated by the victim reset are reported
    // untrusted-with-explanation rather than silently served from a zeroed zone.
    let trusted_names: Vec<&str> = diagnosis.trusted_keys.iter().map(|k| k.key.as_str()).collect();
    assert!(trusted_names.contains(&"k2"));
    assert!(trusted_names.contains(&"k3"));
    let untrusted_names: Vec<&str> = diagnosis.untrusted_keys.iter().map(|k| k.key.as_str()).collect();
    for moved in ["k0", "k1", "k4", "k5"] {
        assert!(untrusted_names.contains(&moved), "{moved} should be untrusted in the checkpoint view: {untrusted_names:?}");
        let blocked = diagnosis.untrusted_keys.iter().find(|k| k.key == moved).unwrap();
        assert!(blocked.reason.contains("reset") || blocked.reason.contains("relocation"));
    }

    // Repair + reconcile restores a unique three-way correspondence and ReadWrite.
    let outcome = repair_journal_tail(&temp.root).unwrap();
    assert!(outcome.applied);
    let reconciliation = reconcile(&temp.root, false).unwrap();
    assert!(reconciliation.ready_for_read_write, "blockers: {:?}", reconciliation.blockers);

    let mut rw = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    for index in 0..6 {
        let expected = if index < 4 { vec![9u8; 300] } else { vec![index as u8; 300] };
        assert_eq!(rw.get(&format!("k{index}")).unwrap(), expected, "k{index}");
    }
    assert!(rw.verify().unwrap().ok());
}
