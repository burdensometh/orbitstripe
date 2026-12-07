mod common;

use common::TempStore;
use orbitstripe::types::{Extent, FaultPoint};
use orbitstripe::{OpenMode, Store};
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

/// Flip a byte inside the value region of an extent, damaging checksummed
/// payload bytes while leaving the trusted frame header and UTF-8 key intact.
fn corrupt_extent_payload(root: &Path, geometry: &orbitstripe::DeviceGeometry, key: &str, extent: &Extent) {
    assert!(extent.logical_len >= 2, "test values must hold at least two bytes");
    let mut file = OpenOptions::new().read(true).write(true).open(root.join("device.bin")).unwrap();
    let value_byte = extent.logical_len / 2;
    let absolute = geometry.zone_capacity * u64::from(extent.zone) + extent.offset + 64 + key.len() as u64 + value_byte;
    file.seek(SeekFrom::Start(absolute)).unwrap();
    let mut byte = [0u8; 1];
    std::io::Read::read_exact(&mut file, &mut byte).unwrap();
    byte[0] ^= 0xff;
    file.seek(SeekFrom::Start(absolute)).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
}

/// Corrupt a leading magic byte so the frame header cannot be trusted.  The
/// scanner must then classify the remainder of the zone as a zone failure.
fn corrupt_extent_header(root: &Path, geometry: &orbitstripe::DeviceGeometry, extent: &Extent) {
    let mut file = OpenOptions::new().read(true).write(true).open(root.join("device.bin")).unwrap();
    let absolute = geometry.zone_capacity * u64::from(extent.zone) + extent.offset + 7;
    file.seek(SeekFrom::Start(absolute)).unwrap();
    file.write_all(&[0xa5]).unwrap();
    file.sync_all().unwrap();
}

fn reopen_rw(temp: &TempStore) -> Store { Store::open(&temp.root, temp.config(), OpenMode::ReadWrite).unwrap() }

/// Build a store where `alpha` is at version 2 with a proven same-version
/// redundant replica on a different extent.  Returns the live (currently
/// catalog-published) alpha extent, ready to be damaged.
fn build_alpha_with_replica(temp: &TempStore) -> (Store, Extent) {
    let mut store = temp.create();
    store.put("alpha", b"alpha-value-v1", "r1").unwrap();
    store.put("alpha", b"alpha-value-v2", "r2").unwrap();
    store.put("beta", b"beta-value", "r3").unwrap();
    // A relocation copy proving the exact same key/version/value bytes.
    store.append_redundant_copy("alpha", "redundant-alpha").unwrap();
    let live = store.live_extent("alpha").unwrap();
    (store, live)
}

#[test]
fn isolated_bad_extent_freezes_key_and_repairs_from_proven_replica() {
    let temp = TempStore::new("quarantine-repair");
    let config = temp.config();
    let geometry = config.geometry;
    let (store, live) = build_alpha_with_replica(&temp);
    drop(store);

    corrupt_extent_payload(&temp.root, &geometry, "alpha", &live);

    let mut store = reopen_rw(&temp);
    let diagnosis = store.diagnose().unwrap();
    assert_eq!(diagnosis.findings.len(), 1);
    let finding = &diagnosis.findings[0];
    assert_eq!(finding.key, "alpha");
    assert_eq!(finding.version, 2);
    assert_eq!(finding.scope, orbitstripe::catalog::QuarantineScope::Key);
    assert!(diagnosis.zone_failures.is_empty());
    let candidates = diagnosis.candidates.get("alpha").unwrap();
    assert_eq!(candidates[0].version, 2);
    assert_ne!(candidates[0].replica, live);

    let err = store.get("alpha").unwrap_err();
    assert!(matches!(err, orbitstripe::Error::ExtentCorrupt { .. }), "got {err}");

    let quarantine = store.quarantine_corruption().unwrap();
    assert_eq!(quarantine.frozen_keys, vec!["alpha".to_string()]);
    assert!(store.frozen_keys().contains(&"alpha".to_string()));
    assert_eq!(store.record_version("alpha"), Some(2));

    // Frozen keys reject all new writes; an unaffected key stays writable.
    assert!(matches!(store.put("alpha", b"intruding", "r4").unwrap_err(), orbitstripe::Error::KeyFrozen(_)));
    assert!(matches!(store.delete("alpha", "r5").unwrap_err(), orbitstripe::Error::KeyFrozen(_)));
    store.put("beta", b"beta-value-2", "r6").unwrap();

    let report = store.repair_frozen_key("alpha").unwrap();
    assert_eq!(report.version, 2);
    assert_ne!(report.replica, report.old_extent);
    assert!(store.frozen_keys().is_empty());
    assert_eq!(store.get("alpha").unwrap(), b"alpha-value-v2");
    let entry = store.quarantine_entries().into_iter().find(|e| e.extent == report.old_extent).unwrap().clone();
    assert!(entry.repaired);
    assert!(store.verify().unwrap().ok(), "{:?}", store.verify().unwrap().issues);
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.get("alpha").unwrap(), b"alpha-value-v2");
    assert!(reopened.frozen_keys().is_empty());
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "{:?}", verify.issues);
    assert_eq!(verify.quarantined_extents, 0);
    assert!(verify.repaired_extents >= 1);
}

#[test]
fn damaging_the_replica_too_falls_back_to_no_repair_not_old_version() {
    let temp = TempStore::new("all-copies-bad");
    let config = temp.config();
    let geometry = config.geometry;
    let mut store = temp.create();
    store.put("alpha", b"v1-bytes", "r1").unwrap();
    store.put("alpha", b"v2-bytes", "r2").unwrap();
    let replica_extent = store.append_redundant_copy("alpha", "redundant-alpha").unwrap();
    let live_v2 = store.live_extent("alpha").unwrap();
    assert_ne!(replica_extent, live_v2);
    drop(store);

    // Damage every frame that carries version 2.
    corrupt_extent_payload(&temp.root, &geometry, "alpha", &live_v2);
    corrupt_extent_payload(&temp.root, &geometry, "alpha", &replica_extent);

    let mut store = reopen_rw(&temp);
    let diagnosis = store.diagnose().unwrap();
    // The surviving v1 frame shares the key but neither version nor bytes match.
    assert!(diagnosis.candidates.get("alpha").map(|v| v.is_empty()).unwrap_or(true));
    store.quarantine_corruption().unwrap();
    assert!(matches!(store.repair_frozen_key("alpha").unwrap_err(), orbitstripe::Error::NoReplica { .. }));
    // Version facts remain pinned at 2; v1 never took over.
    assert_eq!(store.record_version("alpha"), Some(2));
    assert!(store.frozen_keys().contains(&"alpha".to_string()));
    drop(store);
    let reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert_eq!(reopened.record_version("alpha"), Some(2));
}

#[test]
fn no_proven_replica_means_no_repair_and_old_version_cannot_take_over() {
    let temp = TempStore::new("no-replica");
    let config = temp.config();
    let geometry = config.geometry;
    let mut store = temp.create();
    store.put("alpha", b"v1-bytes", "r1").unwrap();
    store.put("alpha", b"v2-bytes", "r2").unwrap();
    store.put("beta", b"beta", "r3").unwrap();
    let live_v2 = store.live_extent("alpha").unwrap();
    drop(store);

    corrupt_extent_payload(&temp.root, &geometry, "alpha", &live_v2);

    let mut store = reopen_rw(&temp);
    store.quarantine_corruption().unwrap();
    assert_eq!(store.record_version("alpha"), Some(2));

    // Only the older v1 frame survives; it must never be accepted as repair.
    let diagnosis = store.diagnose().unwrap();
    assert!(diagnosis.candidates.get("alpha").map(|v| v.is_empty()).unwrap_or(true));
    let err = store.repair_frozen_key("alpha").unwrap_err();
    match err {
        orbitstripe::Error::NoReplica { key, version, .. } => { assert_eq!(key, "alpha"); assert_eq!(version, 2); }
        other => panic!("expected NoReplica, got {other}"),
    }
    assert!(store.frozen_keys().contains(&"alpha".to_string()));
    assert_eq!(store.record_version("alpha"), Some(2));
    let verify = store.verify().unwrap();
    assert!(!verify.ok());
    assert!(verify.issues.iter().any(|issue| issue.code == "FROZEN_KEY_CORRUPT"));
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(reopened.frozen_keys().contains(&"alpha".to_string()));
    let verify = reopened.verify().unwrap();
    assert!(!verify.ok());
    assert!(verify.issues.iter().any(|issue| issue.code == "FROZEN_KEY_CORRUPT"));
}

#[test]
fn zone_wide_header_damage_quarantines_zone_and_offline_state_persists() {
    let temp = TempStore::new("zone-failure");
    let config = temp.config();
    let geometry = config.geometry;
    let mut store = temp.create();
    for index in 0..6 {
        store.put(&format!("k{index}"), &vec![index as u8; 300], &format!("seed-{index}")).unwrap();
    }
    let victim = store.live_extent("k0").unwrap().zone;
    let extents: Vec<(String, Extent)> = (0..6).filter_map(|index| {
        let key = format!("k{index}");
        store.live_extent(&key).filter(|extent| extent.zone == victim).map(|extent| (key, extent))
    }).collect();
    assert!(!extents.is_empty());
    drop(store);

    corrupt_extent_header(&temp.root, &geometry, &extents[0].1);

    let mut store = reopen_rw(&temp);
    let diagnosis = store.diagnose().unwrap();
    assert!(diagnosis.zone_failures.contains_key(&victim));
    assert!(diagnosis.findings.iter().all(|f| f.scope == orbitstripe::catalog::QuarantineScope::Zone));
    let affected: Vec<String> = diagnosis.findings.iter().map(|f| f.key.clone()).collect();
    for (key, _) in &extents { assert!(affected.contains(key), "key {key} must be classified"); }

    let report = store.quarantine_corruption().unwrap();
    assert!(report.zones_taken_offline.contains(&victim));
    assert!(store.quarantined_zones().contains(&victim));
    let status = store.status();
    let zone_report = status.zones.iter().find(|z| z.id == victim).unwrap();
    assert_eq!(zone_report.state, orbitstripe::ZoneState::Offline);
    for (key, _) in &extents { assert!(store.frozen_keys().contains(key)); }

    store.put("new-key", b"new-value", "r-new").unwrap();
    assert_ne!(store.live_extent("new-key").unwrap().zone, victim);
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert!(reopened.quarantined_zones().contains(&victim));
    let first = reopened.verify().unwrap();
    assert!(first.issues.iter().any(|issue| issue.code == "ZONE_QUARANTINED"));
    for (key, _) in &extents { assert!(reopened.frozen_keys().contains(key)); }
    let second = reopened.verify().unwrap();
    assert_eq!(first.issues, second.issues);
}

#[test]
fn reopen_and_full_verify_agree_after_quarantine_and_repair() {
    let temp = TempStore::new("deterministic");
    let config = temp.config();
    let geometry = config.geometry;
    let mut store = temp.create();
    store.put("alpha", b"alpha-v1", "r1").unwrap();
    store.put("alpha", b"alpha-v2", "r2").unwrap();
    store.append_redundant_copy("alpha", "redundant-alpha").unwrap();
    store.put("gamma", b"gamma", "r3").unwrap();
    let alpha_extent = store.live_extent("alpha").unwrap();
    let gamma_extent = store.live_extent("gamma").unwrap();
    drop(store);

    corrupt_extent_payload(&temp.root, &geometry, "alpha", &alpha_extent);
    corrupt_extent_payload(&temp.root, &geometry, "gamma", &gamma_extent);

    let mut store = reopen_rw(&temp);
    let quarantine = store.quarantine_corruption().unwrap();
    assert_eq!(quarantine.frozen_keys.len(), 2);
    let (repaired, unrepaired) = store.repair_all_proven().unwrap();
    assert_eq!(repaired.len(), 1);
    assert_eq!(repaired[0].key, "alpha");
    assert_eq!(unrepaired, vec!["gamma".to_string()]);
    assert_eq!(store.get("alpha").unwrap(), b"alpha-v2");
    let before = store.verify().unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    let after = reopened.verify().unwrap();
    assert_eq!(before.issues, after.issues);
    assert_eq!(before.ok(), after.ok());
    assert_eq!(after.frozen_keys, 1);
    assert!(reopened.get("gamma").is_err());
    assert_eq!(reopened.get("alpha").unwrap(), b"alpha-v2");
}

#[test]
fn interrupted_repair_begin_never_publishes_a_partial_repair() {
    let temp = TempStore::new("repair-crash");
    let config = temp.config();
    let geometry = config.geometry;
    let (store, live) = build_alpha_with_replica(&temp);
    drop(store);

    corrupt_extent_payload(&temp.root, &geometry, "alpha", &live);
    let mut store = reopen_rw(&temp);
    store.quarantine_corruption().unwrap();
    store.checkpoint(FaultPoint::None).unwrap();

    // Append a dangling repair-begin directly: no repair-commit follows.
    {
        use std::io::Write;
        let diagnosis = store.diagnose().unwrap();
        let candidate = diagnosis.candidates.get("alpha").unwrap()[0].clone();
        let seq = store.status().last_commit_seq + 1;
        let replica = &candidate.replica;
        let line = format!(
            "repair-begin|{seq}|{}|2|{}|{}|{}|{}|{:016x}|{}|{:016x}",
            orbitstripe::encoding::encode_hex(b"alpha"),
            replica.zone, replica.offset, replica.physical_len,
            replica.logical_len, replica.checksum, replica.generation,
            candidate.logical_checksum,
        );
        let checksum = orbitstripe::encoding::checksum64(line.as_bytes());
        let mut journal = OpenOptions::new().append(true).open(temp.root.join("journal.log")).unwrap();
        writeln!(journal, "{line}|{checksum:016x}").unwrap();
    }
    drop(store);

    // Reopen tolerates the dangling begin like a prepare without commit:
    // nothing was published, the key stays frozen, repair can be retried.
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert!(reopened.recovery_report().ignored_repair_begins >= 1);
    assert!(reopened.frozen_keys().contains(&"alpha".to_string()));
    assert_eq!(reopened.record_version("alpha"), Some(2));
    let retried = reopened.repair_frozen_key("alpha").unwrap();
    assert_eq!(retried.version, 2);
    assert_eq!(reopened.get("alpha").unwrap(), b"alpha-value-v2");
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn reclaim_refuses_frozen_keys_and_quarantined_zones() {
    let temp = TempStore::new("reclaim-guards");
    let config = temp.config();
    let geometry = config.geometry;
    let mut store = temp.create();
    for index in 0..6 {
        store.put(&format!("k{index}"), &vec![index as u8; 300], &format!("seed-{index}")).unwrap();
    }
    let victim = store.live_extent("k0").unwrap().zone;
    let target = store.live_extent("k0").unwrap();
    drop(store);
    corrupt_extent_payload(&temp.root, &geometry, "k0", &target);

    let mut store = reopen_rw(&temp);
    store.quarantine_corruption().unwrap();
    let err = store.reclaim_zone(victim, FaultPoint::None).unwrap_err();
    assert!(matches!(err, orbitstripe::Error::KeyFrozen(_)), "got {err}");
    let err = store.reclaim().unwrap_err();
    assert!(matches!(err, orbitstripe::Error::KeyFrozen(_)) || err.to_string().contains("frozen"), "got {err}");
}

#[test]
fn quarantine_is_idempotent_and_diagnosis_reports_clean_store() {
    let temp = TempStore::new("idempotent");
    let config = temp.config();
    let mut store = temp.create();
    store.put("alpha", b"alpha", "r1").unwrap();
    assert!(!store.diagnose().unwrap().has_live_corruption());
    let first = store.quarantine_corruption().unwrap();
    assert!(first.frozen_keys.is_empty() && first.zones_taken_offline.is_empty());
    assert!(store.quarantine_corruption().unwrap().frozen_keys.is_empty());
    assert!(store.verify().unwrap().ok());
    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn journal_repair_records_round_trip_through_reopen_without_checkpoint() {
    let temp = TempStore::new("journal-only-repair");
    let config = temp.config();
    let geometry = config.geometry;
    let (store, live) = build_alpha_with_replica(&temp);
    drop(store);

    corrupt_extent_payload(&temp.root, &geometry, "alpha", &live);
    let mut store = reopen_rw(&temp);
    store.quarantine_corruption().unwrap();
    let repaired = store.repair_frozen_key("alpha").unwrap();
    assert_eq!(store.get("alpha").unwrap(), b"alpha-value-v2");
    // Deliberately no checkpoint: journal replay must rebuild every state.
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert!(reopened.recovery_report().replayed_repairs >= 1);
    assert_eq!(reopened.get("alpha").unwrap(), b"alpha-value-v2");
    assert!(reopened.frozen_keys().is_empty());
    let entries = reopened.quarantine_entries();
    let entry = entries.into_iter().find(|e| e.extent == repaired.old_extent).unwrap();
    assert!(entry.repaired);
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn checksum_persistence_survives_checkpoint_and_reopen() {
    let temp = TempStore::new("checkpoint-state");
    let config = temp.config();
    let geometry = config.geometry;
    let mut store = temp.create();
    store.put("alpha", b"alpha-v1", "r1").unwrap();
    store.put("alpha", b"alpha-v2", "r2").unwrap();
    store.append_redundant_copy("alpha", "redundant-alpha").unwrap();
    store.put("beta", b"beta", "r3").unwrap();
    let alpha = store.live_extent("alpha").unwrap();
    let beta = store.live_extent("beta").unwrap();
    drop(store);
    corrupt_extent_payload(&temp.root, &geometry, "alpha", &alpha);
    corrupt_extent_payload(&temp.root, &geometry, "beta", &beta);

    let mut store = reopen_rw(&temp);
    store.quarantine_corruption().unwrap();
    let repair = store.repair_frozen_key("alpha").unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);

    let reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadOnly).unwrap();
    assert_eq!(reopened.record_version("alpha"), Some(2));
    assert_eq!(reopened.record_version("beta"), Some(1));
    assert_eq!(reopened.frozen_keys(), vec!["beta".to_string()]);
    let entries = reopened.quarantine_entries();
    let entry = entries.into_iter().find(|e| e.extent == repair.old_extent).unwrap();
    assert!(entry.repaired);
    let mut verify_store = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    let verify = verify_store.verify().unwrap();
    assert!(!verify.ok());
    assert!(verify.issues.iter().any(|i| i.code == "FROZEN_KEY_CORRUPT" && i.key.as_deref() == Some("beta")));
    let checkpoint = fs::read_to_string(temp.root.join("catalog.chk")).unwrap();
    assert!(checkpoint.lines().any(|line| line.starts_with("frozen|")));
    assert!(checkpoint.lines().any(|line| line.starts_with("quarantine|")));
}
