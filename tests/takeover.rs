mod common;

use common::TempStore;
use orbitstripe::types::FaultPoint;
use orbitstripe::{OpenMode, Store};

/// All keys whose *current* extent lives in `zone`, in key order.
fn keys_in_zone(store: &Store, keys: &[String], zone: u32) -> Vec<String> {
    keys.iter()
        .filter(|key| store.locate(key).map(|extent| extent.zone == zone).unwrap_or(false))
        .cloned()
        .collect()
}

fn seed_store(store: &mut Store, count: u32) -> Vec<String> {
    let mut keys = Vec::new();
    for index in 0..count {
        let key = format!("key-{index:02}");
        store.put(&key, &vec![b'a' + (index % 26) as u8; 300], &format!("seed-{index}")).unwrap();
        keys.push(key);
    }
    keys
}

#[test]
fn takeover_relocates_readable_segments_and_quarantines_damaged_ones() {
    let temp = TempStore::new("takeover-full");
    let config = temp.config();
    let mut store = temp.create();
    let keys = seed_store(&mut store, 12);

    let victim = store.locate(&keys[0]).unwrap().zone;
    assert_eq!(victim, 0);

    // Overwrite key-00: its version-1 frame stays on the victim's media as a
    // genuine stale version while version 2 lands in a healthy zone.  Then
    // corrupt the current frame of key-01, which still lives in the victim
    // zone.  After quarantine neither stale nor corrupt frames may serve as a
    // current value.
    let stale_key = "key-00".to_string();
    let old_value = store.get(&stale_key).unwrap();
    assert_eq!(old_value.len(), 300);
    store.put(&stale_key, b"newer-value", "update-stale").unwrap();
    let updated_extent = store.locate(&stale_key).unwrap();
    assert_ne!(updated_extent.zone, victim, "the full victim zone must redirect the overwrite to a healthy zone");

    // The affected set is computed after the overwrite: key-00's current value
    // already moved out, so it is no longer part of the takeover workload even
    // though its stale v1 frame remains on the victim media.
    let affected_before: std::collections::BTreeSet<String> = keys_in_zone(&store, &keys, victim).into_iter().collect();
    assert_eq!(affected_before.len(), 7);

    let damaged_target = "key-01".to_string();
    assert_eq!(store.locate(&damaged_target).unwrap().zone, victim);
    let damaged_extent = store.damage_current_frame(&damaged_target).unwrap();
    assert_eq!(damaged_extent.zone, victim);
    let pre_err = store.get(&damaged_target).unwrap_err().to_string();
    assert!(pre_err.contains("corrupt frame") || pre_err.contains("checksum mismatch"), "got: {pre_err}");

    // Phase 1: device reports the zone offline, which blocks every new write
    // from entering it.
    store.mark_zone_offline(victim).unwrap();
    for index in 0..6 {
        let key = format!("fresh-{index}");
        store.put(&key, b"healthy", &format!("fresh-req-{index}")).unwrap();
        assert_ne!(store.locate(&key).unwrap().zone, victim, "a write landed inside the offline zone");
    }

    // Phase 2: offline takeover.
    let report = store.take_over_offline_zone(victim).unwrap();
    let affected_after: std::collections::BTreeSet<String> = report.affected_keys().into_iter().collect();
    assert_eq!(affected_after, affected_before, "takeover must name exactly the keys that lived in the zone");
    assert_eq!(report.segments_damaged, 1);
    assert_eq!(report.damaged_keys, vec![damaged_target.clone()]);
    assert_eq!(report.segments_moved, 6);

    // Readable segments keep identical bytes and logical versions.
    for key in &report.moved_keys {
        assert!(store.locate(key).is_ok());
        assert_ne!(store.locate(key).unwrap().zone, victim, "moved key still points at the failed zone");
    }
    let moved_original = "key-02".to_string();
    let expected = vec![b'c'; 300];
    assert_eq!(store.get(&moved_original).unwrap(), expected);

    // The unreadable key is explicitly damaged, not silently missing.  The
    // independent scanner independently fails on the same frame.
    let damaged_err = store.get(&damaged_target).unwrap_err().to_string();
    assert!(damaged_err.contains("damaged and has no readable current value"), "got: {damaged_err}");
    let verify = store.verify().unwrap();
    let damage_issues: Vec<_> = verify.issues.iter().filter(|i| i.code == "DAMAGED_SEGMENT").collect();
    assert_eq!(damage_issues.len(), 1);
    assert_eq!(damage_issues[0].key.as_deref(), Some(damaged_target.as_str()));
    assert!(!verify.issues.iter().any(|i| i.code == "VERSION_AUTHORITY_DIVERGED"));
    assert_eq!(verify.damaged_keys, vec![damaged_target.clone()]);
    assert!(verify.damaged_frames >= 1);

    // The stale version-1 frame of key-00 remains on the offline media but the
    // current value stays the healthy version-2 copy relocated earlier.
    assert_eq!(store.get(&stale_key).unwrap(), b"newer-value");

    // Status authority names the same damaged key as the verify report.
    let status = store.status();
    assert_eq!(status.damaged_segments, 1);
    assert_eq!(status.damaged_keys.len(), 1);
    assert_eq!(status.damaged_keys[0].key, damaged_target);
    assert_eq!(status.damaged_keys[0].zone, victim);
    assert_eq!(status.damaged_keys[0].offset, damaged_extent.offset);
    assert!(status.zones[victim as usize].state == orbitstripe::ZoneState::Offline);

    // Checkpoint the quarantined state and reopen: all three authorities must
    // still report the same damaged key set.
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);
    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadOnly).unwrap();
    let re_verify = reopened.verify().unwrap();
    assert_eq!(re_verify.damaged_keys, vec![damaged_target.clone()]);
    assert_eq!(reopened.status().damaged_keys.iter().map(|d| d.key.clone()).collect::<Vec<_>>(), vec![damaged_target.clone()]);
    assert!(reopened.get(&damaged_target).unwrap_err().to_string().contains("damaged"));
    assert_eq!(reopened.get(&stale_key).unwrap(), b"newer-value");
    drop(reopened);

    // A fresh write heals the damaged key with a new version; the stale frame
    // remains an unreferenced orphan but is no longer an authority.
    let mut writable = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    writable.put(&damaged_target, b"rebuilt", "heal-1").unwrap();
    assert_eq!(writable.get(&damaged_target).unwrap(), b"rebuilt");
    assert_eq!(writable.status().damaged_segments, 0);
    let healed_verify = writable.verify().unwrap();
    assert!(healed_verify.damaged_keys.is_empty());
    assert!(!healed_verify.issues.iter().any(|i| i.code == "DAMAGED_SEGMENT"));
}

#[test]
fn takeover_is_idempotent_and_requires_an_offline_zone() {
    let temp = TempStore::new("takeover-idempotent");
    let mut store = temp.create();
    let keys = seed_store(&mut store, 8);
    let victim = store.locate(&keys[0]).unwrap().zone;
    let affected = keys_in_zone(&store, &keys, victim);

    let err = store.take_over_offline_zone(victim).unwrap_err();
    assert!(err.to_string().contains("takeover requires offline"), "got: {err}");

    store.mark_zone_offline(victim).unwrap();
    let first = store.take_over_offline_zone(victim).unwrap();
    assert_eq!(first.affected_keys().iter().cloned().collect::<std::collections::BTreeSet<_>>(), affected.iter().cloned().collect());
    let second = store.take_over_offline_zone(victim).unwrap();
    assert_eq!(second.segments_moved, 0);
    assert_eq!(second.segments_damaged, 0);
    assert!(second.affected_keys().is_empty());

    // Nothing references the failed zone anymore; ordinary reclaim continues
    // to operate on healthy zones (or cleanly reports no candidate) while the
    // offline zone stays untouched.
    for key in &keys {
        if let Ok(extent) = store.locate(key) { assert_ne!(extent.zone, victim); }
    }
    match store.reclaim() {
        Ok(report) => assert_ne!(report.victim, victim, "reclaim must never select the offline zone"),
        Err(err) => assert!(err.to_string().contains("no zone meets") || err.to_string().contains("no reclaim candidate"), "got: {err}"),
    }
    assert_eq!(store.status().zones[victim as usize].state, orbitstripe::ZoneState::Offline);
}

#[test]
fn interrupted_takeover_publishes_nothing_and_can_resume() {
    let temp = TempStore::new("takeover-fault");
    let mut store = temp.create();
    let keys = seed_store(&mut store, 8);
    let victim = store.locate(&keys[0]).unwrap().zone;
    let affected = keys_in_zone(&store, &keys, victim);
    let damaged_key = affected.last().unwrap().clone();
    store.damage_current_frame(&damaged_key).unwrap();
    store.mark_zone_offline(victim).unwrap();

    let before: std::collections::BTreeMap<String, _> =
        affected.iter().map(|key| (key.clone(), store.locate(key).ok())).collect();

    let err = store.take_over_offline_zone_with_fault(victim, FaultPoint::BeforeCatalogRelocateCommit).unwrap_err();
    assert!(err.to_string().contains("fault injected"));

    // The catalog never published the partial transaction.
    for (key, extent) in &before {
        assert_eq!(&store.locate(key).ok(), extent, "catalog changed for {key} despite uncommitted takeover");
    }
    assert!(store.get(&affected[0]).is_ok(), "readable frames stay readable while offline");
    assert_eq!(store.status().damaged_segments, 0);

    let report = store.take_over_offline_zone(victim).unwrap();
    assert_eq!(report.affected_keys().iter().cloned().collect::<std::collections::BTreeSet<_>>(), affected.iter().cloned().collect());
    assert_eq!(report.damaged_keys, vec![damaged_key.clone()]);
    for key in report.moved_keys { assert_ne!(store.locate(&key).unwrap().zone, victim); }
    assert!(store.get(&damaged_key).unwrap_err().to_string().contains("damaged"));
}

#[test]
fn takeover_transaction_replays_from_the_journal_without_a_checkpoint() {
    let temp = TempStore::new("takeover-replay");
    let config = temp.config();
    let mut store = temp.create();
    let keys = seed_store(&mut store, 9);
    let victim = store.locate(&keys[0]).unwrap().zone;
    let affected = keys_in_zone(&store, &keys, victim);
    let damaged_key = affected.first().unwrap().clone();
    let moved_key = affected.iter().find(|key| **key != damaged_key).unwrap().clone();
    let moved_value = store.get(&moved_key).unwrap();
    store.damage_current_frame(&damaged_key).unwrap();
    store.mark_zone_offline(victim).unwrap();
    let report = store.take_over_offline_zone(victim).unwrap();
    assert_eq!(report.damaged_keys, vec![damaged_key.clone()]);
    drop(store);

    // Reopen with no checkpoint: the takeover-begin/move/damage/commit records
    // must reconstruct the exact same catalog.
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert!(reopened.get(&damaged_key).unwrap_err().to_string().contains("damaged"));
    assert_eq!(reopened.get(&moved_key).unwrap(), moved_value);
    assert_ne!(reopened.locate(&moved_key).unwrap().zone, victim);
    let verify = reopened.verify().unwrap();
    assert_eq!(verify.damaged_keys, vec![damaged_key.clone()]);
    assert!(!verify.ok(), "the damaged key must remain a verification error after replay");

    // Persisting a checkpoint and reopening again keeps the same conclusion.
    reopened.checkpoint(FaultPoint::None).unwrap();
    drop(reopened);
    let mut again = Store::open(&temp.root, temp.config(), OpenMode::ReadOnly).unwrap();
    let verify2 = again.verify().unwrap();
    assert_eq!(verify2.damaged_keys, vec![damaged_key]);
    assert_eq!(again.status().damaged_segments, 1);
}

#[test]
fn takeover_with_only_damaged_segments_still_commits() {
    let temp = TempStore::new("takeover-all-damaged");
    let mut store = temp.create();
    let keys = seed_store(&mut store, 4);
    let victim = store.locate(&keys[0]).unwrap().zone;
    let affected = keys_in_zone(&store, &keys, victim);
    assert_eq!(affected.len(), 4);
    for key in &affected {
        store.damage_current_frame(key).unwrap();
    }
    store.mark_zone_offline(victim).unwrap();
    let report = store.take_over_offline_zone(victim).unwrap();
    assert_eq!(report.segments_moved, 0);
    assert_eq!(report.segments_damaged, affected.len());
    assert_eq!(report.logical_bytes_moved, 0);
    for key in &affected {
        assert!(store.get(key).unwrap_err().to_string().contains("damaged"));
    }
    let verify = store.verify().unwrap();
    assert_eq!(verify.damaged_records, affected.len());
    assert_eq!(verify.damaged_keys.iter().collect::<std::collections::BTreeSet<_>>(), affected.iter().collect::<std::collections::BTreeSet<_>>());
    // The commit sequence advanced even though no relocation frame was written.
    assert_eq!(report.commit_seq, store.status().last_commit_seq);
    store.checkpoint(FaultPoint::None).unwrap();
}

#[test]
fn scan_continues_past_a_damaged_frame_to_later_segments() {
    let temp = TempStore::new("takeover-scan");
    let mut store = temp.create();
    let keys = seed_store(&mut store, 10);
    let victim = store.locate(&keys[0]).unwrap().zone;
    let affected = keys_in_zone(&store, &keys, victim);
    assert!(affected.len() >= 2, "test needs multiple frames in the victim zone");
    let middle = &affected[affected.len() / 2];
    store.damage_current_frame(middle).unwrap();
    store.mark_zone_offline(victim).unwrap();
    let report = store.take_over_offline_zone(victim).unwrap();

    // Frames physically after the corrupt one were still scanned and rescued.
    let later: Vec<_> = affected.iter().filter(|key| key.as_str() > middle.as_str()).collect();
    assert!(!later.is_empty());
    for key in later {
        assert!(report.moved_keys.contains(key), "{key} should have been relocated despite the corrupt frame before it");
        assert!(store.get(key).is_ok());
    }
    assert_eq!(report.damaged_keys, vec![middle.clone()]);
    let verify = store.verify().unwrap();
    assert!(verify.damaged_frames >= 1);
}
