mod common;

use common::TempStore;
use orbitstripe::types::{Extent, FaultPoint, Frame, FrameKind, ScannedFrame};
use orbitstripe::verify::rebuild_records;
use orbitstripe::{OpenMode, Store};

/// Fill one zone with live data frames and the next zone with the tombstones
/// that delete them, returning the zone that holds the deletion proofs.
fn tombstone_domain(store: &mut Store) -> u32 {
    let keys = ["a", "b", "c", "d", "e", "f", "g", "h"];
    for key in keys { store.put(key, b"v1", &format!("seed-{key}")).unwrap(); }
    for key in keys { store.delete(key, &format!("del-{key}")).unwrap(); }
    let status = store.status();
    // Eight puts exactly fill the first zone; the eight tombstones fill the
    // second.  Return the latter: the zone that holds the deletion proofs.
    status.zones.iter().filter(|z| z.state == orbitstripe::ZoneState::Full).map(|z| z.id).max().unwrap()
}

#[test]
fn reclaiming_the_tombstone_zone_moves_proofs_and_never_resurrects() {
    let temp = TempStore::new("tombstone-reclaim");
    let config = temp.config();
    let mut store = temp.create();
    let victim = tombstone_domain(&mut store);
    // The zone holding the deletion proofs has no live value records, but its
    // tombstones are still referenced facts and must be relocated, not dropped.
    let report = store.reclaim_zone(victim, FaultPoint::None).unwrap();
    assert_eq!(report.segments_moved, 8, "every tombstone proof must be relocated");
    assert!(report.reset_generation > 1, "the tombstone zone must have been reset");

    for key in ["a", "b", "c", "d", "e", "f", "g", "h"] { assert!(store.get(key).is_err()); }
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    // The independent scan must still select the deletion, not the stale v1
    // value frames that survive in the older zone.
    for key in ["a", "b", "c", "d", "e", "f", "g", "h"] {
        let rebuilt = verify.reconstructed.get(key).unwrap();
        assert_eq!(rebuilt.version, 2);
        assert!(rebuilt.extent.is_none(), "{key} was rebuilt as a value");
    }

    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    for key in ["a", "b", "c", "d", "e", "f", "g", "h"] { assert!(reopened.get(key).is_err()); }
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn checkpoint_and_reopen_keep_the_tombstone_extent() {
    let temp = TempStore::new("tombstone-reopen");
    let config = temp.config();
    let mut store = temp.create();
    let victim = tombstone_domain(&mut store);
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);

    // Reopen must restore not just the "deleted" verdict but the location of the
    // proving tombstone, so a later reclaim can relocate it.
    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    for key in ["a", "b", "c", "d", "e", "f", "g", "h"] { assert!(reopened.get(key).is_err()); }
    let report = reopened.reclaim_zone(victim, FaultPoint::None).unwrap();
    assert_eq!(report.segments_moved, 8);
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    for key in ["a", "b", "c", "d", "e", "f", "g", "h"] { assert!(reopened.get(key).is_err()); }

    drop(reopened);
    let mut final_open = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(final_open.verify().unwrap().ok());
}

#[test]
fn a_new_write_after_deletion_continues_from_the_next_version() {
    let temp = TempStore::new("tombstone-rewrite");
    let config = temp.config();
    let mut store = temp.create();
    let victim = tombstone_domain(&mut store);
    let report = store.reclaim_zone(victim, FaultPoint::None).unwrap();
    assert!(report.reset_generation > 1);

    // The deletion happened at version 2.  A write of the same key carries on
    // at version 3 rather than restarting at 1, and it wins over the relocated
    // tombstone in the independent rebuild.
    let receipt = store.put("a", b"again", "rewrite-a").unwrap();
    assert_eq!(receipt.version, 3);
    assert_eq!(store.get("a").unwrap(), b"again");
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    let rebuilt = verify.reconstructed.get("a").unwrap();
    assert_eq!(rebuilt.version, 3);
    assert!(rebuilt.extent.is_some());

    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert_eq!(reopened.get("a").unwrap(), b"again");
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn interrupted_tombstone_relocation_reopens_with_the_deletion_intact() {
    let temp = TempStore::new("tombstone-fault");
    let config = temp.config();
    let mut store = temp.create();
    let victim = tombstone_domain(&mut store);
    let err = store.reclaim_zone(victim, FaultPoint::BeforeVictimReset).unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    drop(store);

    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    for key in ["a", "b", "c", "d", "e", "f", "g", "h"] { assert!(reopened.get(key).is_err()); }
    let verify = reopened.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
}

#[test]
fn rebuild_selects_deletion_over_an_older_value_even_with_a_later_commit() {
    // A stale value can sit in a later generation and carry a larger commit
    // sequence; only the logical version order may decide.  A tombstone at
    // version 2 must delete every value with version <= 2.
    let stale_value = ScannedFrame {
        extent: Extent { zone: 0, offset: 0, physical_len: 512, logical_len: 4, checksum: 0, generation: 5 },
        frame: Frame { kind: FrameKind::Data, commit_seq: 30, version: 1, key: "k".into(), value: b"old!".to_vec(), request_id: "old".into() },
    };
    let tombstone = ScannedFrame {
        extent: Extent { zone: 1, offset: 0, physical_len: 512, logical_len: 0, checksum: 0, generation: 2 },
        frame: Frame { kind: FrameKind::Tombstone, commit_seq: 9, version: 2, key: "k".into(), value: Vec::new(), request_id: "del".into() },
    };
    let rebuilt = rebuild_records(&[stale_value.clone(), tombstone.clone()]);
    let record = rebuilt.get("k").unwrap();
    assert_eq!(record.version, 2);
    assert!(record.extent.is_none(), "the stale value was resurrected");

    // A genuinely newer value (version 3) still supersedes the tombstone.
    let newer_value = ScannedFrame {
        extent: Extent { zone: 2, offset: 0, physical_len: 512, logical_len: 4, checksum: 0, generation: 1 },
        frame: Frame { kind: FrameKind::Data, commit_seq: 12, version: 3, key: "k".into(), value: b"new!".to_vec(), request_id: "new".into() },
    };
    let rebuilt = rebuild_records(&[stale_value, tombstone, newer_value]);
    let record = rebuilt.get("k").unwrap();
    assert_eq!(record.version, 3);
    assert!(record.extent.is_some());
}
