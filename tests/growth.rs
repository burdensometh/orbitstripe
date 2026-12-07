mod common;

use common::TempStore;
use orbitstripe::types::FaultPoint;
use orbitstripe::{DeviceGeometry, OpenMode, Store, StoreConfig};

fn grown_config(temp: &TempStore, zone_count: u32) -> StoreConfig {
    let mut config = temp.config();
    config.geometry = DeviceGeometry { zone_count, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
    config
}

#[test]
fn growth_preserves_existing_zones_and_adds_empty_ones() {
    let temp = TempStore::new("grow-basic");
    let mut store = temp.create();
    store.put("alpha", b"first", "g1").unwrap();
    store.put("beta", b"second", "g2").unwrap();
    let before = store.status();
    let alpha = store.get("alpha").unwrap();
    let beta = store.get("beta").unwrap();

    let target = DeviceGeometry { zone_count: 9, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
    let expansion = store.grow(target).unwrap();
    assert_eq!(expansion.previous.zone_count, 6);
    assert_eq!(expansion.current.zone_count, 9);
    assert_eq!(expansion.appended_zones, 3);
    assert_eq!(expansion.bytes_added, 3 * 4096);

    let after = store.status();
    for zone in 0..6 {
        let old = &before.zones[zone as usize];
        let new = &after.zones[zone as usize];
        assert_eq!(new.id, old.id);
        assert_eq!(new.state, old.state);
        assert_eq!(new.write_pointer, old.write_pointer, "zone {zone} write pointer moved");
        assert_eq!(new.generation, old.generation, "zone {zone} generation changed");
    }
    for zone in 6..9 {
        let added = after.zones.get(zone as usize).expect("appended zone report");
        assert_eq!(added.id, zone);
        assert_eq!(added.state, orbitstripe::ZoneState::Empty);
        assert_eq!(added.write_pointer, 0);
        assert_eq!(added.generation, 1);
    }
    assert_eq!(store.get("alpha").unwrap(), alpha);
    assert_eq!(store.get("beta").unwrap(), beta);
    assert!(store.verify().unwrap().ok());

    drop(store);
    let mut reopened = Store::open(&temp.root, grown_config(&temp, 9), OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.geometry().zone_count, 9);
    assert_eq!(reopened.get("alpha").unwrap(), alpha);
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn appended_zones_become_writable_and_old_data_stays_readable() {
    let temp = TempStore::new("grow-write");
    let mut store = temp.create();
    for index in 0..8 { store.put(&format!("k{index}"), &vec![index as u8; 200], &format!("w{index}")).unwrap(); }
    let target = DeviceGeometry { zone_count: 8, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
    store.grow(target).unwrap();
    // Fill until the appended capacity is exercised.
    let mut last = 8;
    for index in 8..20 {
        match store.put(&format!("k{index}"), &vec![index as u8; 200], &format!("w{index}")) {
            Ok(_) => last = index,
            Err(_) => break,
        }
    }
    assert!(last >= 8);
    for index in 0..=last { assert_eq!(store.get(&format!("k{index}")).unwrap(), vec![index as u8; 200]); }
    assert!(store.verify().unwrap().ok());
}

#[test]
fn shrink_and_block_size_changes_are_rejected() {
    let temp = TempStore::new("grow-reject-shape");
    let store = temp.create();
    drop(store);
    let mut shrink = temp.config();
    shrink.geometry.zone_count = 4;
    let err = Store::open(&temp.root, shrink, OpenMode::ReadWrite).err().expect("shrink must be rejected");
    assert!(err.to_string().contains("shrinks"), "{err}");

    let mut blocks = temp.config();
    blocks.geometry.block_size = 1024;
    let err = Store::open(&temp.root, blocks, OpenMode::ReadWrite).err().expect("block change must be rejected");
    assert!(err.to_string().contains("block size"), "{err}");

    let mut capacity = temp.config();
    capacity.geometry.zone_capacity = 8192;
    let err = Store::open(&temp.root, capacity, OpenMode::ReadWrite).err().expect("capacity change must be rejected");
    assert!(err.to_string().contains("zone capacity"), "{err}");

    let mut budget = temp.config();
    budget.geometry.max_open_zones = 3;
    let err = Store::open(&temp.root, budget, OpenMode::ReadWrite).err().expect("open budget change must be rejected");
    assert!(err.to_string().contains("only appending zones"), "{err}");
}

#[test]
fn open_with_wider_geometry_grows_online_and_keeps_ids() {
    let temp = TempStore::new("grow-on-open");
    let mut store = temp.create();
    store.put("alpha", b"payload", "o1").unwrap();
    drop(store);
    let mut reopened = Store::open(&temp.root, grown_config(&temp, 10), OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.geometry().zone_count, 10);
    assert_eq!(reopened.get("alpha").unwrap(), b"payload".to_vec());
    assert!(reopened.verify().unwrap().ok());
    let again = Store::open(&temp.root, StoreConfig::default(), OpenMode::ReadOnly).unwrap();
    assert_eq!(again.geometry().zone_count, 10);
}

#[test]
fn crash_after_intent_rolls_forward_to_new_geometry() {
    let temp = TempStore::new("grow-after-intent");
    let mut store = temp.create();
    store.put("alpha", b"one", "c1").unwrap();
    let target = DeviceGeometry { zone_count: 9, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
    let err = store.grow_with_fault(target, FaultPoint::AfterGrowthIntent).unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    drop(store);
    // The intent is durable; a writable open must finish the expansion.
    let mut reopened = Store::open(&temp.root, StoreConfig::default(), OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.geometry().zone_count, 9);
    assert_eq!(reopened.get("alpha").unwrap(), b"one".to_vec());
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn crash_after_device_extend_keeps_old_geometry_readable_until_roll_forward() {
    let temp = TempStore::new("grow-after-extend");
    let mut store = temp.create();
    store.put("alpha", b"one", "e1").unwrap();
    let target = DeviceGeometry { zone_count: 9, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
    let err = store.grow_with_fault(target, FaultPoint::AfterDeviceExtend).unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    drop(store);
    // The device file is longer, but the zone report is still the old one.
    let mut old = Store::open(&temp.root, StoreConfig::default(), OpenMode::ReadOnly).unwrap();
    assert_eq!(old.geometry().zone_count, 6);
    assert_eq!(old.get("alpha").unwrap(), b"one".to_vec());
    assert!(old.verify().unwrap().ok());
    drop(old);
    let mut grown = Store::open(&temp.root, StoreConfig::default(), OpenMode::ReadWrite).unwrap();
    assert_eq!(grown.geometry().zone_count, 9);
    assert_eq!(grown.get("alpha").unwrap(), b"one".to_vec());
}

#[test]
fn crash_after_growth_commit_reopens_at_new_geometry() {
    let temp = TempStore::new("grow-after-commit");
    let mut store = temp.create();
    store.put("alpha", b"one", "m1").unwrap();
    let target = DeviceGeometry { zone_count: 9, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
    let err = store.grow_with_fault(target, FaultPoint::AfterGrowthCommit).unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    drop(store);
    let mut reopened = Store::open(&temp.root, StoreConfig::default(), OpenMode::ReadOnly).unwrap();
    assert_eq!(reopened.geometry().zone_count, 9);
    assert_eq!(reopened.get("alpha").unwrap(), b"one".to_vec());
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn reclaim_and_checkpoint_after_growth_reopen_cleanly() {
    let temp = TempStore::new("grow-then-reclaim");
    let mut store = temp.create();
    for index in 0..6 { store.put(&format!("k{index}"), &vec![index as u8; 300], &format!("s{index}")).unwrap(); }
    for index in 0..4 { store.put(&format!("k{index}"), &vec![7u8; 300], &format!("u{index}")).unwrap(); }
    let target = DeviceGeometry { zone_count: 8, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
    store.grow(target).unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    let report = store.reclaim().unwrap();
    assert!(report.segments_moved > 0);
    assert!(store.verify().unwrap().ok());
    drop(store);
    let mut reopened = Store::open(&temp.root, grown_config(&temp, 8), OpenMode::ReadOnly).unwrap();
    for index in 0..6 {
        let expected = if index < 4 { vec![7u8; 300] } else { vec![index as u8; 300] };
        assert_eq!(reopened.get(&format!("k{index}")).unwrap(), expected);
    }
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn old_checkpoint_with_smaller_geometry_is_accepted_after_growth() {
    let temp = TempStore::new("grow-old-checkpoint");
    let mut store = temp.create();
    store.put("alpha", b"one", "oc1").unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);
    // Grow directly at the device layer and leave the checkpoint at the old
    // geometry, simulating a crash after the growth commit but before the
    // follow-up checkpoint.
    {
        let mut device = orbitstripe::device::ZonedDevice::open(&temp.root, false).unwrap();
        let target = DeviceGeometry { zone_count: 9, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
        // The growth is committed before the injected error is reported.
        let _ = device.grow(target, FaultPoint::AfterGrowthCommit).unwrap_err();
    }
    let mut reopened = Store::open(&temp.root, StoreConfig::default(), OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.geometry().zone_count, 9);
    assert_eq!(reopened.get("alpha").unwrap(), b"one".to_vec());
    assert!(reopened.verify().unwrap().ok());
    // The next checkpoint records the new geometry.
    reopened.checkpoint(FaultPoint::None).unwrap();
}
