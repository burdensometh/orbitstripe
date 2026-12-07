mod common;

use common::TempStore;
use orbitstripe::types::FaultPoint;
use orbitstripe::{DeviceGeometry, Error, OpenMode, Store, StoreConfig};
use std::collections::BTreeMap;

fn config(zones: u32, capacity: u64, block: u32, max_open: u32, reserve_empty: u32) -> StoreConfig {
    let mut config = StoreConfig::default();
    config.geometry = DeviceGeometry {
        zone_count: zones,
        zone_capacity: capacity,
        block_size: block,
        max_open_zones: max_open,
    };
    config.append_policy.reserve_empty_zones = reserve_empty;
    config.reclaim_policy.minimum_dead_bytes = 1;
    config.reclaim_policy.minimum_garbage_ratio_millis = 1;
    config
}

/// 512-byte-aligned frames with ~300 byte values in a 4096-byte zone:
/// every frame is exactly one block-slot and a zone holds eight frames.
fn value_300(tag: u8) -> Vec<u8> {
    vec![tag; 300]
}

/// Build the fixture used by the baseline reclaim tests: six keys seeded into
/// zone 0 (six frames), then k0..k3 overwritten.  k0/k1 fill zone 0; k2/k3
/// land in zone 1.  Zone 0 is the garbage-rich victim with four live extents
/// (k0, k1, k4, k5) totalling 2048 physical bytes.
fn build_mixed_fixture(store: &mut Store) {
    for index in 0..6u32 {
        store
            .put(
                &format!("k{index}"),
                &value_300(index as u8),
                &format!("seed-{index}"),
            )
            .unwrap();
    }
    for index in 0..4u32 {
        store
            .put(
                &format!("k{index}"),
                &value_300(9),
                &format!("update-{index}"),
            )
            .unwrap();
    }
}

fn expected_fixture_values() -> BTreeMap<String, Vec<u8>> {
    let mut expected = BTreeMap::new();
    for index in 0..4u32 {
        expected.insert(format!("k{index}"), value_300(9));
    }
    for index in 4..6u32 {
        expected.insert(format!("k{index}"), value_300(index as u8));
    }
    expected
}

#[test]
fn lease_holdout_blocks_foreground_from_promised_capacity_and_cancel_returns_it() {
    let temp = TempStore::new("lease-holdout");
    // 3 zones x 4096, one open-zone budget, no legacy count reserve: the
    // reservation holdout is the only capacity guard under test.
    let config = config(3, 4096, 512, 2, 0);
    let mut store = Store::create(&temp.root, config.clone()).unwrap();

    // Zone 0: eight 512-byte frames (keys v0..v7) -> full, all live.
    for index in 0..8u32 {
        store
            .put(
                &format!("v{index}"),
                &value_300(index as u8),
                &format!("v-req-{index}"),
            )
            .unwrap();
    }
    // Zone 1: four frames (w0..w3), write pointer at 2048, still open.
    for index in 0..4u32 {
        store
            .put(
                &format!("w{index}"),
                &value_300((index + 10) as u8),
                &format!("w-req-{index}"),
            )
            .unwrap();
    }
    assert_eq!(store.status().zones[0].write_pointer, 4096);
    assert_eq!(store.status().zones[1].write_pointer, 2048);

    // Reserve a reclaim of zone 0.  Its eight 512-byte moves pack four into
    // zone 1's 2048-byte remnant and four into empty zone 2.
    let lease = store.begin_reclaim_zone(0).unwrap();
    let seq = lease.seq();
    assert_eq!(lease.victim(), 0);
    assert_eq!(lease.required_bytes(), 4096);
    assert_eq!(lease.reserved_bytes(), 4096);
    let status = store.status();
    assert_eq!(status.reserved_bytes, 4096);
    assert_eq!(status.active_reservation_seq, Some(seq));
    assert_eq!(store.active_reservation().unwrap().seq, seq);

    // A 3072-byte frame cannot fit in the space left outside the holdout
    // (zone 1: 2048 free - 2048 held = 0; zone 2: 4096 - 2048 held = 2048).
    // The foreground write must be rejected as capacity promised to reclaim.
    let big_value = vec![0xabu8; 2800]; // frame physical length 3072 after alignment
    let err = store
        .put("big-probe", &big_value, "big-probe-req")
        .unwrap_err();
    match err {
        Error::CapacityReserved {
            seq: got,
            reserved_bytes,
            available_bytes,
        } => {
            assert_eq!(got, seq);
            assert_eq!(reserved_bytes, 4096);
            assert_eq!(available_bytes, 2048, "only zone 2's unheld half is usable");
        }
        other => panic!("expected CapacityReserved, got {other}"),
    }
    // The promised frontier must not have been touched by the rejected write.
    assert_eq!(store.status().zones[1].write_pointer, 2048);
    assert_eq!(store.status().zones[2].write_pointer, 0);
    assert_eq!(
        store.status().reserved_bytes,
        4096,
        "reservation stays active after a blocked write"
    );

    // Cancel: the durable release record + registry release return the quota.
    store.cancel_reclaim(lease).unwrap();
    let status = store.status();
    assert_eq!(status.reserved_bytes, 0);
    assert_eq!(status.active_reservation_seq, None);
    assert!(store.active_reservation().is_none());

    // The same write now places into zone 2 (holdout gone) and succeeds.
    let receipt = store
        .put("big-probe", &big_value, "big-probe-req-2")
        .unwrap();
    assert!(receipt.extent.is_some());
    let report = store.verify().unwrap();
    assert!(
        report.ok(),
        "verify after cancel+write: {:?}",
        report.issues
    );
}

#[test]
fn lease_completion_coexists_with_foreground_writes_and_preserves_values() {
    let temp = TempStore::new("lease-complete");
    let config = config(6, 4096, 512, 2, 1);
    let mut store = Store::create(&temp.root, config.clone()).unwrap();
    build_mixed_fixture(&mut store);
    let before = expected_fixture_values();
    for (key, value) in &before {
        assert_eq!(&store.get(key).unwrap(), value);
    }

    let lease = store.begin_reclaim_zone(0).unwrap();
    assert_eq!(lease.victim(), 0);
    assert_eq!(lease.required_bytes(), 2048);
    assert_eq!(
        lease.reserved_bytes(),
        2048,
        "four live extents x 512 bytes"
    );

    // Foreground writes may use capacity ABOVE the holdout.  Zone 1 has 3072
    // free and 2048 held, so a 512-byte write lands there at offset 1024 and
    // leaves exactly the 2048 bytes the four moves need.
    store.put("k9", b"lease-interleaved", "lease-fg-1").unwrap();
    assert_eq!(store.status().zones[1].write_pointer, 1536);
    assert_eq!(store.status().reserved_bytes, 2048);

    // Completing the lease moves k0,k1,k4,k5 into zone 1's remaining 2048 and
    // resets victim zone 0.
    let report = store.complete_reclaim(lease).unwrap();
    assert_eq!(report.victim, 0);
    assert_eq!(report.segments_moved, 4);
    assert_eq!(report.physical_bytes_written, 2048);
    assert!(report.reset_generation > 1);
    assert_eq!(store.status().reserved_bytes, 0);

    for (key, value) in &before {
        assert_eq!(&store.get(key).unwrap(), value, "value lost for {key}");
    }
    assert_eq!(store.get("k9").unwrap(), b"lease-interleaved");
    let verify = store.verify_clean().unwrap();
    assert_eq!(verify.error_count(), 0);

    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    reopened.verify_clean().unwrap();
    for (key, value) in &before {
        assert_eq!(
            &reopened.get(key).unwrap(),
            value,
            "reopened value lost for {key}"
        );
    }
    assert_eq!(reopened.get("k9").unwrap(), b"lease-interleaved");
}

#[test]
fn cancel_is_durable_and_reopen_sees_released_reservation() {
    let temp = TempStore::new("lease-cancel-durable");
    let config = config(6, 4096, 512, 2, 1);
    let mut store = Store::create(&temp.root, config.clone()).unwrap();
    build_mixed_fixture(&mut store);

    let lease = store.begin_reclaim().unwrap();
    let seq = lease.seq();
    assert!(lease.required_bytes() > 0);
    store.cancel_reclaim(lease).unwrap();
    assert_eq!(store.status().reserved_bytes, 0);
    // Capacity is usable again immediately.
    store
        .put("after-cancel", b"ok", "after-cancel-req")
        .unwrap();

    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    let recovery = reopened.recovery_report();
    assert!(
        recovery.reservations_seen >= 1,
        "reserve record must survive reopen"
    );
    assert!(
        recovery
            .unfinished_reservations
            .iter()
            .all(|r| r.seq != seq),
        "cancelled reservation {seq} must not be recovered as unfinished: {:?}",
        recovery.unfinished_reservations
    );
    reopened.verify_clean().unwrap();
    assert_eq!(reopened.get("after-cancel").unwrap(), b"ok");
}

#[test]
fn interrupted_reclaim_releases_reservation_and_store_stays_verifiable() {
    for fault in [
        FaultPoint::AfterRelocateOne,
        FaultPoint::BeforeCatalogRelocateCommit,
    ] {
        let label = match fault {
            FaultPoint::AfterRelocateOne => "fault-move-one",
            FaultPoint::BeforeCatalogRelocateCommit => "fault-before-commit",
            _ => unreachable!(),
        };
        let temp = TempStore::new(label);
        let config = config(6, 4096, 512, 2, 1);
        let mut store = Store::create(&temp.root, config.clone()).unwrap();
        build_mixed_fixture(&mut store);
        let before = expected_fixture_values();

        let err = store.reclaim_with_fault(fault).unwrap_err();
        assert!(
            err.to_string().contains("fault injected"),
            "unexpected error: {err}"
        );
        // The reservation is released with the failed transaction.
        assert_eq!(store.status().reserved_bytes, 0);
        assert!(store.active_reservation().is_none());
        // Current values are untouched (catalog swap only happens at commit).
        for (key, value) in &before {
            assert_eq!(&store.get(key).unwrap(), value);
        }
        // The partial copies are reconciled as orphan garbage and the scoped
        // verifier must report a clean store in the same process.
        let report = store.verify_clean().unwrap();
        assert_eq!(
            report.error_count(),
            0,
            "live verify after {fault:?}: {:?}",
            report.issues
        );

        // The store keeps making progress after the failure.
        store
            .put("post-fault", b"still-progressing", "post-fault-req")
            .unwrap();
        let follow_up = store.reclaim();
        assert!(
            follow_up.is_ok(),
            "follow-up reclaim must succeed after abort: {follow_up:?}"
        );
        store.verify_clean().unwrap();
        for (key, value) in &before {
            assert_eq!(&store.get(key).unwrap(), value);
        }

        drop(store);
        let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
        let recovery = reopened.recovery_report();
        assert!(
            recovery
                .unfinished_reservations
                .iter()
                .any(|r| r.move_records >= 1),
            "reopen must recover the unfinished {fault:?} reservation: {:?}",
            recovery.unfinished_reservations
        );
        assert!(recovery
            .aborted_reclaim_seqs
            .contains(&recovery.unfinished_reservations[0].seq));
        reopened.verify_clean().unwrap();
        for (key, value) in &before {
            assert_eq!(
                &reopened.get(key).unwrap(),
                value,
                "post-reopen value lost for {key}"
            );
        }
        assert_eq!(reopened.get("post-fault").unwrap(), b"still-progressing");

        // A reclaim on the reopened store completes and verifies.
        let _ = reopened.reclaim().unwrap();
        reopened.verify_clean().unwrap();
        drop(reopened);
        let mut ro = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
        ro.verify_clean().unwrap();
    }
}

#[test]
fn relocation_still_respects_max_open_zone_quota() {
    let temp = TempStore::new("max-open-one");
    let config = config(6, 4096, 512, 1, 1);
    let mut store = Store::create(&temp.root, config).unwrap();
    build_mixed_fixture(&mut store);
    let before = expected_fixture_values();

    let report = store.reclaim_zone(0, FaultPoint::None).unwrap();
    assert_eq!(report.segments_moved, 4);
    // No operation may ever hold more than the configured open budget; the
    // device enforces this on every open and would have errored otherwise.
    let open_count = store
        .status()
        .zones
        .iter()
        .filter(|z| z.state == orbitstripe::ZoneState::Open)
        .count();
    assert!(open_count <= 1);
    store.verify_clean().unwrap();
    for (key, value) in &before {
        assert_eq!(&store.get(key).unwrap(), value);
    }
}

#[test]
fn impossible_victim_plan_fails_before_any_transaction_record() {
    let temp = TempStore::new("impossible-plan");
    // Four zones of 8192 with 1024-byte frames: 32 distinct keys fill every
    // zone completely with live data, leaving no destination for a victim's
    // copies.  The planner must reject the reclaim up front.
    let config = config(4, 8192, 512, 2, 0);
    let mut store = Store::create(&temp.root, config.clone()).unwrap();
    let value = vec![7u8; 760]; // 64 + 2 + 760 + request -> aligned 1024
    for index in 0..32u32 {
        store
            .put(
                &format!("distinct-{index:02}"),
                &value,
                &format!("d-req-{index:02}"),
            )
            .unwrap();
    }
    assert_eq!(
        store
            .status()
            .zones
            .iter()
            .filter(|z| z.state == orbitstripe::ZoneState::Empty)
            .count(),
        0
    );

    let err = store.begin_reclaim_zone(0).unwrap_err();
    assert!(
        err.to_string().contains("no destination"),
        "expected planning failure, got {err}"
    );
    // No reservation was installed and no reclaim-reserve journal record was
    // written: the failed attempt is invisible to recovery as a reservation.
    assert_eq!(store.status().reserved_bytes, 0);
    drop(store);
    let reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert_eq!(reopened.recovery_report().reservations_seen, 0);
    assert!(reopened
        .recovery_report()
        .unfinished_reservations
        .is_empty());
}

#[test]
fn near_full_overwrite_load_advances_and_never_loses_current_values() {
    let temp = TempStore::new("near-full-stress");
    let config = config(6, 4096, 512, 2, 1);
    let mut store = Store::create(&temp.root, config.clone()).unwrap();
    let keys: Vec<String> = (0..12).map(|i| format!("key-{i:02}")).collect();
    let mut expected: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut request = 0u64;
    let mut reclaims = 0u32;
    let mut successful_writes = 0u64;
    const WAVES: u32 = 14;

    // Initial seed wave.
    for (i, key) in keys.iter().enumerate() {
        request += 1;
        let value = format!("seed-{i}-{request:06}-bbbbbbbbbbbbbbbbbbbb");
        store
            .put(key, value.as_bytes(), &format!("stress-{request}"))
            .unwrap();
        expected.insert(key.clone(), value.into_bytes());
        successful_writes += 1;
    }

    for wave in 0..WAVES {
        for (i, key) in keys.iter().enumerate() {
            request += 1;
            let value = format!("wave-{wave:02}-key-{i:02}-req-{request:08}-cccccccccccccccc");
            let request_id = format!("stress-{request}");
            let mut attempts = 0u32;
            loop {
                match store.put(key, value.as_bytes(), &request_id) {
                    Ok(_) => {
                        expected.insert(key.clone(), value.as_bytes().to_vec());
                        successful_writes += 1;
                        break;
                    }
                    Err(err) => {
                        attempts += 1;
                        assert!(
                            attempts <= 24,
                            "key {key} wave {wave} did not converge: {err}"
                        );
                        let report = store.reclaim().unwrap_or_else(|reclaim_err| {
                            panic!("reclaim failed under pressure for {key} wave {wave}: reclaim={reclaim_err}; put={err}")
                        });
                        reclaims += 1;
                        assert!(report.reset_generation >= 1);
                    }
                }
            }
        }
        // Every current value must be readable and exactly match the latest write.
        for key in &keys {
            let actual = store
                .get(key)
                .unwrap_or_else(|err| panic!("get {key} at wave {wave}: {err}"));
            assert_eq!(
                actual.as_slice(),
                expected[key].as_slice(),
                "current value diverged for {key} at wave {wave}"
            );
        }
        if wave % 4 == 3 {
            store.checkpoint(FaultPoint::None).unwrap();
        }
        let verify = store.verify_clean().unwrap();
        assert_eq!(
            verify.error_count(),
            0,
            "live verify at wave {wave}: {:?}",
            verify.issues
        );
    }

    assert!(
        reclaims > 10,
        "the workload must actually drive reclamation, got {reclaims}"
    );
    assert_eq!(
        successful_writes,
        keys.len() as u64 + (keys.len() as u64 * WAVES as u64)
    );
    let final_verify = store.verify_clean().unwrap();
    assert!(final_verify.ok());
    drop(store);

    // Reopen on the same geometry and re-verify both authorities.
    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    let report = reopened.verify_clean().unwrap();
    assert_eq!(
        report.error_count(),
        0,
        "reopen verify: {:?}",
        report.issues
    );
    for key in &keys {
        let actual = reopened.get(key).unwrap();
        assert_eq!(
            actual.as_slice(),
            expected[key].as_slice(),
            "post-reopen value lost for {key}"
        );
    }
    // A further overwrite wave on the reopened store keeps advancing; the
    // store may sit at the foreground reserve boundary after the prior wave,
    // so drive reclaim on space pressure exactly like the main loop.
    for (i, key) in keys.iter().enumerate() {
        request += 1;
        let value = format!("post-reopen-{i}-{request}-dddddddddddddddddddd");
        let request_id = format!("stress-{request}");
        let mut attempts = 0;
        loop {
            match reopened.put(key, value.as_bytes(), &request_id) {
                Ok(_) => {
                    expected.insert(key.clone(), value.into_bytes());
                    break;
                }
                Err(_) => {
                    attempts += 1;
                    assert!(attempts <= 24, "post-reopen key {key} did not converge");
                    reopened.reclaim().unwrap();
                }
            }
        }
    }
    reopened.verify_clean().unwrap();
    for key in &keys {
        assert_eq!(
            reopened.get(key).unwrap().as_slice(),
            expected[key].as_slice()
        );
    }
    drop(reopened);

    let mut read_only = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    read_only.verify_clean().unwrap();
}

#[test]
fn post_commit_reset_window_fault_recovers_and_later_reset_finishes() {
    let temp = TempStore::new("fault-before-reset");
    let config = config(6, 4096, 512, 2, 1);
    let mut store = Store::create(&temp.root, config.clone()).unwrap();
    build_mixed_fixture(&mut store);
    let before = expected_fixture_values();

    // The catalog swap is durable and committed; only the victim reset is
    // skipped by the fault.  The reservation must already be released.
    let err = store
        .reclaim_with_fault(FaultPoint::BeforeVictimReset)
        .unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    assert_eq!(store.status().reserved_bytes, 0);
    for (key, value) in &before {
        assert_eq!(&store.get(key).unwrap(), value);
    }
    // The committed relocation is authoritative even though the victim was not
    // reset yet; verification must be clean in the live process.
    store.verify_clean().unwrap();
    drop(store);

    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    reopened.verify_clean().unwrap();
    for (key, value) in &before {
        assert_eq!(&reopened.get(key).unwrap(), value);
    }
    // The still-unreset victim now has no live references; reclaiming it again
    // moves zero segments and performs the pending reset, after which the store
    // is still fully verifiable.
    let report = reopened.reclaim_zone(0, FaultPoint::None).unwrap();
    assert_eq!(report.victim, 0);
    reopened.verify_clean().unwrap();
    for (key, value) in &before {
        assert_eq!(&reopened.get(key).unwrap(), value);
    }
    drop(reopened);
    let mut ro = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    ro.verify_clean().unwrap();
}

#[test]
fn reservation_ledger_supports_repeated_lease_cycles() {
    let temp = TempStore::new("lease-cycles");
    let config = config(6, 4096, 512, 2, 1);
    let mut store = Store::create(&temp.root, config.clone()).unwrap();
    build_mixed_fixture(&mut store);
    let before = expected_fixture_values();

    // First lease completes: zone 0's four live extents move into zone 1 and
    // zone 0 is reset to empty.
    let lease = store.begin_reclaim_zone(0).unwrap();
    let first_seq = lease.seq();
    let report = store.complete_reclaim(lease).unwrap();
    assert_eq!(report.segments_moved, 4);
    assert_eq!(store.status().reserved_bytes, 0);

    // Create fresh garbage in zone 1 by overwriting k0/k1 with identical
    // current bytes (new versions/frames).  The two 512-byte frames fill
    // zone 1's remaining frontier and leave two dead frames there.
    store.put("k0", &value_300(9), "cycle-overwrite-0").unwrap();
    store.put("k1", &value_300(9), "cycle-overwrite-1").unwrap();
    assert_eq!(store.status().zones[1].state, orbitstripe::ZoneState::Full);

    // A second lease targets zone 1 explicitly, gets a fresh sequence, and is
    // cancelled: the holdout must return and the victim must be untouched.
    let lease2 = store.begin_reclaim_zone(1).unwrap();
    let second_seq = lease2.seq();
    assert!(second_seq > first_seq, "sequences must not be reused: {second_seq} <= {first_seq}");
    assert_eq!(lease2.victim(), 1);
    store.cancel_reclaim(lease2).unwrap();
    assert_eq!(store.status().reserved_bytes, 0);
    assert_eq!(store.status().zones[1].write_pointer, 4096, "cancel must not move or reset the victim");

    // A new lease on the same victim can now be taken and completed; its
    // sequence is newer than the cancelled reservation's.
    let lease3 = store.begin_reclaim_zone(1).unwrap();
    assert!(lease3.seq() > second_seq);
    let report3 = store.complete_reclaim(lease3).unwrap();
    assert_eq!(report3.victim, 1);
    assert_eq!(report3.segments_moved, 6, "k0..k5 all current in zone 1");
    assert!(report3.reset_generation >= 2);
    store.verify_clean().unwrap();
    for (key, value) in &before {
        assert_eq!(&store.get(key).unwrap(), value);
    }

    // Reopen: the whole multi-cycle history (including the cancelled reserve
    // and the two completed reclaims) must recover cleanly.
    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    reopened.verify_clean().unwrap();
    for (key, value) in &before {
        assert_eq!(&reopened.get(key).unwrap(), value);
    }
}

