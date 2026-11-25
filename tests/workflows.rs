mod common;

use common::TempStore;
use orbitstripe::{OpenMode, Store};

#[test]
fn append_read_overwrite_delete_and_reopen() {
    let temp = TempStore::new("workflow");
    let config = temp.config();
    let mut store = temp.create();
    let first = store.put("alpha", b"first", "request-1").unwrap();
    assert_eq!(first.version, 1);
    assert_eq!(store.get("alpha").unwrap(), b"first");
    let duplicate = store.put("alpha", b"first", "request-1").unwrap();
    assert!(duplicate.duplicate);
    assert_eq!(duplicate.extent, first.extent);
    let second = store.put("alpha", b"second", "request-2").unwrap();
    assert_eq!(second.version, 2);
    assert_eq!(store.get("alpha").unwrap(), b"second");
    store.checkpoint(orbitstripe::types::FaultPoint::None).unwrap();
    drop(store);

    let mut reopened = Store::open(&temp.root, config.clone(), OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.get("alpha").unwrap(), b"second");
    let deleted = reopened.delete("alpha", "request-3").unwrap();
    assert_eq!(deleted.version, 3);
    assert!(reopened.get("alpha").is_err());
    drop(reopened);

    let mut final_open = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(final_open.get("alpha").is_err());
    let report = final_open.verify().unwrap();
    assert!(report.ok(), "issues: {:?}", report.issues);
}

#[test]
fn max_open_budget_and_rollover_are_visible() {
    let temp = TempStore::new("budget");
    let mut store = temp.create();
    for index in 0..12 {
        let value = vec![index as u8; 180];
        let result = store.put(&format!("key-{index}"), &value, &format!("request-{index}"));
        if result.is_err() { break; }
    }
    let status = store.status();
    assert!(status.zones.iter().filter(|z| z.state == orbitstripe::ZoneState::Open).count() <= 2);
    assert!(status.zones.iter().any(|z| matches!(z.state, orbitstripe::ZoneState::Closed | orbitstripe::ZoneState::Full)));
    assert!(status.zones.iter().all(|z| z.write_pointer <= 4096));
}

#[test]
fn workload_entrypoint_executes_real_operations() {
    let temp = TempStore::new("workload");
    let mut store = temp.create();
    let report = store.run_workload("put a one r1\nput b two r2\nget a\nput a three r3\ndelete b r4\ncheckpoint\n").unwrap();
    assert_eq!(report.operations, 6);
    assert_eq!(report.puts, 3);
    assert_eq!(report.gets, 1);
    assert_eq!(report.deletes, 1);
    assert_eq!(store.get("a").unwrap(), b"three");
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    assert_eq!(store.status().live_segments, 1);
}

