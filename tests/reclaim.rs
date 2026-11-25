mod common;

use common::TempStore;
use orbitstripe::types::FaultPoint;
use orbitstripe::{OpenMode, Store};

#[test]
fn reclaim_moves_live_records_then_resets_victim() {
    let temp = TempStore::new("reclaim");
    let config = temp.config();
    let mut store = temp.create();
    for index in 0..6 { store.put(&format!("k{index}"), &vec![index as u8; 300], &format!("seed-{index}")).unwrap(); }
    for index in 0..4 { store.put(&format!("k{index}"), &vec![9u8; 300], &format!("update-{index}")).unwrap(); }
    let before: Vec<_> = (0..6).map(|i| (format!("k{i}"), store.get(&format!("k{i}")).unwrap())).collect();
    let report = store.reclaim().unwrap();
    assert!(report.segments_moved > 0);
    assert!(report.reset_generation > 1);
    for (key, value) in before { assert_eq!(store.get(&key).unwrap(), value); }
    let verify = store.verify().unwrap();
    assert!(verify.ok(), "issues: {:?}", verify.issues);
    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(reopened.verify().unwrap().ok());
}

#[test]
fn interrupted_relocation_does_not_publish_partial_mapping() {
    let temp = TempStore::new("reclaim-fault");
    let mut store = temp.create();
    for index in 0..6 { store.put(&format!("k{index}"), &vec![index as u8; 300], &format!("seed-{index}")).unwrap(); }
    for index in 0..3 { store.put(&format!("k{index}"), &vec![8u8; 300], &format!("update-{index}")).unwrap(); }
    let before = store.get("k3").unwrap();
    let err = store.reclaim_with_fault(FaultPoint::BeforeCatalogRelocateCommit).unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    assert_eq!(store.get("k3").unwrap(), before);
}

