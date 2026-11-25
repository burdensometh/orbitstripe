mod common;

use common::TempStore;
use orbitstripe::types::FaultPoint;
use orbitstripe::{OpenMode, Store};

#[test]
fn prepare_without_device_write_is_ignored() {
    let temp = TempStore::new("prepare-fault");
    let config = temp.config();
    let mut store = temp.create();
    let err = store.put_with_fault("lost", b"never", "r-lost", FaultPoint::AfterJournalPrepare).unwrap_err();
    assert!(err.to_string().contains("fault injected"));
    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert!(reopened.get("lost").is_err());
    assert!(reopened.recovery_report().ignored_prepares >= 1);
    reopened.put("kept", b"value", "r-kept").unwrap();
}

#[test]
fn committed_journal_record_is_replayed_without_checkpoint() {
    let temp = TempStore::new("journal-replay");
    let config = temp.config();
    let mut store = temp.create();
    let err = store.put_with_fault("alpha", b"durable", "r1", FaultPoint::AfterJournalCommit).unwrap_err();
    assert!(err.to_string().contains("after-journal-commit"));
    drop(store);
    let mut reopened = Store::open(&temp.root, config, OpenMode::ReadWrite).unwrap();
    assert_eq!(reopened.get("alpha").unwrap(), b"durable");
    assert_eq!(reopened.recovery_report().replayed_commits, 1);
}

#[test]
fn torn_journal_tail_can_be_classified() {
    let temp = TempStore::new("torn-journal");
    let config = temp.config();
    let mut store = temp.create();
    store.put("alpha", b"one", "r1").unwrap();
    store.checkpoint(FaultPoint::None).unwrap();
    drop(store);
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().append(true).open(temp.root.join("journal.log")).unwrap();
    file.write_all(b"prepare|999|1|1|dead").unwrap();
    drop(file);
    let reopened = Store::open(&temp.root, config, OpenMode::ReadOnly).unwrap();
    assert!(reopened.recovery_report().truncated_journal_tail.is_some());
}

