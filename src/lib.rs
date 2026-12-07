//! OrbitStripe is a small, deterministic storage engine for experimenting with
//! zoned sequential-write devices.  Production code deliberately uses only the
//! Rust standard library so a sealed source tree builds without network access.

pub mod append;
pub mod catalog;
pub mod degraded;
pub mod device;
pub mod encoding;
pub mod error;
pub mod reclaim;
pub mod recovery;
pub mod service;
pub mod types;
pub mod verify;

pub use crate::degraded::{
    diagnose, reconcile, repair_journal_tail, AffectedRequest, BlockedKey, Correspondence,
    DegradedReport, KeyTrust, ReconciliationReport, RepairAction, RepairOutcome, RepairPlan,
    RequestKind, RequestVisibility, TruncationBoundary, TrustedKey,
};
pub use crate::error::{Error, Result};
pub use crate::service::{OpenMode, Store, StoreConfig, StoreStatus};
pub use crate::types::{DeviceGeometry, Extent, SegmentRecord, ZoneId, ZoneReport, ZoneState};

