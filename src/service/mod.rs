//! Product-facing store API and workload runner.

use crate::append::{AppendCoordinator, AppendPolicy};
use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::reclaim::{self, ReclaimPolicy, ReclaimReport};
use crate::recovery::{recover_catalog, CheckpointStore, Journal, JournalRecord, RecoveryReport};
use crate::repair::{self, DiagnosisReport, QuarantineReport, RepairReport};
use crate::types::{AppendReceipt, DeviceGeometry, FaultPoint, ZoneReport, ZoneUsage};
use crate::verify::{self, VerifyReport};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenMode { ReadWrite, ReadOnly, DegradedReadOnly }

#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub geometry: DeviceGeometry,
    pub append_policy: AppendPolicy,
    pub reclaim_policy: ReclaimPolicy,
    pub tolerate_truncated_journal_tail: bool,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self { geometry: DeviceGeometry::default(), append_policy: AppendPolicy::default(), reclaim_policy: ReclaimPolicy::default(), tolerate_truncated_journal_tail: true }
    }
}

#[derive(Clone, Debug)]
pub struct StoreStatus {
    pub root: PathBuf,
    pub mode: OpenMode,
    pub last_commit_seq: u64,
    pub mutation_epoch: u64,
    pub live_segments: usize,
    pub deleted_segments: usize,
    pub logical_bytes: u64,
    pub physical_bytes: u64,
    pub dead_bytes: u64,
    pub zones: Vec<ZoneReport>,
    pub usage: Vec<(u32, ZoneUsage)>,
}

#[derive(Clone, Debug, Default)]
pub struct WorkloadReport {
    pub operations: usize,
    pub puts: usize,
    pub gets: usize,
    pub deletes: usize,
    pub reclaims: usize,
    pub bytes_written: u64,
    pub elapsed: Duration,
    pub final_commit_seq: u64,
}

pub struct Store {
    root: PathBuf,
    device: ZonedDevice,
    catalog: Catalog,
    journal: Journal,
    config: StoreConfig,
    mode: OpenMode,
    recovery_report: RecoveryReport,
}

impl Store {
    pub fn create(root: &Path, config: StoreConfig) -> Result<Self> {
        if root.exists() && fs::read_dir(root)?.next().is_some() { return Err(Error::InvalidState(format!("store directory {} is not empty", root.display()))); }
        fs::create_dir_all(root)?;
        let device = ZonedDevice::create(root, config.geometry)?;
        let journal = Journal::create(root)?;
        let catalog = Catalog::new(config.geometry.zone_count);
        let mut store = Self { root: root.to_path_buf(), device, catalog, journal, config, mode: OpenMode::ReadWrite, recovery_report: RecoveryReport::default() };
        store.checkpoint(FaultPoint::None)?;
        Ok(store)
    }

    pub fn open(root: &Path, config: StoreConfig, mode: OpenMode) -> Result<Self> {
        let read_only = mode != OpenMode::ReadWrite;
        let mut device = ZonedDevice::open(root, read_only)?;
        let geometry = device.geometry();
        if config.geometry != DeviceGeometry::default() && config.geometry != geometry {
            return Err(Error::InvalidGeometry(format!("configured {:?} differs from persisted {:?}", config.geometry, geometry)));
        }
        let recovery = recover_catalog(root, &mut device, config.tolerate_truncated_journal_tail);
        let (catalog, recovery_report) = match recovery {
            Ok(value) => value,
            Err(err) if mode == OpenMode::DegradedReadOnly => {
                let checkpoint = CheckpointStore::new(root).load(geometry)?.ok_or_else(|| Error::RecoveryConflict(format!("degraded open has no valid checkpoint: {err}")))?;
                (Catalog::from_snapshot(checkpoint, geometry.zone_count)?, RecoveryReport { checkpoint_loaded: true, truncated_journal_tail: Some(err.to_string()), ..RecoveryReport::default() })
            }
            Err(err) => return Err(err),
        };
        let journal = Journal::open(root, read_only)?;
        let mut effective = config;
        effective.geometry = geometry;
        Ok(Self { root: root.to_path_buf(), device, catalog, journal, config: effective, mode, recovery_report })
    }

    pub fn root(&self) -> &Path { &self.root }
    pub fn mode(&self) -> OpenMode { self.mode }
    pub fn recovery_report(&self) -> &RecoveryReport { &self.recovery_report }

    pub fn put(&mut self, key: &str, value: &[u8], request_id: &str) -> Result<AppendReceipt> { self.put_with_fault(key, value, request_id, FaultPoint::None) }
    pub fn put_with_fault(&mut self, key: &str, value: &[u8], request_id: &str, fault: FaultPoint) -> Result<AppendReceipt> {
        self.ensure_writable()?;
        AppendCoordinator { device: &mut self.device, catalog: &mut self.catalog, journal: &mut self.journal, policy: self.config.append_policy.clone() }.put(key, value, request_id, fault)
    }

    pub fn delete(&mut self, key: &str, request_id: &str) -> Result<AppendReceipt> { self.delete_with_fault(key, request_id, FaultPoint::None) }
    pub fn delete_with_fault(&mut self, key: &str, request_id: &str, fault: FaultPoint) -> Result<AppendReceipt> {
        self.ensure_writable()?;
        AppendCoordinator { device: &mut self.device, catalog: &mut self.catalog, journal: &mut self.journal, policy: self.config.append_policy.clone() }.delete(key, request_id, fault)
    }

    pub fn get(&mut self, key: &str) -> Result<Vec<u8>> {
        let record = self.catalog.lookup(key)?.clone();
        let extent = record.extent.as_ref().unwrap();
        let frame = match self.device.read_frame(extent) {
            Ok(frame) => frame,
            Err(Error::ChecksumMismatch { .. }) => {
                return Err(Error::ExtentCorrupt { key: key.to_string(), zone: extent.zone, offset: extent.offset, reason: "payload checksum mismatch".into() });
            }
            Err(Error::CorruptFrame { zone, offset, reason }) => {
                return Err(Error::ExtentCorrupt { key: key.to_string(), zone, offset, reason });
            }
            Err(err) => return Err(err),
        };
        if frame.key != key || frame.version != record.version { return Err(Error::InvalidState(format!("catalog/frame identity mismatch for {key}"))); }
        Ok(frame.value)
    }

    /// Read-only classification of the current damage: which keys are hit,
    /// whether each is an isolated bad extent or a zone-wide failure, and
    /// which keys have a proven same-version replica available.
    pub fn diagnose(&mut self) -> Result<DiagnosisReport> { repair::diagnose(&mut self.device, &self.catalog) }

    /// Freeze every key whose current extent is damaged and quarantine the
    /// bad extents; zone-scope failures take the zone offline.  Idempotent.
    pub fn quarantine_corruption(&mut self) -> Result<QuarantineReport> {
        self.ensure_writable()?;
        repair::quarantine_corruption(&mut self.device, &mut self.catalog, &mut self.journal)
    }

    /// Repair one frozen key, refusing anything that cannot prove the frozen
    /// version's exact bytes.
    pub fn repair_frozen_key(&mut self, key: &str) -> Result<RepairReport> {
        self.ensure_writable()?;
        repair::repair_frozen_key(&mut self.device, &mut self.catalog, &mut self.journal, key)
    }

    /// Repair every frozen key with a proven replica; keys without proof stay
    /// frozen and are listed in the second return value.
    pub fn repair_all_proven(&mut self) -> Result<(Vec<RepairReport>, Vec<String>)> {
        self.ensure_writable()?;
        repair::repair_all_proven(&mut self.device, &mut self.catalog, &mut self.journal)
    }

    pub fn checkpoint(&mut self, fault: FaultPoint) -> Result<u64> {
        self.ensure_writable()?;
        if fault == FaultPoint::DuringCheckpoint {
            let path = self.root.join(".catalog.chk.new");
            fs::write(path, b"ORBIT-CHECKPOINT|2\npartial")?;
            return Err(Error::FaultInjected(fault.as_str().into()));
        }
        let checksum = CheckpointStore::new(&self.root).save(self.device.geometry(), &self.catalog)?;
        self.journal.append(&JournalRecord::Checkpoint { seq: self.catalog.last_commit_seq(), checksum })?;
        Ok(checksum)
    }

    pub fn reclaim(&mut self) -> Result<ReclaimReport> { self.reclaim_with_fault(FaultPoint::None) }
    pub fn reclaim_with_fault(&mut self, fault: FaultPoint) -> Result<ReclaimReport> {
        self.ensure_writable()?;
        self.ensure_reclaim_safe(None)?;
        reclaim::reclaim_one(&mut self.device, &mut self.catalog, &mut self.journal, &self.config.reclaim_policy, fault)
    }

    pub fn reclaim_zone(&mut self, zone: u32, fault: FaultPoint) -> Result<ReclaimReport> {
        self.ensure_writable()?;
        self.ensure_reclaim_safe(Some(zone))?;
        reclaim::reclaim_zone(&mut self.device, &mut self.catalog, &mut self.journal, zone, fault)
    }

    fn ensure_reclaim_safe(&self, zone: Option<u32>) -> Result<()> {
        for frozen in self.catalog.frozen().values() {
            match zone {
                Some(zone) if frozen.bad_extent.zone != zone => {}
                _ => return Err(Error::KeyFrozen(frozen.key.clone())),
            }
        }
        if let Some(zone) = zone {
            if self.catalog.is_zone_quarantined(zone) { return Err(Error::ZoneQuarantined { zone, reason: "reclaim refused".into() }); }
        }
        Ok(())
    }

    pub fn verify(&mut self) -> Result<VerifyReport> { verify::verify(&mut self.device, &self.catalog) }
    pub fn verify_clean(&mut self) -> Result<VerifyReport> { let report = self.verify()?; verify::require_clean(&report)?; Ok(report) }

    pub fn status(&self) -> StoreStatus {
        let logical_bytes = self.catalog.records().map(|r| r.logical_len()).sum();
        let physical_bytes = self.catalog.zone_usage().values().map(|u| u.physical_bytes).sum();
        let dead_bytes = self.catalog.zone_usage().values().map(|u| u.dead_bytes).sum();
        StoreStatus {
            root: self.root.clone(), mode: self.mode, last_commit_seq: self.catalog.last_commit_seq(), mutation_epoch: self.catalog.mutation_epoch(),
            live_segments: self.catalog.live_count(), deleted_segments: self.catalog.deleted_count(), logical_bytes, physical_bytes, dead_bytes,
            zones: self.device.reports().to_vec(), usage: self.catalog.zone_usage().iter().map(|(z, u)| (*z, u.clone())).collect(),
        }
    }

    pub fn run_workload(&mut self, lines: &str) -> Result<WorkloadReport> {
        let started = Instant::now();
        let mut report = WorkloadReport::default();
        for (index, raw) in lines.lines().enumerate() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') { continue; }
            let mut fields = line.split_whitespace();
            let op = fields.next().unwrap();
            match op {
                "put" => {
                    let key = fields.next().ok_or_else(|| Error::InvalidArgument(format!("workload line {} missing key", index + 1)))?;
                    let value = fields.next().ok_or_else(|| Error::InvalidArgument(format!("workload line {} missing value", index + 1)))?;
                    let request = fields.next().map(str::to_string).unwrap_or_else(|| format!("workload:{}", index + 1));
                    self.put(key, value.as_bytes(), &request)?;
                    report.puts += 1; report.bytes_written += value.len() as u64;
                }
                "get" => {
                    let key = fields.next().ok_or_else(|| Error::InvalidArgument(format!("workload line {} missing key", index + 1)))?;
                    let _ = self.get(key)?; report.gets += 1;
                }
                "delete" => {
                    let key = fields.next().ok_or_else(|| Error::InvalidArgument(format!("workload line {} missing key", index + 1)))?;
                    let request = fields.next().map(str::to_string).unwrap_or_else(|| format!("workload:{}", index + 1));
                    self.delete(key, &request)?; report.deletes += 1;
                }
                "reclaim" => { self.reclaim()?; report.reclaims += 1; }
                "checkpoint" => { self.checkpoint(FaultPoint::None)?; }
                other => return Err(Error::InvalidArgument(format!("workload line {} has unknown operation {other}", index + 1))),
            }
            if fields.next().is_some() { return Err(Error::InvalidArgument(format!("workload line {} has extra fields", index + 1))); }
            report.operations += 1;
        }
        report.elapsed = started.elapsed(); report.final_commit_seq = self.catalog.last_commit_seq();
        Ok(report)
    }

    pub fn mark_zone_offline(&mut self, zone: u32) -> Result<()> { self.ensure_writable()?; self.device.mark_offline(zone) }

    pub fn frozen_keys(&self) -> Vec<String> { self.catalog.frozen().keys().cloned().collect() }
    pub fn quarantined_zones(&self) -> Vec<u32> { self.catalog.zone_quarantine().keys().copied().collect() }
    pub fn quarantine_entries(&self) -> Vec<&crate::catalog::QuarantineEntry> { self.catalog.quarantine().values().collect() }
    pub fn record_version(&self, key: &str) -> Option<u64> { self.catalog.lookup_any(key).map(|record| record.version) }
    pub fn live_extent(&self, key: &str) -> Option<crate::types::Extent> { self.catalog.lookup_any(key).and_then(|record| record.extent.clone()) }

    /// Append an additional relocation copy of a currently published version
    /// without changing the catalog.  This models redundant same-version
    /// history that the repair workflow may use as proven evidence; normal
    /// foreground writes never produce such duplicates.  Intended for tests
    /// and controlled repair tooling.
    pub fn append_redundant_copy(&mut self, key: &str, request_id: &str) -> Result<crate::types::Extent> {
        self.ensure_writable()?;
        let record = self.catalog.lookup(key)?.clone();
        let extent = record.extent.as_ref().unwrap().clone();
        let source = self.device.read_frame(&extent)?;
        if source.key != key || source.version != record.version {
            return Err(Error::InvalidState(format!("frame identity mismatch for {key}")));
        }
        let policy = self.config.append_policy.clone();
        let relocation_seq = self.catalog.next_commit_seq()?;
        let mut coordinator = AppendCoordinator {
            device: &mut self.device, catalog: &mut self.catalog, journal: &mut self.journal, policy,
        };
        coordinator.append_relocated(&source, relocation_seq, request_id.to_string(), extent.zone, FaultPoint::None)
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.mode != OpenMode::ReadWrite { Err(Error::ReadOnly(format!("open mode is {:?}", self.mode))) } else { Ok(()) }
    }
}

