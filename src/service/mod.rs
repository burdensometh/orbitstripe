//! Product-facing store API and workload runner.

use crate::append::{AppendCoordinator, AppendPolicy};
use crate::catalog::Catalog;
use crate::degraded::{self, DegradedReport};
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::reclaim::{self, ReclaimPolicy, ReclaimReport};
use crate::recovery::{recover_catalog, CheckpointStore, Journal, JournalRecord, RecoveryReport};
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
    degraded_report: Option<DegradedReport>,
}

impl Store {
    pub fn create(root: &Path, config: StoreConfig) -> Result<Self> {
        if root.exists() && fs::read_dir(root)?.next().is_some() { return Err(Error::InvalidState(format!("store directory {} is not empty", root.display()))); }
        fs::create_dir_all(root)?;
        let device = ZonedDevice::create(root, config.geometry)?;
        let journal = Journal::create(root)?;
        let catalog = Catalog::new(config.geometry.zone_count);
        let mut store = Self { root: root.to_path_buf(), device, catalog, journal, config, mode: OpenMode::ReadWrite, recovery_report: RecoveryReport::default(), degraded_report: None };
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
        let mut effective = config;
        effective.geometry = geometry;

        match mode {
            OpenMode::DegradedReadOnly => {
                // Explainable checkpoint-only degradation: never fail merely because
                // the journal tail is damaged; the report carries the full diagnosis.
                let (report, catalog) = degraded::diagnose_open(root)?;
                let journal = Journal::open(root, true)?;
                let mut recovery_report = RecoveryReport::default();
                recovery_report.checkpoint_loaded = report.checkpoint.present || report.checkpoint.valid;
                recovery_report.checkpoint_seq = report.checkpoint.seq;
                recovery_report.replayed_commits = report.replay.replayed_commits;
                recovery_report.replayed_relocations = report.replay.replayed_relocations;
                recovery_report.ignored_prepares = report.replay.ignored_prepares;
                recovery_report.device_frames_checked = report.replay.device_frames_checked;
                recovery_report.orphan_frames = report.replay.orphan_frames;
                recovery_report.truncated_journal_tail = report.boundary.as_ref().map(|b| {
                    format!("{} at line {} byte_offset {}: {}", b.kind.as_str(), b.line, b.byte_offset, b.reason)
                });
                Ok(Self { root: root.to_path_buf(), device, catalog, journal, config: effective, mode, recovery_report, degraded_report: Some(report) })
            }
            OpenMode::ReadOnly => {
                let (catalog, recovery_report) = recover_catalog(root, &mut device, effective.tolerate_truncated_journal_tail)?;
                let journal = Journal::open(root, true)?;
                Ok(Self { root: root.to_path_buf(), device, catalog, journal, config: effective, mode, recovery_report, degraded_report: None })
            }
            OpenMode::ReadWrite => {
                // A write-capable open is a safety boundary: the journal must parse
                // strictly and device frames / catalog / commit records must correspond
                // uniquely.  A damaged tail or unresolved ambiguity refuses the open so
                // that an append cannot concatenate onto a torn fragment.  Operators
                // diagnose with DegradedReadOnly, repair the tail, and reconcile.
                let recovered = recover_catalog(root, &mut device, false);
                let (catalog, recovery_report) = match recovered {
                    Ok(value) => value,
                    Err(error) => {
                        return Err(Error::RecoveryConflict(format!(
                            "refusing ReadWrite open for {} because strict journal recovery failed: {error}; \
                             open with OpenMode::DegradedReadOnly (or run `orbitstripe degraded {}`) to see the truncation \
                             boundary, affected requests and trustworthy keys, then run `orbitstripe repair-journal {}` \
                             and `orbitstripe reconcile {}`; write service stays disabled until the three authorities correspond uniquely",
                            root.display(), root.display(), root.display(), root.display()
                        )));
                    }
                };
                let blockers = degraded::read_write_gate(root, &mut device, &catalog, &recovery_report)?;
                if !blockers.is_empty() {
                    return Err(Error::RecoveryConflict(format!(
                        "refusing ReadWrite open for {}: {} correspondence blocker(s); open with OpenMode::DegradedReadOnly \
                         (or run `orbitstripe degraded {}`) for the boundary/affected-request/trustworthy-key report, \
                         then `orbitstripe repair-journal {}` and `orbitstripe reconcile {}`; the store stays degraded \
                         until device frames, catalog and commit records correspond uniquely. First blocker: {}",
                        root.display(), blockers.len(), root.display(), root.display(), root.display(), blockers[0]
                    )));
                }
                let journal = Journal::open(root, false)?;
                Ok(Self { root: root.to_path_buf(), device, catalog, journal, config: effective, mode, recovery_report, degraded_report: None })
            }
        }
    }

    pub fn root(&self) -> &Path { &self.root }
    pub fn mode(&self) -> OpenMode { self.mode }
    pub fn recovery_report(&self) -> &RecoveryReport { &self.recovery_report }
    /// Full explainable degradation report when opened as [`OpenMode::DegradedReadOnly`].
    pub fn degraded_report(&self) -> Option<&DegradedReport> { self.degraded_report.as_ref() }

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
        let frame = self.device.read_frame(extent)?;
        if frame.key != key || frame.version != record.version { return Err(Error::InvalidState(format!("catalog/frame identity mismatch for {key}"))); }
        Ok(frame.value)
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
        reclaim::reclaim_one(&mut self.device, &mut self.catalog, &mut self.journal, &self.config.reclaim_policy, fault)
    }

    pub fn reclaim_zone(&mut self, zone: u32, fault: FaultPoint) -> Result<ReclaimReport> {
        self.ensure_writable()?;
        reclaim::reclaim_zone(&mut self.device, &mut self.catalog, &mut self.journal, zone, fault)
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

    fn ensure_writable(&self) -> Result<()> {
        if self.mode == OpenMode::ReadWrite { return Ok(()); }
        match self.mode {
            OpenMode::DegradedReadOnly => {
                let detail = self.degraded_report.as_ref().map(|report| report.headline.clone())
                    .unwrap_or_else(|| "journal tail or authority correspondence is damaged".to_string());
                Err(Error::ReadOnly(format!(
                    "store is in explainable degraded read-only mode: {detail}; all writes, checkpoints and reclaims are rejected; \
                     repair the journal and run reconciliation before reopening ReadWrite"
                )))
            }
            OpenMode::ReadOnly => Err(Error::ReadOnly("open mode is ReadOnly".into())),
            OpenMode::ReadWrite => Ok(()),
        }
    }
}

