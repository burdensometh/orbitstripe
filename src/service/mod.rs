//! Product-facing store API and workload runner.

use crate::append::{AppendCoordinator, AppendPolicy};
use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::reclaim::{self, ReclaimAbortReport, ReclaimPolicy, ReclaimReport, ReclaimTxnStatus};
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
    pub reclaim: Option<ReclaimTxnStatus>,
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
        self.catalog.ensure_no_active_reclaim()?;
        AppendCoordinator { device: &mut self.device, catalog: &mut self.catalog, journal: &mut self.journal, policy: self.config.append_policy.clone() }.put(key, value, request_id, fault)
    }

    pub fn delete(&mut self, key: &str, request_id: &str) -> Result<AppendReceipt> { self.delete_with_fault(key, request_id, FaultPoint::None) }
    pub fn delete_with_fault(&mut self, key: &str, request_id: &str, fault: FaultPoint) -> Result<AppendReceipt> {
        self.ensure_writable()?;
        self.catalog.ensure_no_active_reclaim()?;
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

    /// Open a durable reclaim transaction against the highest-score victim.
    pub fn reclaim_begin(&mut self) -> Result<ReclaimTxnStatus> {
        self.ensure_writable()?;
        let victim = reclaim::candidates(&self.device, &self.catalog, &self.config.reclaim_policy).into_iter().next()
            .ok_or_else(|| Error::ReclaimUnavailable("no zone meets the garbage threshold".into()))?.zone;
        reclaim::begin_reclaim(&mut self.device, &mut self.catalog, &mut self.journal, victim)
    }

    /// Open a durable reclaim transaction against an explicit victim zone.
    pub fn reclaim_begin_zone(&mut self, victim: u32) -> Result<ReclaimTxnStatus> {
        self.ensure_writable()?;
        reclaim::begin_reclaim(&mut self.device, &mut self.catalog, &mut self.journal, victim)
    }

    /// Copy remaining live victim frames; safe to call repeatedly, including
    /// after reopening a store that crashed mid-move.
    pub fn reclaim_continue(&mut self, fault: FaultPoint) -> Result<ReclaimTxnStatus> {
        self.ensure_writable()?;
        let seq = self.require_reclaim()?.seq;
        reclaim::drive_moves(&mut self.device, &mut self.catalog, &mut self.journal, seq, fault)
    }

    /// Publish the all-or-nothing mapping switch once every move is durable.
    pub fn reclaim_commit(&mut self, fault: FaultPoint) -> Result<ReclaimTxnStatus> {
        self.ensure_writable()?;
        let seq = self.require_reclaim()?.seq;
        reclaim::commit_reclaim(&mut self.device, &mut self.catalog, &mut self.journal, seq, fault)
    }

    /// Reset the committed victim; refused while references remain.
    pub fn reclaim_finish_reset(&mut self, fault: FaultPoint) -> Result<ReclaimReport> {
        self.ensure_writable()?;
        let seq = self.require_reclaim()?.seq;
        reclaim::finish_reset(&mut self.device, &mut self.catalog, &mut self.journal, seq, fault)
    }

    /// Cancel a moving transaction; its new frames become reclaimable orphans.
    pub fn reclaim_abort(&mut self) -> Result<ReclaimAbortReport> {
        self.ensure_writable()?;
        let seq = self.require_reclaim()?.seq;
        reclaim::abort_reclaim(&mut self.catalog, &mut self.journal, seq)
    }

    /// Drop the retained record of an aborted transaction.
    pub fn reclaim_forget(&mut self) -> Result<()> {
        self.ensure_writable()?;
        let seq = self.require_reclaim()?.seq;
        reclaim::forget_reclaim(&mut self.catalog, &mut self.journal, seq)
    }

    /// Queryable transaction state, available in read-only opens too.
    pub fn reclaim_transaction(&self) -> Option<ReclaimTxnStatus> { reclaim::transaction_status(&self.catalog) }

    fn require_reclaim(&self) -> Result<ReclaimTxnStatus> {
        self.reclaim_transaction().ok_or_else(|| Error::InvalidState("no reclaim transaction is in progress".into()))
    }

    pub fn verify(&mut self) -> Result<VerifyReport> { verify::verify(&self.root, &mut self.device, &self.catalog) }
    pub fn verify_clean(&mut self) -> Result<VerifyReport> { let report = self.verify()?; verify::require_clean(&report)?; Ok(report) }

    pub fn status(&self) -> StoreStatus {
        let logical_bytes = self.catalog.records().map(|r| r.logical_len()).sum();
        let physical_bytes = self.catalog.zone_usage().values().map(|u| u.physical_bytes).sum();
        let dead_bytes = self.catalog.zone_usage().values().map(|u| u.dead_bytes).sum();
        StoreStatus {
            root: self.root.clone(), mode: self.mode, last_commit_seq: self.catalog.last_commit_seq(), mutation_epoch: self.catalog.mutation_epoch(),
            live_segments: self.catalog.live_count(), deleted_segments: self.catalog.deleted_count(), logical_bytes, physical_bytes, dead_bytes,
            zones: self.device.reports().to_vec(), usage: self.catalog.zone_usage().iter().map(|(z, u)| (*z, u.clone())).collect(),
            reclaim: reclaim::transaction_status(&self.catalog),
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
                "reclaim-begin" => { self.reclaim_begin()?; report.reclaims += 1; }
                "reclaim-continue" => { self.reclaim_continue(FaultPoint::None)?; }
                "reclaim-commit" => { self.reclaim_commit(FaultPoint::None)?; }
                "reclaim-reset" => { self.reclaim_finish_reset(FaultPoint::None)?; }
                "reclaim-abort" => { self.reclaim_abort()?; }
                "reclaim-forget" => { self.reclaim_forget()?; }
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
        if self.mode != OpenMode::ReadWrite { Err(Error::ReadOnly(format!("open mode is {:?}", self.mode))) } else { Ok(()) }
    }
}

