//! Product-facing store API and workload runner.

use crate::append::{AppendCoordinator, AppendPolicy};
use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::lease::{now_ms, LeaseCancelReport, LeaseGrant, LeaseTable, LeaseView, WriteLease};
use crate::reclaim::{self, ReclaimPolicy, ReclaimReport};
use crate::recovery::{recover_catalog, CheckpointStore, Journal, JournalRecord, RecoveryReport};
use crate::types::{AppendReceipt, DeviceGeometry, FaultPoint, ZoneReport, ZoneState, ZoneUsage};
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
    leases: LeaseTable,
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
        let leases = LeaseTable::create(root)?;
        let catalog = Catalog::new(config.geometry.zone_count);
        let mut store = Self { root: root.to_path_buf(), device, catalog, journal, leases, config, mode: OpenMode::ReadWrite, recovery_report: RecoveryReport::default() };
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
        let leases = LeaseTable::open(root, read_only)?;
        leases.validate(geometry.zone_count)?;
        let mut effective = config;
        effective.geometry = geometry;
        Ok(Self { root: root.to_path_buf(), device, catalog, journal, leases, config: effective, mode, recovery_report })
    }

    pub fn root(&self) -> &Path { &self.root }
    pub fn mode(&self) -> OpenMode { self.mode }
    pub fn recovery_report(&self) -> &RecoveryReport { &self.recovery_report }

    pub fn put(&mut self, key: &str, value: &[u8], request_id: &str) -> Result<AppendReceipt> { self.put_with_fault(key, value, request_id, FaultPoint::None) }
    pub fn put_with_fault(&mut self, key: &str, value: &[u8], request_id: &str, fault: FaultPoint) -> Result<AppendReceipt> {
        self.ensure_writable()?;
        AppendCoordinator { device: &mut self.device, catalog: &mut self.catalog, journal: &mut self.journal, policy: self.config.append_policy.clone(), leases: Some(&mut self.leases), now_ms: now_ms(), blocked: Vec::new(), target_zone: None }.put(key, value, request_id, fault)
    }

    pub fn delete(&mut self, key: &str, request_id: &str) -> Result<AppendReceipt> { self.delete_with_fault(key, request_id, FaultPoint::None) }
    pub fn delete_with_fault(&mut self, key: &str, request_id: &str, fault: FaultPoint) -> Result<AppendReceipt> {
        self.ensure_writable()?;
        AppendCoordinator { device: &mut self.device, catalog: &mut self.catalog, journal: &mut self.journal, policy: self.config.append_policy.clone(), leases: Some(&mut self.leases), now_ms: now_ms(), blocked: Vec::new(), target_zone: None }.delete(key, request_id, fault)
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
    pub fn close_zone(&mut self, zone: u32) -> Result<()> { self.ensure_writable()?; self.device.close_zone(zone) }

    // --- Independently managed write leases ---------------------------------

    /// Acquire the single write lease for `zone`, holding it for `duration_ms`
    /// from now.  An unexpired lease already held for the zone rejects this
    /// request; an expired or stale-generation record may be replaced.
    pub fn acquire_lease(&mut self, zone: u32, holder: &str, duration_ms: u64) -> Result<LeaseGrant> {
        let deadline = now_ms().checked_add(duration_ms).ok_or_else(|| Error::InvalidArgument("lease duration overflows the deadline clock".into()))?;
        self.acquire_lease_until(zone, holder, deadline)
    }

    /// Acquire a lease with an explicit absolute deadline (milliseconds since
    /// the Unix epoch).  The deadline and the zone generation are persisted so
    /// a later restart or transfer restores exactly the same reservation.
    pub fn acquire_lease_until(&mut self, zone: u32, holder: &str, deadline_ms: u64) -> Result<LeaseGrant> {
        self.ensure_writable()?;
        if holder.is_empty() || holder.len() > 256 { return Err(Error::InvalidArgument("lease holder must contain 1..=256 bytes".into())); }
        let report = self.device.report(zone)?.clone();
        if self.leases.is_suspended(zone) { return Err(Error::LeaseSuspended { zone }); }
        if let Some(existing) = self.leases.lease(zone) {
            let current = now_ms() < existing.deadline_ms && existing.generation == report.generation;
            if current { return Err(Error::LeaseConflict { zone }); }
        }
        let opened_slot = match report.state {
            ZoneState::Open => false,
            ZoneState::Empty | ZoneState::Closed => { self.device.open_zone(zone)?; true }
            ZoneState::Full | ZoneState::Offline => return Err(Error::ZoneNotWritable { zone, state: report.state.to_string() }),
        };
        let token = self.leases.next_token_value();
        let lease = WriteLease {
            zone,
            holder: holder.to_string(),
            token,
            generation: report.generation,
            acquired_seq: self.catalog.last_commit_seq(),
            deadline_ms,
            start_write_pointer: report.write_pointer,
            consumed_frames: 0,
            opened_slot,
        };
        self.leases.upsert_new(lease.clone())?;
        Ok(LeaseGrant::from_lease(&lease))
    }

    /// Extend the deadline of a live lease without changing its token, zone,
    /// holder, or pinned generation.  An expired or stale lease cannot be
    /// renewed; reacquire instead.
    pub fn renew_lease(&mut self, zone: u32, token: u64, extend_ms: u64) -> Result<LeaseGrant> {
        self.ensure_writable()?;
        let mut lease = self.leases.lease(zone).cloned().ok_or(Error::LeaseNotHeld { zone })?;
        if lease.token != token { return Err(Error::LeaseTokenMismatch { zone }); }
        let now = now_ms();
        if now >= lease.deadline_ms { return Err(Error::LeaseExpired { zone }); }
        let generation = self.device.report(zone)?.generation;
        if generation != lease.generation { return Err(Error::LeaseStaleGeneration { zone, lease_generation: lease.generation, device_generation: generation }); }
        lease.deadline_ms = lease.deadline_ms.max(now).checked_add(extend_ms).ok_or_else(|| Error::InvalidArgument("lease renewal overflows the deadline clock".into()))?;
        self.leases.replace(lease.clone())?;
        Ok(LeaseGrant::from_lease(&lease))
    }

    /// Hand the same reservation to a new holder.  The zone generation and the
    /// original deadline are preserved; only the holder and a fresh token
    /// change, so a late append from the previous holder is rejected.
    pub fn transfer_lease(&mut self, zone: u32, token: u64, new_holder: &str) -> Result<LeaseGrant> {
        self.ensure_writable()?;
        if new_holder.is_empty() || new_holder.len() > 256 { return Err(Error::InvalidArgument("lease holder must contain 1..=256 bytes".into())); }
        let mut lease = self.leases.lease(zone).cloned().ok_or(Error::LeaseNotHeld { zone })?;
        if lease.token != token { return Err(Error::LeaseTokenMismatch { zone }); }
        let now = now_ms();
        if now >= lease.deadline_ms { return Err(Error::LeaseExpired { zone }); }
        let generation = self.device.report(zone)?.generation;
        if generation != lease.generation { return Err(Error::LeaseStaleGeneration { zone, lease_generation: lease.generation, device_generation: generation }); }
        lease.holder = new_holder.to_string();
        lease.token = self.leases.next_token_value();
        self.leases.upsert_new(lease.clone())?;
        Ok(LeaseGrant::from_lease(&lease))
    }

    /// Cancel the lease held for `zone`.  When no frame has been consumed, the
    /// open-zone slot the lease itself acquired is released again (the zone is
    /// closed), restoring the `max_open_zones` budget.
    pub fn cancel_lease(&mut self, zone: u32, token: u64) -> Result<LeaseCancelReport> {
        self.ensure_writable()?;
        let lease = self.leases.lease(zone).cloned().ok_or(Error::LeaseNotHeld { zone })?;
        if lease.token != token { return Err(Error::LeaseTokenMismatch { zone }); }
        self.leases.remove(zone)?;
        let mut quota_released = false;
        if lease.consumed_frames == 0 && lease.opened_slot {
            let state = self.device.report(zone)?.state;
            if state == ZoneState::Open { self.device.close_zone(zone)?; quota_released = true; }
        }
        Ok(LeaseCancelReport { zone, token, consumed_frames: lease.consumed_frames, quota_released })
    }

    /// Stop issuing any new write permission for `zone` during maintenance.
    /// An already-issued, unexpired lease keeps its reserved appends; unleased
    /// writes and new leases cannot touch the zone.
    pub fn suspend_zone(&mut self, zone: u32) -> Result<()> {
        self.ensure_writable()?;
        let report = self.device.report(zone)?.clone();
        if matches!(report.state, ZoneState::Empty | ZoneState::Offline) {
            return Err(Error::ZoneNotWritable { zone, state: report.state.to_string() });
        }
        self.leases.set_suspended(zone, true)
    }

    /// Re-enable new write permission for a suspended zone.
    pub fn resume_zone(&mut self, zone: u32) -> Result<()> {
        self.ensure_writable()?;
        self.device.report(zone)?;
        self.leases.set_suspended(zone, false)
    }

    pub fn lease_view(&self, zone: u32) -> Result<Option<LeaseView>> {
        self.device.report(zone)?;
        Ok(self.leases.lease(zone).map(|lease| self.leases.view(lease, now_ms(), self.device.report(zone).map(|r| r.generation).unwrap_or(0))))
    }

    pub fn lease_views(&self) -> Vec<LeaseView> {
        self.leases.leases().map(|lease| self.leases.view(lease, now_ms(), self.device.report(lease.zone).map(|r| r.generation).unwrap_or(0))).collect()
    }

    pub fn suspended_zones(&self) -> Vec<u32> { self.leases.suspended_zones() }

    /// Append under a caller-held write lease.  The commit must target the
    /// leased zone and the lease token, generation, and deadline are all
    /// re-validated immediately before the device write.
    pub fn put_with_lease(&mut self, zone: u32, token: u64, key: &str, value: &[u8], request_id: &str) -> Result<AppendReceipt> {
        self.put_with_lease_fault(zone, token, key, value, request_id, FaultPoint::None)
    }

    pub fn put_with_lease_fault(&mut self, zone: u32, token: u64, key: &str, value: &[u8], request_id: &str, fault: FaultPoint) -> Result<AppendReceipt> {
        self.ensure_writable()?;
        self.authorize_lease_write(zone, token)?;
        AppendCoordinator { device: &mut self.device, catalog: &mut self.catalog, journal: &mut self.journal, policy: self.config.append_policy.clone(), leases: Some(&mut self.leases), now_ms: now_ms(), blocked: Vec::new(), target_zone: Some(zone) }.put(key, value, request_id, fault)
    }

    pub fn delete_with_lease(&mut self, zone: u32, token: u64, key: &str, request_id: &str) -> Result<AppendReceipt> {
        self.ensure_writable()?;
        self.authorize_lease_write(zone, token)?;
        AppendCoordinator { device: &mut self.device, catalog: &mut self.catalog, journal: &mut self.journal, policy: self.config.append_policy.clone(), leases: Some(&mut self.leases), now_ms: now_ms(), blocked: Vec::new(), target_zone: Some(zone) }.delete(key, request_id, FaultPoint::None)
    }

    fn authorize_lease_write(&self, zone: u32, token: u64) -> Result<()> {
        let lease = self.leases.lease(zone).ok_or(Error::LeaseNotHeld { zone })?;
        if lease.token != token { return Err(Error::LeaseTokenMismatch { zone }); }
        let generation = self.device.report(zone)?.generation;
        if generation != lease.generation {
            return Err(Error::LeaseStaleGeneration { zone, lease_generation: lease.generation, device_generation: generation });
        }
        if now_ms() >= lease.deadline_ms { return Err(Error::LeaseExpired { zone }); }
        Ok(())
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.mode != OpenMode::ReadWrite { Err(Error::ReadOnly(format!("open mode is {:?}", self.mode))) } else { Ok(()) }
    }
}

