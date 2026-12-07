//! Foreground append coordination, target-zone selection, and idempotency.

use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::lease::LeaseTable;
use crate::recovery::{Journal, JournalRecord};
use crate::types::{AppendReceipt, FaultPoint, Frame, FrameKind, ZoneId, ZoneState};

#[derive(Clone, Debug)]
pub struct AppendPolicy {
    pub reserve_empty_zones: u32,
    pub close_open_zone_on_miss: bool,
}

impl Default for AppendPolicy {
    fn default() -> Self { Self { reserve_empty_zones: 1, close_open_zone_on_miss: true } }
}

pub struct AppendCoordinator<'a> {
    pub device: &'a mut ZonedDevice,
    pub catalog: &'a mut Catalog,
    pub journal: &'a mut Journal,
    pub policy: AppendPolicy,
    pub leases: Option<&'a mut LeaseTable>,
    pub now_ms: u64,
    /// Additional zones an unleased append must not target (used by reclamation
    /// so it never relocates into a suspended or leased zone).
    pub blocked: Vec<ZoneId>,
    /// When set, a foreground commit must target exactly this zone (the zone
    /// covered by a caller-supplied write lease).
    pub target_zone: Option<ZoneId>,
}

impl<'a> AppendCoordinator<'a> {
    pub fn put(&mut self, key: &str, value: &[u8], request_id: &str, fault: FaultPoint) -> Result<AppendReceipt> {
        self.validate_input(key, request_id)?;
        if let Some(outcome) = self.catalog.request_outcome(request_id) {
            if outcome.key != key || outcome.deleted { return Err(Error::InvalidState(format!("request {request_id} was already used for another operation"))); }
            return Ok(outcome.receipt(true));
        }
        let version = self.catalog.next_version(key)?;
        let seq = self.catalog.next_commit_seq()?;
        let frame = Frame { kind: FrameKind::Data, commit_seq: seq, version, key: key.to_string(), value: value.to_vec(), request_id: request_id.to_string() };
        self.commit_frame(frame, fault, false)
    }

    pub fn delete(&mut self, key: &str, request_id: &str, fault: FaultPoint) -> Result<AppendReceipt> {
        self.validate_input(key, request_id)?;
        if self.catalog.lookup_any(key).is_none() { return Err(Error::SegmentNotFound(key.to_string())); }
        if let Some(outcome) = self.catalog.request_outcome(request_id) {
            if outcome.key != key || !outcome.deleted { return Err(Error::InvalidState(format!("request {request_id} was already used for another operation"))); }
            return Ok(outcome.receipt(true));
        }
        let version = self.catalog.next_version(key)?;
        let seq = self.catalog.next_commit_seq()?;
        let frame = Frame { kind: FrameKind::Tombstone, commit_seq: seq, version, key: key.to_string(), value: Vec::new(), request_id: request_id.to_string() };
        self.commit_frame(frame, fault, true)
    }

    pub fn append_relocated(&mut self, source: &Frame, relocation_seq: u64, request_id: String, excluded_zone: ZoneId, fault: FaultPoint) -> Result<crate::types::Extent> {
        let frame = Frame { kind: FrameKind::Relocated, commit_seq: relocation_seq, version: source.version, key: source.key.clone(), value: source.value.clone(), request_id };
        let needed = self.device.frame_physical_len(&frame)?;
        let target = self.select_zone(needed, Some(excluded_zone), true)?;
        let result = self.device.append(target, &frame, fault)?;
        Ok(result.extent)
    }

    fn commit_frame(&mut self, frame: Frame, fault: FaultPoint, deleted: bool) -> Result<AppendReceipt> {
        let prepare = JournalRecord::Prepare { seq: frame.commit_seq, kind: frame.kind, key: frame.key.clone(), version: frame.version, request_id: frame.request_id.clone() };
        self.journal.append(&prepare)?;
        if fault == FaultPoint::AfterJournalPrepare { return Err(Error::FaultInjected(fault.as_str().into())); }
        let needed = self.device.frame_physical_len(&frame)?;
        let target = self.select_zone(needed, None, false)?;
        let device_fault = if matches!(fault, FaultPoint::AfterFrameHeader | FaultPoint::AfterDeviceSync) { fault } else { FaultPoint::None };
        let pinned = if self.target_zone.is_some() { self.pinned_generation(target) } else { None };
        let position = self.device.append_pinned(target, &frame, device_fault, pinned)?;
        let lease_token = self.active_lease_token(target);
        if let Some(token) = lease_token {
            if let Some(table) = self.leases.as_deref_mut() { table.record_consumption(target, token)?; }
        }
        if fault == FaultPoint::BeforeJournalCommit { return Err(Error::FaultInjected(fault.as_str().into())); }
        self.journal.append(&JournalRecord::Commit { seq: frame.commit_seq, extent: position.extent.clone() })?;
        if fault == FaultPoint::AfterJournalCommit { return Err(Error::FaultInjected(fault.as_str().into())); }
        if deleted {
            self.catalog.publish_delete(frame.key, frame.version, frame.commit_seq, frame.request_id, &position.extent)
        } else {
            self.catalog.publish_data(frame.key, frame.version, frame.commit_seq, frame.request_id, position.extent)
        }
    }

    /// The generation a lease pins for this zone, if any.  Returning the pinned
    /// generation to the device lets a stale reservation fail hard even if the
    /// zone happens to be open again at the same offset.
    fn pinned_generation(&self, zone: ZoneId) -> Option<u64> {
        self.leases.as_ref().and_then(|table| table.lease(zone)).map(|lease| lease.generation)
    }

    fn active_lease_token(&self, zone: ZoneId) -> Option<u64> {
        let lease = self.leases.as_ref().and_then(|table| table.lease(zone))?;
        if self.now_ms >= lease.deadline_ms { return None; }
        if self.device.report(zone).ok().map(|r| r.generation) != Some(lease.generation) { return None; }
        Some(lease.token)
    }

    fn validate_input(&self, key: &str, request_id: &str) -> Result<()> {
        if key.is_empty() || key.len() > 1024 { return Err(Error::InvalidArgument("segment key must contain 1..=1024 bytes".into())); }
        if request_id.is_empty() || request_id.len() > 256 { return Err(Error::InvalidArgument("request id must contain 1..=256 bytes".into())); }
        Ok(())
    }

    fn select_zone(&mut self, needed: u64, excluded: Option<ZoneId>, reclaim_write: bool) -> Result<ZoneId> {
        if let Some(zone) = self.target_zone {
            if Some(zone) != excluded { return Ok(zone); }
        }
        self.select_free_zone(needed, excluded, reclaim_write)
    }

    /// Choose an append target that is not bound to a lease holder.
    ///
    /// Zones with a lease record (active, expired, or stale) and zones
    /// suspended for maintenance are invisible to unleased writers, so a
    /// reserved append can never leak to the next generation or bypass the
    /// single-holder rule.
    fn select_free_zone(&mut self, needed: u64, excluded: Option<ZoneId>, reclaim_write: bool) -> Result<ZoneId> {
        let mut blocked: Vec<ZoneId> = self.blocked.clone();
        if let Some(table) = self.leases.as_ref() {
            let now = self.now_ms;
            let reports = self.device.reports();
            blocked.extend(table.blocked_zones(now, |zone| reports.get(zone as usize).map(|r| r.generation)));
        }
        let is_blocked = |zone: ZoneId| Some(zone) == excluded || blocked.contains(&zone);
        let geometry = self.device.geometry();
        let reports = self.device.reports().to_vec();
        if let Some(zone) = reports.iter().find(|z| z.state == ZoneState::Open && !is_blocked(z.id) && z.remaining(&geometry) >= needed).map(|z| z.id) {
            return Ok(zone);
        }
        if self.policy.close_open_zone_on_miss {
            for zone in reports.iter().filter(|z| z.state == ZoneState::Open && !is_blocked(z.id) && z.remaining(&geometry) < needed).map(|z| z.id).collect::<Vec<_>>() {
                self.device.close_zone(zone)?;
            }
        }
        let reports = self.device.reports().to_vec();
        let empty_count = reports.iter().filter(|z| z.state == ZoneState::Empty && !is_blocked(z.id)).count() as u32;
        let required_reserve = if reclaim_write { 0 } else { self.policy.reserve_empty_zones };
        if empty_count <= required_reserve {
            return Err(Error::ReclaimUnavailable(format!("{empty_count} empty zones remain; {required_reserve} reserved for relocation")));
        }
        let candidate = reports.iter().find(|z| z.state == ZoneState::Empty && !is_blocked(z.id) && geometry.zone_capacity >= needed).map(|z| z.id)
            .or_else(|| reports.iter().find(|z| z.state == ZoneState::Closed && !is_blocked(z.id) && z.remaining(&geometry) >= needed).map(|z| z.id))
            .ok_or_else(|| Error::ZoneFull { zone: excluded.unwrap_or(0), needed, remaining: 0 })?;
        self.device.open_zone(candidate)?;
        Ok(candidate)
    }
}
