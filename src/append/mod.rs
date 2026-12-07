//! Foreground append coordination, target-zone selection, and idempotency.

use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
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
        // Tombstones keep their tombstone identity when relocated: the version
        // they carry is the durable record of which older versions are deleted.
        // Data copies are marked relocated so recovery never mistakes them for
        // a fresh foreground write.
        let kind = match source.kind { FrameKind::Tombstone => FrameKind::Tombstone, _ => FrameKind::Relocated };
        let frame = Frame { kind, commit_seq: relocation_seq, version: source.version, key: source.key.clone(), value: source.value.clone(), request_id };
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
        let position = self.device.append(target, &frame, device_fault)?;
        if fault == FaultPoint::BeforeJournalCommit { return Err(Error::FaultInjected(fault.as_str().into())); }
        self.journal.append(&JournalRecord::Commit { seq: frame.commit_seq, extent: position.extent.clone() })?;
        if fault == FaultPoint::AfterJournalCommit { return Err(Error::FaultInjected(fault.as_str().into())); }
        if deleted {
            self.catalog.publish_delete(frame.key, frame.version, frame.commit_seq, frame.request_id, &position.extent)
        } else {
            self.catalog.publish_data(frame.key, frame.version, frame.commit_seq, frame.request_id, position.extent)
        }
    }

    fn validate_input(&self, key: &str, request_id: &str) -> Result<()> {
        if key.is_empty() || key.len() > 1024 { return Err(Error::InvalidArgument("segment key must contain 1..=1024 bytes".into())); }
        if request_id.is_empty() || request_id.len() > 256 { return Err(Error::InvalidArgument("request id must contain 1..=256 bytes".into())); }
        Ok(())
    }

    fn select_zone(&mut self, needed: u64, excluded: Option<ZoneId>, reclaim_write: bool) -> Result<ZoneId> {
        let geometry = self.device.geometry();
        let reports = self.device.reports().to_vec();
        if let Some(zone) = reports.iter().find(|z| z.state == ZoneState::Open && Some(z.id) != excluded && z.remaining(&geometry) >= needed).map(|z| z.id) {
            return Ok(zone);
        }
        if self.policy.close_open_zone_on_miss {
            for zone in reports.iter().filter(|z| z.state == ZoneState::Open && Some(z.id) != excluded && z.remaining(&geometry) < needed).map(|z| z.id).collect::<Vec<_>>() {
                self.device.close_zone(zone)?;
            }
        }
        let reports = self.device.reports().to_vec();
        let empty_count = reports.iter().filter(|z| z.state == ZoneState::Empty && Some(z.id) != excluded).count() as u32;
        let required_reserve = if reclaim_write { 0 } else { self.policy.reserve_empty_zones };
        if empty_count <= required_reserve {
            return Err(Error::ReclaimUnavailable(format!("{empty_count} empty zones remain; {required_reserve} reserved for relocation")));
        }
        let candidate = reports.iter().find(|z| z.state == ZoneState::Empty && Some(z.id) != excluded && geometry.zone_capacity >= needed).map(|z| z.id)
            .or_else(|| reports.iter().find(|z| z.state == ZoneState::Closed && Some(z.id) != excluded && z.remaining(&geometry) >= needed).map(|z| z.id))
            .ok_or_else(|| Error::ZoneFull { zone: excluded.unwrap_or(0), needed, remaining: 0 })?;
        self.device.open_zone(candidate)?;
        Ok(candidate)
    }
}

