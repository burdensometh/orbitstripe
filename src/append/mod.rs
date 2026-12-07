//! Foreground append coordination, target-zone selection, and idempotency.

use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::recovery::{Journal, JournalRecord};
use crate::types::{AppendReceipt, FaultPoint, Frame, FrameKind, ZoneId, ZoneState};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct AppendPolicy {
    pub reserve_empty_zones: u32,
    pub close_open_zone_on_miss: bool,
}

impl Default for AppendPolicy {
    fn default() -> Self {
        Self {
            reserve_empty_zones: 1,
            close_open_zone_on_miss: true,
        }
    }
}

/// Capacity that an active reclaim transaction has promised to keep free.
/// Foreground allocation may only use a zone's free space above its holdout.
#[derive(Clone, Debug, Default)]
pub struct AllocationHoldout {
    pub seq: u64,
    pub per_zone: BTreeMap<ZoneId, u64>,
}

impl AllocationHoldout {
    pub fn new(seq: u64, per_zone: BTreeMap<ZoneId, u64>) -> Self {
        Self { seq, per_zone }
    }
    pub fn for_zone(&self, zone: ZoneId) -> u64 {
        self.per_zone.get(&zone).copied().unwrap_or(0)
    }
    pub fn total(&self) -> u64 {
        self.per_zone.values().copied().sum()
    }
}

pub struct AppendCoordinator<'a> {
    pub device: &'a mut ZonedDevice,
    pub catalog: &'a mut Catalog,
    pub journal: &'a mut Journal,
    pub policy: AppendPolicy,
    /// Holdout enforced for foreground writes.  Relocation coordinators leave
    /// this empty: the reclaim transaction owns the reservation it plans with.
    pub holdout: Option<AllocationHoldout>,
}

impl<'a> AppendCoordinator<'a> {
    pub fn put(
        &mut self,
        key: &str,
        value: &[u8],
        request_id: &str,
        fault: FaultPoint,
    ) -> Result<AppendReceipt> {
        self.validate_input(key, request_id)?;
        if let Some(outcome) = self.catalog.request_outcome(request_id) {
            if outcome.key != key || outcome.deleted {
                return Err(Error::InvalidState(format!(
                    "request {request_id} was already used for another operation"
                )));
            }
            return Ok(outcome.receipt(true));
        }
        let version = self.catalog.next_version(key)?;
        let seq = self.catalog.allocate_seq()?;
        let frame = Frame {
            kind: FrameKind::Data,
            commit_seq: seq,
            version,
            key: key.to_string(),
            value: value.to_vec(),
            request_id: request_id.to_string(),
        };
        self.commit_frame(frame, fault, false)
    }

    pub fn delete(
        &mut self,
        key: &str,
        request_id: &str,
        fault: FaultPoint,
    ) -> Result<AppendReceipt> {
        self.validate_input(key, request_id)?;
        if self.catalog.lookup_any(key).is_none() {
            return Err(Error::SegmentNotFound(key.to_string()));
        }
        if let Some(outcome) = self.catalog.request_outcome(request_id) {
            if outcome.key != key || !outcome.deleted {
                return Err(Error::InvalidState(format!(
                    "request {request_id} was already used for another operation"
                )));
            }
            return Ok(outcome.receipt(true));
        }
        let version = self.catalog.next_version(key)?;
        let seq = self.catalog.allocate_seq()?;
        let frame = Frame {
            kind: FrameKind::Tombstone,
            commit_seq: seq,
            version,
            key: key.to_string(),
            value: Vec::new(),
            request_id: request_id.to_string(),
        };
        self.commit_frame(frame, fault, true)
    }

    pub fn append_relocated(
        &mut self,
        source: &Frame,
        relocation_seq: u64,
        request_id: String,
        excluded_zone: ZoneId,
        fault: FaultPoint,
    ) -> Result<crate::types::Extent> {
        let frame = Frame {
            kind: FrameKind::Relocated,
            commit_seq: relocation_seq,
            version: source.version,
            key: source.key.clone(),
            value: source.value.clone(),
            request_id,
        };
        let needed = self.device.frame_physical_len(&frame)?;
        let target = self.select_zone(needed, Some(excluded_zone), true)?;
        let result = self.device.append(target, &frame, fault)?;
        Ok(result.extent)
    }

    fn commit_frame(
        &mut self,
        frame: Frame,
        fault: FaultPoint,
        deleted: bool,
    ) -> Result<AppendReceipt> {
        let prepare = JournalRecord::Prepare {
            seq: frame.commit_seq,
            kind: frame.kind,
            key: frame.key.clone(),
            version: frame.version,
            request_id: frame.request_id.clone(),
        };
        self.journal.append(&prepare)?;
        if fault == FaultPoint::AfterJournalPrepare {
            return Err(Error::FaultInjected(fault.as_str().into()));
        }
        let needed = self.device.frame_physical_len(&frame)?;
        let target = self.select_zone(needed, None, false)?;
        let device_fault = if matches!(
            fault,
            FaultPoint::AfterFrameHeader | FaultPoint::AfterDeviceSync
        ) {
            fault
        } else {
            FaultPoint::None
        };
        let position = self.device.append(target, &frame, device_fault)?;
        if fault == FaultPoint::BeforeJournalCommit {
            return Err(Error::FaultInjected(fault.as_str().into()));
        }
        self.journal.append(&JournalRecord::Commit {
            seq: frame.commit_seq,
            extent: position.extent.clone(),
        })?;
        if fault == FaultPoint::AfterJournalCommit {
            return Err(Error::FaultInjected(fault.as_str().into()));
        }
        if deleted {
            self.catalog.publish_delete(
                frame.key,
                frame.version,
                frame.commit_seq,
                frame.request_id,
                &position.extent,
            )
        } else {
            self.catalog.publish_data(
                frame.key,
                frame.version,
                frame.commit_seq,
                frame.request_id,
                position.extent,
            )
        }
    }

    fn validate_input(&self, key: &str, request_id: &str) -> Result<()> {
        if key.is_empty() || key.len() > 1024 {
            return Err(Error::InvalidArgument(
                "segment key must contain 1..=1024 bytes".into(),
            ));
        }
        if request_id.is_empty() || request_id.len() > 256 {
            return Err(Error::InvalidArgument(
                "request id must contain 1..=256 bytes".into(),
            ));
        }
        Ok(())
    }

    fn select_zone(
        &mut self,
        needed: u64,
        excluded: Option<ZoneId>,
        reclaim_write: bool,
    ) -> Result<ZoneId> {
        let geometry = self.device.geometry();
        let holdout = if reclaim_write {
            None
        } else {
            self.holdout.clone()
        };
        // A foreground write may only consume free space above the active
        // reclaim holdout.  Relocation writes (reclaim_write) are the owner of
        // the reservation and use the raw physical frontier.
        let fits = |report: &crate::types::ZoneReport, required: u64| -> bool {
            let free = report.remaining(&geometry);
            match &holdout {
                Some(h) => free.saturating_sub(h.for_zone(report.id)) >= required,
                None => free >= required,
            }
        };
        let reports = self.device.reports().to_vec();
        if let Some(zone) = reports
            .iter()
            .find(|z| z.state == ZoneState::Open && Some(z.id) != excluded && fits(z, needed))
            .map(|z| z.id)
        {
            return Ok(zone);
        }
        if self.policy.close_open_zone_on_miss {
            for zone in reports
                .iter()
                .filter(|z| {
                    z.state == ZoneState::Open
                        && Some(z.id) != excluded
                        && z.remaining(&geometry) < needed
                })
                .map(|z| z.id)
                .collect::<Vec<_>>()
            {
                self.device.close_zone(zone)?;
            }
        }
        let reports = self.device.reports().to_vec();
        let empty_count = reports
            .iter()
            .filter(|z| z.state == ZoneState::Empty && Some(z.id) != excluded)
            .count() as u32;
        let required_reserve = if reclaim_write {
            0
        } else {
            self.policy.reserve_empty_zones
        };
        if empty_count <= required_reserve {
            return Err(Error::ReclaimUnavailable(format!(
                "{empty_count} empty zones remain; {required_reserve} reserved for relocation"
            )));
        }
        let candidate = reports
            .iter()
            .find(|z| z.state == ZoneState::Empty && Some(z.id) != excluded && fits(z, needed))
            .map(|z| z.id)
            .or_else(|| {
                reports
                    .iter()
                    .find(|z| {
                        z.state == ZoneState::Closed && Some(z.id) != excluded && fits(z, needed)
                    })
                    .map(|z| z.id)
            })
            .ok_or_else(|| {
                if let Some(h) = &holdout {
                    // Report how much space is genuinely available outside the
                    // promised holdout so callers and tests can see the guard.
                    let available: u64 = reports
                        .iter()
                        .filter(|z| {
                            Some(z.id) != excluded
                                && matches!(
                                    z.state,
                                    ZoneState::Open | ZoneState::Empty | ZoneState::Closed
                                )
                        })
                        .map(|z| z.remaining(&geometry).saturating_sub(h.for_zone(z.id)))
                        .sum();
                    Error::CapacityReserved {
                        seq: h.seq,
                        reserved_bytes: h.total(),
                        available_bytes: available,
                    }
                } else {
                    Error::ZoneFull {
                        zone: excluded.unwrap_or(0),
                        needed,
                        remaining: 0,
                    }
                }
            })?;
        self.device.open_zone(candidate)?;
        Ok(candidate)
    }
}
