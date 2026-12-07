//! Foreground append coordination, target-zone selection, and idempotency.

use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::encoding::checksum64;
use crate::error::{Error, Result};
use crate::recovery::{Journal, JournalRecord, PendingPrepare};
use crate::types::{AppendReceipt, CommitSeq, FaultPoint, Frame, FrameKind, ScannedFrame, ZoneId, ZoneState};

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
        // The request may have already reached the device in an earlier attempt
        // whose journal commit never landed.  Take that frame over when the
        // retry is byte-for-byte the same write; otherwise reject the reuse.
        if let Some(receipt) = self.take_over_pending(key, value, request_id, FrameKind::Data, version, seq)? {
            return Ok(receipt);
        }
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
        if let Some(receipt) = self.take_over_pending(key, &[], request_id, FrameKind::Tombstone, version, seq)? {
            return Ok(receipt);
        }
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

    /// Adopt a write stranded in the prepare -> device-frame -> (missing) commit
    /// window.
    ///
    /// The journal prepare and the checksum-valid device frame are the durable
    /// evidence of the original attempt.  A retry may reuse that frame only
    /// when every identity coordinate matches exactly: the request id (the
    /// lookup key), the operation kind, the key, the value digest, and the
    /// target segment version / commit sequence.  On a match the method appends
    /// the single missing `commit` record carrying the *original* extent and
    /// publishes the catalog outcome exactly once; no second frame is written
    /// and no second prepare is appended.  Any mismatch is a hard rejection:
    /// the stranded frame is never committed or published under the retry's
    /// parameters.  Returns `Ok(None)` when this request has no unresolved
    /// prepare with a readable frame, so the caller falls back to a fresh
    /// append (for example after a fault right after the prepare).
    fn take_over_pending(
        &mut self,
        key: &str,
        value: &[u8],
        request_id: &str,
        kind: FrameKind,
        target_version: u64,
        target_seq: CommitSeq,
    ) -> Result<Option<AppendReceipt>> {
        let pending = self.journal.unresolved_prepares(true)?;
        let candidates: Vec<&PendingPrepare> = pending.iter().filter(|p| p.request_id == request_id).collect();
        if candidates.is_empty() { return Ok(None); }
        let scans = self.device.scan_all(true)?;
        let frames: Vec<&ScannedFrame> = scans.iter().flat_map(|scan| scan.frames.iter()).collect();
        for prepare in candidates {
            let Some(scanned) = frames.iter().find(|frame| {
                frame.frame.request_id == request_id
                    && frame.frame.kind == prepare.kind
                    && frame.frame.commit_seq == prepare.seq
                    && frame.frame.key == prepare.key
                    && frame.frame.version == prepare.version
            }) else {
                // The prepare is durable but no complete, checksum-valid frame
                // is readable (e.g. the fault hit immediately after the
                // prepare).  There is nothing to adopt; a fresh append at the
                // unchanged write pointer is the safe path.
                continue;
            };

            // Exact identity gate.  Order matters: report the first coordinate
            // that differs so callers and operators can tell a real retry from
            // a request id reused for a different operation.
            if scanned.frame.key != key {
                return Err(pending_conflict(request_id, "key", &scanned.frame.key, key));
            }
            let persisted_digest = checksum64(&scanned.frame.value);
            let retry_digest = checksum64(value);
            if persisted_digest != retry_digest || scanned.frame.value != value {
                return Err(pending_conflict(request_id, "value digest", &format!("{persisted_digest:016x}"), &format!("{retry_digest:016x}")));
            }
            if prepare.version != target_version || scanned.frame.version != target_version {
                return Err(pending_conflict(request_id, "target version", &prepare.version.to_string(), &target_version.to_string()));
            }
            if prepare.seq != target_seq || scanned.frame.commit_seq != target_seq {
                return Err(pending_conflict(request_id, "commit sequence", &prepare.seq.to_string(), &target_seq.to_string()));
            }
            if scanned.frame.kind != kind {
                return Err(pending_conflict(
                    request_id,
                    "operation kind",
                    &format!("{}", prepare.kind.to_byte()),
                    &format!("{}", kind.to_byte()),
                ));
            }
            // Tie the persisted frame's payload identity to the retry's exact
            // parameters; decode already verified the frame checksums.
            let retry_frame = Frame {
                kind,
                commit_seq: target_seq,
                version: target_version,
                key: key.to_string(),
                value: value.to_vec(),
                request_id: request_id.to_string(),
            };
            if retry_frame.payload_checksum() != scanned.frame.payload_checksum() {
                return Err(Error::InvalidState(format!(
                    "request {request_id} was already used for another operation: unresolved frame payload identity does not match the retry"
                )));
            }

            // Adopt the original frame: close the journal gap with the exact
            // extent the device already reported, then publish once.
            let extent = scanned.extent.clone();
            self.journal.append(&JournalRecord::Commit { seq: prepare.seq, extent: extent.clone() })?;
            if kind == FrameKind::Tombstone {
                self.catalog.publish_delete(key.to_string(), target_version, target_seq, request_id.to_string(), &extent)?;
            } else {
                self.catalog.publish_data(key.to_string(), target_version, target_seq, request_id.to_string(), extent)?;
            }
            let receipt = self
                .catalog
                .request_outcome(request_id)
                .expect("takeover just published the request outcome")
                .receipt(true);
            return Ok(Some(receipt));
        }
        Ok(None)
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

fn pending_conflict(request_id: &str, field: &str, persisted: &str, retry: &str) -> Error {
    Error::InvalidState(format!(
        "request {request_id} was already used for another operation: unresolved write {field} mismatch (persisted {persisted:?}, retry {retry:?})"
    ))
}

