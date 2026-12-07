//! Independent device scan, catalog comparison, and rebuild reference.

use crate::catalog::Catalog;
use crate::device::{ScanStop, ZonedDevice};
use crate::error::{Error, Result};
use crate::types::{FrameKind, ScannedFrame, SegmentRecord, ZoneId, ZoneUsage};
use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IssueSeverity { Warning, Error }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifyIssue {
    pub severity: IssueSeverity,
    pub code: &'static str,
    pub message: String,
    pub zone: Option<ZoneId>,
    pub key: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct VerifyReport {
    pub zones_scanned: usize,
    pub frames_scanned: usize,
    pub live_records_checked: usize,
    pub orphan_frames: usize,
    pub torn_tails: usize,
    pub issues: Vec<VerifyIssue>,
    pub reconstructed: BTreeMap<String, RebuiltRecord>,
    pub calculated_usage: BTreeMap<ZoneId, ZoneUsage>,
}

impl VerifyReport {
    pub fn ok(&self) -> bool { !self.issues.iter().any(|issue| issue.severity == IssueSeverity::Error) }
    pub fn error_count(&self) -> usize { self.issues.iter().filter(|i| i.severity == IssueSeverity::Error).count() }
    pub fn warning_count(&self) -> usize { self.issues.iter().filter(|i| i.severity == IssueSeverity::Warning).count() }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RebuiltRecord {
    pub key: String,
    pub version: u64,
    pub commit_seq: u64,
    pub extent: Option<crate::types::Extent>,
}

pub fn verify(device: &mut ZonedDevice, catalog: &Catalog) -> Result<VerifyReport> {
    let mut report = VerifyReport::default();
    let scans = device.scan_all(true)?;
    report.zones_scanned = scans.len();
    let mut frames_by_identity = HashMap::new();
    let mut all = Vec::new();
    for scan in scans {
        if let ScanStop::TornTail { offset, reason } = scan.stop {
            report.torn_tails += 1;
            report.issues.push(VerifyIssue { severity: IssueSeverity::Warning, code: "TORN_TAIL", message: format!("scan stopped at {offset}: {reason}"), zone: Some(scan.zone), key: None });
        }
        for scanned in scan.frames {
            report.frames_scanned += 1;
            let identity = (scanned.extent.zone, scanned.extent.offset, scanned.extent.generation);
            if frames_by_identity.insert(identity, scanned.clone()).is_some() {
                report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "DUPLICATE_EXTENT", message: "two scanned frames have the same identity".into(), zone: Some(scanned.extent.zone), key: Some(scanned.frame.key.clone()) });
            }
            let usage = report.calculated_usage.entry(scanned.extent.zone).or_default();
            usage.physical_bytes = usage.physical_bytes.saturating_add(scanned.extent.physical_len);
            usage.frame_count = usage.frame_count.saturating_add(1);
            all.push(scanned);
        }
    }
    report.reconstructed = rebuild_records(&all);
    let mut referenced = HashMap::new();
    for record in catalog.records() {
        // A deleted record's durable proof is its tombstone frame; it must be
        // present on the device and carried in the live accounting exactly like
        // a value extent, or the deletion could be silently lost.
        for extent in record.referenced_extents() {
            report.live_records_checked += 1;
            let identity = (extent.zone, extent.offset, extent.generation);
            referenced.insert(identity, record.key.clone());
            match frames_by_identity.get(&identity) {
                None => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "MISSING_LIVE_FRAME", message: "catalog extent was not found in the device scan".into(), zone: Some(extent.zone), key: Some(record.key.clone()) }),
                Some(scanned) if scanned.frame.key != record.key || scanned.frame.version != record.version => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "CATALOG_FRAME_MISMATCH", message: format!("catalog version {} points to frame {} version {}", record.version, scanned.frame.key, scanned.frame.version), zone: Some(extent.zone), key: Some(record.key.clone()) }),
                Some(scanned) if scanned.frame.payload_checksum() != extent.checksum => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "CATALOG_CHECKSUM_MISMATCH", message: "catalog checksum differs from frame".into(), zone: Some(extent.zone), key: Some(record.key.clone()) }),
                Some(scanned) if record.is_deleted() && scanned.frame.kind != FrameKind::Tombstone => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "DELETION_PROOF_NOT_TOMBSTONE", message: "deleted record points at a non-tombstone frame".into(), zone: Some(extent.zone), key: Some(record.key.clone()) }),
                Some(_) => {
                    let usage = report.calculated_usage.entry(extent.zone).or_default();
                    usage.live_bytes = usage.live_bytes.saturating_add(extent.physical_len);
                    usage.live_segments = usage.live_segments.saturating_add(1);
                }
            }
        }
        match report.reconstructed.get(&record.key) {
            Some(rebuilt) if rebuilt.version == record.version && rebuilt.commit_seq == record.commit_seq => {}
            Some(rebuilt) => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "VERSION_AUTHORITY_DIVERGED", message: format!("catalog is v{}@{}, scan selects v{}@{}", record.version, record.commit_seq, rebuilt.version, rebuilt.commit_seq), zone: record.proof_extent().map(|e| e.zone), key: Some(record.key.clone()) }),
            None => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "REBUILD_MISSING_KEY", message: "independent rebuild did not find current key".into(), zone: record.proof_extent().map(|e| e.zone), key: Some(record.key.clone()) }),
        }
    }
    for scanned in &all {
        let identity = (scanned.extent.zone, scanned.extent.offset, scanned.extent.generation);
        if !referenced.contains_key(&identity) {
            report.orphan_frames += 1;
            let usage = report.calculated_usage.entry(scanned.extent.zone).or_default();
            usage.dead_bytes = usage.dead_bytes.saturating_add(scanned.extent.physical_len);
        }
    }
    for zone in device.reports() {
        let calculated = report.calculated_usage.entry(zone.id).or_default().clone();
        let stored = catalog.zone_usage().get(&zone.id).cloned().unwrap_or_default();
        if calculated.physical_bytes != stored.physical_bytes || calculated.live_bytes != stored.live_bytes {
            report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "ZONE_ACCOUNTING_DIVERGED", message: format!("stored physical/live {}/{} differs from scan {}/{}", stored.physical_bytes, stored.live_bytes, calculated.physical_bytes, calculated.live_bytes), zone: Some(zone.id), key: None });
        }
        if calculated.physical_bytes > zone.write_pointer {
            report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "FRAMES_PAST_FRONTIER", message: format!("scanned {} bytes beyond write pointer {}", calculated.physical_bytes, zone.write_pointer), zone: Some(zone.id), key: None });
        }
    }
    Ok(report)
}

pub fn rebuild_records(frames: &[ScannedFrame]) -> BTreeMap<String, RebuiltRecord> {
    let mut rebuilt = BTreeMap::new();
    for scanned in frames {
        let frame = &scanned.frame;
        let candidate = RebuiltRecord {
            key: frame.key.clone(), version: frame.version, commit_seq: frame.commit_seq,
            extent: if frame.kind == FrameKind::Tombstone { None } else { Some(scanned.extent.clone()) },
        };
        let replace = rebuilt.get(&frame.key).map(|current: &RebuiltRecord| {
            // The rebuild selects the newest logical fact, never merely the
            // newest bytes on disk.  A tombstone at version v deletes every
            // value with version <= v even if those values sit in a later
            // generation or carry a larger commit sequence.  Relocated copies
            // keep the original version, so this ordering is stable across
            // zone reset and reclamation.
            let current_deleted = current.extent.is_none();
            let candidate_deleted = candidate.extent.is_none();
            if candidate_deleted != current_deleted {
                if candidate_deleted {
                    candidate.version >= current.version
                } else {
                    candidate.version > current.version
                }
            } else {
                (candidate.version, candidate.commit_seq) > (current.version, current.commit_seq)
            }
        }).unwrap_or(true);
        if replace { rebuilt.insert(frame.key.clone(), candidate); }
    }
    rebuilt
}

pub fn require_clean(report: &VerifyReport) -> Result<()> {
    if report.ok() { Ok(()) } else {
        let first = report.issues.iter().find(|i| i.severity == IssueSeverity::Error).unwrap();
        Err(Error::InvalidState(format!("verification failed with {} errors; first {}: {}", report.error_count(), first.code, first.message)))
    }
}

pub fn compare_catalog_rebuild(catalog: &Catalog, rebuilt: &BTreeMap<String, RebuiltRecord>) -> Vec<String> {
    let mut differences = Vec::new();
    for record in catalog.records() {
        match rebuilt.get(&record.key) {
            None => differences.push(format!("{} missing from rebuild", record.key)),
            Some(value) if value.version != record.version => differences.push(format!("{} version {} != {}", record.key, record.version, value.version)),
            Some(value) if value.extent != record.extent => differences.push(format!("{} extent differs", record.key)),
            _ => {}
        }
    }
    for key in rebuilt.keys() {
        if catalog.lookup_any(key).is_none() { differences.push(format!("{key} appears only in rebuild")); }
    }
    differences
}

pub fn validate_record_bytes(device: &mut ZonedDevice, record: &SegmentRecord) -> Result<()> {
    let extent = record.proof_extent().ok_or_else(|| Error::InvalidState(format!("record {} has no durable proof extent", record.key)))?;
    let frame = device.read_frame(extent)?;
    let kind_matches = if record.is_deleted() { frame.kind == FrameKind::Tombstone } else { frame.kind != FrameKind::Tombstone };
    if frame.key != record.key || frame.version != record.version || !kind_matches || frame.commit_seq > record.commit_seq {
        return Err(Error::InvalidState(format!("frame identity does not match catalog for {}", record.key)));
    }
    Ok(())
}

