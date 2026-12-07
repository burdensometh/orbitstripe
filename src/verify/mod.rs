//! Independent device scan, catalog comparison, and rebuild reference.

use crate::catalog::extent_identity;
use crate::catalog::Catalog;
use crate::device::{ScanStop, ZonedDevice};
use crate::error::{Error, Result};
use crate::types::{FrameKind, ScannedFrame, SegmentRecord, ZoneId, ZoneUsage};
use std::collections::{BTreeMap, BTreeSet, HashMap};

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
    pub quarantined_extents: usize,
    pub frozen_keys: usize,
    pub repaired_extents: usize,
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
    report.frozen_keys = catalog.frozen().len();
    report.quarantined_extents = catalog.quarantine().values().filter(|entry| !entry.repaired).count();
    report.repaired_extents = catalog.quarantine().values().filter(|entry| entry.repaired).count();
    let mut frames_by_identity = HashMap::new();
    let mut corrupt_by_identity = HashMap::new();
    let mut all = Vec::new();
    let mut failed_zones = BTreeSet::new();
    for scan in scans {
        if matches!(scan.stop, ScanStop::TornTail { .. }) { failed_zones.insert(scan.zone); }
        if let ScanStop::TornTail { offset, reason } = scan.stop {
            report.torn_tails += 1;
            let code = if catalog.is_zone_quarantined(scan.zone) { "ZONE_QUARANTINED" } else { "TORN_TAIL" };
            report.issues.push(VerifyIssue { severity: IssueSeverity::Warning, code, message: format!("scan stopped at {offset}: {reason}"), zone: Some(scan.zone), key: None });
        }
        for finding in scan.corrupt {
            let generation = device.report(finding.zone)?.generation;
            corrupt_by_identity.insert((finding.zone, finding.offset, generation), finding);
        }
        for scanned in scan.frames {
            report.frames_scanned += 1;
            let identity = extent_identity(&scanned.extent);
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
        if let Some(extent) = &record.extent {
            report.live_records_checked += 1;
            let identity = extent_identity(extent);
            referenced.insert(identity, record.key.clone());
            // Frozen keys keep pointing at a quarantined bad extent: that is a
            // recorded, stable condition, not fresh corruption.
            if catalog.is_frozen(&record.key) {
                let entry = catalog.quarantine_entry(extent);
                let code = if entry.map(|e| e.scope == crate::catalog::QuarantineScope::Zone).unwrap_or(false) { "ZONE_QUARANTINED" } else { "FROZEN_KEY_CORRUPT" };
                report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code, message: format!("key {} v{} is frozen on quarantined extent {}:{} pending proven repair", record.key, record.version, extent.zone, extent.offset), zone: Some(extent.zone), key: Some(record.key.clone()) });
                let usage = report.calculated_usage.entry(extent.zone).or_default();
                usage.physical_bytes = usage.physical_bytes.saturating_add(extent.physical_len);
                // The segment remains logically live: quarantine is an access
                // state, not a deletion, so its bytes stay in live accounting.
                usage.live_bytes = usage.live_bytes.saturating_add(extent.physical_len);
                usage.live_segments = usage.live_segments.saturating_add(1);
                continue;
            }
            match corrupt_by_identity.get(&identity) {
                Some(finding) => {
                    if catalog.is_extent_quarantined(extent) {
                        report.issues.push(VerifyIssue { severity: IssueSeverity::Warning, code: "QUARANTINED_EXTENT", message: format!("repaired history extent {}:{} remains quarantined: {}", extent.zone, extent.offset, finding.reason), zone: Some(extent.zone), key: Some(record.key.clone()) });
                    } else {
                        report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "CORRUPT_LIVE_FRAME", message: finding.reason.clone(), zone: Some(extent.zone), key: Some(record.key.clone()) });
                    }
                    let usage = report.calculated_usage.entry(extent.zone).or_default();
                    usage.physical_bytes = usage.physical_bytes.saturating_add(extent.physical_len);
                    usage.live_bytes = usage.live_bytes.saturating_add(extent.physical_len);
                    usage.live_segments = usage.live_segments.saturating_add(1);
                    continue;
                }
                None => {}
            }
            match frames_by_identity.get(&identity) {
                None => {
                    if catalog.is_zone_quarantined(extent.zone) {
                        report.issues.push(VerifyIssue { severity: IssueSeverity::Warning, code: "ZONE_QUARANTINED", message: format!("live extent {}:{} is inside a quarantined zone", extent.zone, extent.offset), zone: Some(extent.zone), key: Some(record.key.clone()) });
                        let usage = report.calculated_usage.entry(extent.zone).or_default();
                        usage.physical_bytes = usage.physical_bytes.saturating_add(extent.physical_len);
                        usage.live_bytes = usage.live_bytes.saturating_add(extent.physical_len);
                        usage.live_segments = usage.live_segments.saturating_add(1);
                    } else {
                        report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "MISSING_LIVE_FRAME", message: "catalog extent was not found in the device scan".into(), zone: Some(extent.zone), key: Some(record.key.clone()) });
                    }
                }
                Some(scanned) if scanned.frame.key != record.key || scanned.frame.version != record.version => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "CATALOG_FRAME_MISMATCH", message: format!("catalog version {} points to frame {} version {}", record.version, scanned.frame.key, scanned.frame.version), zone: Some(extent.zone), key: Some(record.key.clone()) }),
                Some(scanned) if scanned.frame.payload_checksum() != extent.checksum => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "CATALOG_CHECKSUM_MISMATCH", message: "catalog checksum differs from frame".into(), zone: Some(extent.zone), key: Some(record.key.clone()) }),
                Some(_) => {
                    let usage = report.calculated_usage.entry(extent.zone).or_default();
                    usage.live_bytes = usage.live_bytes.saturating_add(extent.physical_len);
                    usage.live_segments = usage.live_segments.saturating_add(1);
                }
            }
        }
        match report.reconstructed.get(&record.key) {
            // Authority is the version, not the physical frame: a relocation
            // (or a repair replica) carries the same version bytes under a
            // newer commit sequence, so equal versions mean equal authority.
            Some(rebuilt) if rebuilt.version == record.version => {}
            Some(rebuilt) => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "VERSION_AUTHORITY_DIVERGED", message: format!("catalog is v{}@{}, scan selects v{}@{}", record.version, record.commit_seq, rebuilt.version, rebuilt.commit_seq), zone: record.extent.as_ref().map(|e| e.zone), key: Some(record.key.clone()) }),
            None if record.is_deleted() => {}
            None if catalog.is_frozen(&record.key) => {}
            None => report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "REBUILD_MISSING_KEY", message: "independent rebuild did not find current key".into(), zone: record.extent.as_ref().map(|e| e.zone), key: Some(record.key.clone()) }),
        }
    }
    for scanned in &all {
        let identity = extent_identity(&scanned.extent);
        if !referenced.contains_key(&identity) && !failed_zones.contains(&scanned.extent.zone) {
            report.orphan_frames += 1;
            let usage = report.calculated_usage.entry(scanned.extent.zone).or_default();
            usage.dead_bytes = usage.dead_bytes.saturating_add(scanned.extent.physical_len);
        }
    }
    // Damaged frames that no live record references: stable warnings when the
    // quarantine registry already knows them, errors otherwise.  Referenced
    // bad extents were already accounted for in the live-record loop.
    for (_, finding) in &corrupt_by_identity {
        let generation = device.report(finding.zone)?.generation;
        let identity = (finding.zone, finding.offset, generation);
        if referenced.contains_key(&identity) { continue; }        let pseudo = crate::types::Extent { zone: finding.zone, offset: finding.offset, physical_len: finding.physical_len, logical_len: 0, checksum: finding.declared_checksum.unwrap_or(0), generation };
        if catalog.is_extent_quarantined(&pseudo) {
            report.issues.push(VerifyIssue { severity: IssueSeverity::Warning, code: "QUARANTINED_EXTENT", message: finding.reason.clone(), zone: Some(finding.zone), key: catalog.quarantine().get(&identity).map(|entry| entry.key.clone()) });
        } else {
            report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "CORRUPT_FRAME", message: finding.reason.clone(), zone: Some(finding.zone), key: None });
        }
        let usage = report.calculated_usage.entry(finding.zone).or_default();
        usage.physical_bytes = usage.physical_bytes.saturating_add(finding.physical_len);
    }
    for zone in device.reports() {
        // A zone whose scan stopped early cannot be fully accounted for; the
        // torn-tail / quarantine issue already reports the condition.
        if failed_zones.contains(&zone.id) { continue; }
        let calculated = report.calculated_usage.entry(zone.id).or_default().clone();
        let stored = catalog.zone_usage().get(&zone.id).cloned().unwrap_or_default();
        if calculated.physical_bytes != stored.physical_bytes || calculated.live_bytes != stored.live_bytes {
            report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "ZONE_ACCOUNTING_DIVERGED", message: format!("stored physical/live {}/{} differs from scan {}/{}", stored.physical_bytes, stored.live_bytes, calculated.physical_bytes, calculated.live_bytes), zone: Some(zone.id), key: None });
        }
        if calculated.physical_bytes > zone.write_pointer {
            report.issues.push(VerifyIssue { severity: IssueSeverity::Error, code: "FRAMES_PAST_FRONTIER", message: format!("scanned {} bytes beyond write pointer {}", calculated.physical_bytes, zone.write_pointer), zone: Some(zone.id), key: None });
        }
    }
    // Deterministic issue order so reopen and full-disk verification emit the
    // exact same report for the exact same bytes.
    report.issues.sort_by(|a, b| a.code.cmp(b.code).then(a.zone.cmp(&b.zone)).then(a.key.cmp(&b.key)).then(a.message.cmp(&b.message)));
    report.issues.dedup();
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
            (candidate.version, candidate.commit_seq) > (current.version, current.commit_seq)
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
    let extent = record.extent.as_ref().ok_or_else(|| Error::DeletedSegment(record.key.clone()))?;
    let frame = device.read_frame(extent)?;
    if frame.key != record.key || frame.version != record.version || frame.commit_seq > record.commit_seq {
        return Err(Error::InvalidState(format!("frame identity does not match catalog for {}", record.key)));
    }
    Ok(())
}
