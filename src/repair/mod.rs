//! Quarantine and proof-gated repair workflow for damaged extents.
//!
//! The workflow has three durable stages and never guesses:
//!
//! 1. [`diagnose`] scans the device and classifies every damaged live extent
//!    as an isolated key failure or evidence of a zone-wide failure, and
//!    searches the device for replicas that *prove* the frozen version's
//!    bytes via the logical checksum.
//! 2. [`quarantine_corruption`] freezes each affected key (writes are refused
//!    while the version facts are retained) and records the bad extent in a
//!    durable quarantine registry; zone-wide failures additionally take the
//!    zone offline.  Every change is journaled before the catalog moves.
//! 3. [`repair_frozen_key`] only succeeds when a healthy frame proves the same
//!    key, version, and value bytes.  An older version can never silently take
//!    over, and the catalog switch plus quarantine bookkeeping commit as one
//!    journaled transaction.

use crate::catalog::{extent_identity, Catalog, FrozenRecord, QuarantineScope, ZoneQuarantine};
use crate::device::{CorruptFrameFinding, ScanStop, ZonedDevice};
use crate::error::{Error, Result};
use crate::recovery::{Journal, JournalRecord};
use crate::types::{logical_checksum, CommitSeq, Extent, ScannedFrame, ZoneId, ZoneState};
use std::collections::BTreeMap;

/// What the independent scan established for one damaged live extent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CorruptionFinding {
    pub key: String,
    pub version: u64,
    pub bad_extent: Extent,
    pub scope: QuarantineScope,
    pub reason: String,
    pub zone: ZoneId,
}

/// A healthy frame that carries the exact bytes of a frozen version.  The
/// proof is `(key, version, logical checksum)`; frame kind, commit sequence,
/// and physical placement do not matter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairCandidate {
    pub key: String,
    pub version: u64,
    pub replica: Extent,
    pub logical_checksum: u64,
}

#[derive(Clone, Debug, Default)]
pub struct DiagnosisReport {
    /// Damage to extents the catalog currently publishes as live.
    pub findings: Vec<CorruptionFinding>,
    /// Same-version, same-byte replicas available per key.
    pub candidates: BTreeMap<String, Vec<RepairCandidate>>,
    /// Keys already frozen from an earlier quarantine pass.
    pub already_frozen: Vec<String>,
    /// Zones whose scan cannot proceed past a damaged header.
    pub zone_failures: BTreeMap<ZoneId, String>,
    /// Damaged frames that no live catalog record references (already
    /// superseded history, or retained quarantine evidence).
    pub orphan_corruption: Vec<CorruptFrameFinding>,
}

impl DiagnosisReport {
    pub fn has_live_corruption(&self) -> bool { !self.findings.is_empty() || !self.zone_failures.is_empty() }
    pub fn repairable_keys(&self) -> Vec<String> {
        self.findings.iter().map(|f| &f.key).filter(|key| self.candidates.get(*key).map(|v| !v.is_empty()).unwrap_or(false)).cloned().collect()
    }
    pub fn unrepairable_keys(&self) -> Vec<String> {
        let mut out: Vec<String> = self.findings.iter().map(|f| f.key.clone())
            .filter(|key| self.candidates.get(key).map(|v| v.is_empty()).unwrap_or(true))
            .collect();
        out.extend(self.already_frozen.iter()
            .filter(|key| self.candidates.get(*key).map(|v| v.is_empty()).unwrap_or(true))
            .cloned());
        out.sort();
        out.dedup();
        out
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuarantineReport {
    pub frozen_keys: Vec<String>,
    pub quarantined_extents: Vec<Extent>,
    pub zones_taken_offline: Vec<ZoneId>,
    pub seq: CommitSeq,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairReport {
    pub key: String,
    pub version: u64,
    pub old_extent: Extent,
    pub replica: Extent,
    pub seq: CommitSeq,
}

/// Independent diagnosis: scan every zone, correlate damage with live catalog
/// records, and locate proven same-version replicas.  This function never
/// mutates anything.
pub fn diagnose(device: &mut ZonedDevice, catalog: &Catalog) -> Result<DiagnosisReport> {
    let scans = device.scan_all(true)?;
    let mut report = DiagnosisReport::default();
    let mut healthy: Vec<ScannedFrame> = Vec::new();
    let mut corrupt_by_identity: BTreeMap<(ZoneId, u64, u64), CorruptFrameFinding> = BTreeMap::new();

    for scan in &scans {
        if let ScanStop::TornTail { reason, .. } = &scan.stop {
            report.zone_failures.insert(scan.zone, reason.clone());
        }
        for finding in scan.corrupt.clone() {
            let generation = device.report(finding.zone)?.generation;
            corrupt_by_identity.insert((finding.zone, finding.offset, generation), finding);
        }
        healthy.extend(scan.frames.iter().cloned());
    }

    // Correlate damaged frames with the catalog's live extents.
    let mut live_by_identity: BTreeMap<(ZoneId, u64, u64), (String, u64, Extent)> = BTreeMap::new();
    for record in catalog.records() {
        if let Some(extent) = &record.extent {
            live_by_identity.insert(extent_identity(extent), (record.key.clone(), record.version, extent.clone()));
        }
    }
    for (identity, finding) in &corrupt_by_identity {
        match live_by_identity.get(identity) {
            Some((key, version, extent)) => {
                let scope = if report.zone_failures.contains_key(&finding.zone) { QuarantineScope::Zone } else { QuarantineScope::Key };
                report.findings.push(CorruptionFinding {
                    key: key.clone(), version: *version, bad_extent: extent.clone(),
                    scope, reason: finding.reason.clone(), zone: finding.zone,
                });
            }
            None => report.orphan_corruption.push(finding.clone()),
        }
    }

    // A zone whose header-level scan died may hide a live extent completely:
    // the catalog still points into it but no frame (and no corrupt finding)
    // came back.  Classify every such record as a zone-scope failure.
    for record in catalog.records() {
        if let Some(extent) = &record.extent {
            if let Some(reason) = report.zone_failures.get(&extent.zone).cloned() {
                let identity = extent_identity(extent);
                let already = report.findings.iter().any(|f| f.bad_extent == *extent);
                if !already && !corrupt_by_identity.contains_key(&identity) {
                    report.findings.push(CorruptionFinding {
                        key: record.key.clone(), version: record.version, bad_extent: extent.clone(),
                        scope: QuarantineScope::Zone, reason, zone: extent.zone,
                    });
                }
            }
        }
    }
    report.findings.sort_by(|a, b| a.key.cmp(&b.key).then(a.bad_extent.offset.cmp(&b.bad_extent.offset)));
    report.already_frozen = catalog.frozen().keys().cloned().collect();

    // Locate replicas that prove the same version's bytes.  Frames for a
    // quarantined zone or quarantined extent are never accepted as proof.
    let wanted: BTreeMap<&str, (u64, u64)> = catalog.records().filter_map(|record| {
        if record.extent.is_some() { Some((record.key.as_str(), (record.version, record.logical_checksum))) } else { None }
    }).collect();
    for scanned in &healthy {
        let frame = &scanned.frame;
        let Some((version, expected_logical)) = wanted.get(frame.key.as_str()).copied() else { continue };
        if frame.version != version { continue; } // older or newer versions can never repair
        let logical = logical_checksum(&frame.key, frame.version, &frame.value);
        if logical != expected_logical { continue; }
        if catalog.is_extent_quarantined(&scanned.extent) { continue; }
        if catalog.is_zone_quarantined(scanned.extent.zone) { continue; }
        if let Some(record) = catalog.lookup_any(&frame.key) {
            if record.extent.as_ref() == Some(&scanned.extent) { continue; } // not a replica, the live extent itself
        }
        let list = report.candidates.entry(frame.key.clone()).or_default();
        if !list.iter().any(|candidate| candidate.replica == scanned.extent) {
            list.push(RepairCandidate { key: frame.key.clone(), version, replica: scanned.extent.clone(), logical_checksum: logical });
        }
    }
    for list in report.candidates.values_mut() {
        list.sort_by(|a, b| a.replica.zone.cmp(&b.replica.zone).then(a.replica.offset.cmp(&b.replica.offset)));
    }
    Ok(report)
}

/// Freeze every key with damaged live extents and quarantine their bad
/// extents.  Zone-scope failures take the zone offline first.  Each catalog
/// move follows a synced journal record, so reopening replays the exact same
/// isolation state.
pub fn quarantine_corruption(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal) -> Result<QuarantineReport> {
    let diagnosis = diagnose(device, catalog)?;
    if !diagnosis.has_live_corruption() && catalog.frozen().is_empty() {
        return Ok(QuarantineReport { frozen_keys: Vec::new(), quarantined_extents: Vec::new(), zones_taken_offline: Vec::new(), seq: catalog.last_commit_seq() });
    }
    let mut report = QuarantineReport { frozen_keys: Vec::new(), quarantined_extents: Vec::new(), zones_taken_offline: Vec::new(), seq: catalog.last_commit_seq() };

    // Zone-wide failures: durable zone quarantine plus offline device state.
    for (zone, reason) in &diagnosis.zone_failures {
        if catalog.is_zone_quarantined(*zone) { continue; }
        let seq = catalog.next_commit_seq()?;
        journal.append(&JournalRecord::QuarantineZone { seq, zone: *zone, reason: reason.clone() })?;
        catalog.quarantine_zone(ZoneQuarantine { zone: *zone, reason: reason.clone(), seq })?;
        if device.report(*zone)?.state != ZoneState::Offline {
            device.mark_offline(*zone)?;
        }
        report.zones_taken_offline.push(*zone);
    }

    // Per-key freezes with the bad extent retained as quarantine evidence.
    for finding in &diagnosis.findings {
        if catalog.is_frozen(&finding.key) {
            if let Some(entry) = catalog.quarantine_entry(&finding.bad_extent) {
                report.quarantined_extents.push(entry.extent.clone());
            }
            continue;
        }
        let record = catalog.lookup_any(&finding.key).ok_or_else(|| Error::SegmentNotFound(finding.key.clone()))?;
        if record.extent.as_ref() != Some(&finding.bad_extent) {
            return Err(Error::InvalidState(format!("catalog moved under quarantine for {}", finding.key)));
        }
        let seq = catalog.next_commit_seq()?;
        let frozen = FrozenRecord {
            key: finding.key.clone(),
            version: finding.version,
            bad_extent: finding.bad_extent.clone(),
            logical_checksum: record.logical_checksum,
            scope: finding.scope,
            reason: finding.reason.clone(),
            seq,
        };
        journal.append(&JournalRecord::FreezeKey {
            seq, key: frozen.key.clone(), version: frozen.version, bad_extent: frozen.bad_extent.clone(),
            logical: frozen.logical_checksum, scope: frozen.scope, reason: frozen.reason.clone(),
        })?;
        catalog.freeze_key(frozen)?;
        report.frozen_keys.push(finding.key.clone());
        report.quarantined_extents.push(finding.bad_extent.clone());
    }
    report.seq = catalog.last_commit_seq();
    report.frozen_keys.sort();
    report.quarantined_extents.sort_by(|a, b| a.zone.cmp(&b.zone).then(a.offset.cmp(&b.offset)));
    report.zones_taken_offline.sort();
    Ok(report)
}

/// Repair one frozen key using a replica that proves the frozen version's
/// bytes.  The repair transaction is: durable `repair-begin` naming the exact
/// replica, verification of the proof against the live device, then durable
/// `repair-commit` and one atomic catalog swap that leaves the old extent
/// quarantined (marked repaired).  A crash between begin and commit never
/// publishes a partial mapping: on reopen the begin is ignored (like a prepare
/// without a commit), the key stays frozen, and the repair can be retried.
pub fn repair_frozen_key(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, key: &str) -> Result<RepairReport> {
    let frozen = catalog.frozen_record(key).ok_or_else(|| Error::InvalidState(format!("key {key} is not frozen")))?.clone();
    let diagnosis = diagnose(device, catalog)?;
    let candidates = diagnosis.candidates.get(key).cloned().unwrap_or_default();
    let candidate = candidates.into_iter().next().ok_or_else(|| {
        Error::NoReplica { key: key.to_string(), version: frozen.version, reason: "no healthy frame proves the same key, version, and value bytes".into() }
    })?;
    if candidate.version != frozen.version || candidate.logical_checksum != frozen.logical_checksum {
        return Err(Error::NoReplica { key: key.to_string(), version: frozen.version, reason: "candidate does not prove the frozen version bytes".into() });
    }
    // Re-read the replica from the device at commit time: a candidate derived
    // from a scan must still decode and still carry the proven bytes.
    let frame = device.read_frame(&candidate.replica).map_err(|err| Error::NoReplica { key: key.to_string(), version: frozen.version, reason: err.to_string() })?;
    let logical = logical_checksum(&frame.key, frame.version, &frame.value);
    if frame.key != key || frame.version != frozen.version || logical != frozen.logical_checksum {
        return Err(Error::NoReplica { key: key.to_string(), version: frozen.version, reason: "replica bytes no longer match the frozen version".into() });
    }
    let seq = catalog.next_commit_seq()?;
    journal.append(&JournalRecord::RepairBegin { seq, key: key.to_string(), version: frozen.version, replica: candidate.replica.clone(), logical })?;
    journal.append(&JournalRecord::RepairCommit {
        seq, key: key.to_string(), version: frozen.version,
        old_extent: frozen.bad_extent.clone(), replica: candidate.replica.clone(), logical,
    })?;
    catalog.commit_repair(key, seq, candidate.replica.clone(), logical)?;
    Ok(RepairReport { key: key.to_string(), version: frozen.version, old_extent: frozen.bad_extent, replica: candidate.replica, seq })
}

/// Repair every frozen key that currently has a proven replica.  Keys without
/// proof stay frozen and are returned in `unrepaired`.
pub fn repair_all_proven(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal) -> Result<(Vec<RepairReport>, Vec<String>)> {
    let mut repaired = Vec::new();
    let mut unrepaired = Vec::new();
    let keys: Vec<String> = catalog.frozen().keys().cloned().collect();
    for key in keys {
        match repair_frozen_key(device, catalog, journal, &key) {
            Ok(report) => repaired.push(report),
            Err(Error::NoReplica { .. }) => unrepaired.push(key),
            Err(err) => return Err(err),
        }
    }
    Ok((repaired, unrepaired))
}
