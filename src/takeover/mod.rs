//! Offline-zone takeover.
//!
//! When the device reports a zone offline, foreground writes can no longer use
//! it but its surviving frames may still be readable.  Takeover runs two
//! ordered phases and publishes them as one journaled transaction:
//!
//! 1. every current segment whose extent still reads is relocated outside the
//!    failed zone, preserving its logical version and bytes;
//! 2. every current segment whose extent cannot be read is reclassified as
//!    damaged, keyed by name, with the failed extent retained only as
//!    forensics.  No older frame can therefore masquerade as its current value.
//!
//! The catalog swap happens once, behind a `takeover-commit` journal boundary,
//! so a crash before that boundary leaves the old authoritative mapping intact
//! and recovery simply discards the prepared-but-uncommitted work.

use crate::append::{AppendCoordinator, AppendPolicy};
use crate::catalog::{Catalog, DamagedSegment};
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::recovery::{Journal, JournalRecord};
use crate::types::{Extent, FaultPoint, SegmentDamage, ZoneId, ZoneState};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TakeoverReport {
    pub zone: ZoneId,
    pub segments_moved: usize,
    pub segments_damaged: usize,
    pub moved_keys: Vec<String>,
    pub damaged_keys: Vec<String>,
    pub logical_bytes_moved: u64,
    pub physical_bytes_written: u64,
    pub commit_seq: u64,
}

impl TakeoverReport {
    /// Every current key affected by the failed zone, in stable key order.
    /// Catalog, zone status, and verification all enumerate this same set.
    pub fn affected_keys(&self) -> Vec<String> {
        let mut keys = self.moved_keys.iter().cloned().chain(self.damaged_keys.iter().cloned()).collect::<Vec<_>>();
        keys.sort();
        keys.dedup();
        keys
    }
}

/// Take over an offline zone.  The zone must already have been reported
/// offline, which simultaneously blocks all new writes into it.
pub fn take_over_offline_zone(
    device: &mut ZonedDevice,
    catalog: &mut Catalog,
    journal: &mut Journal,
    zone: ZoneId,
    fault: FaultPoint,
) -> Result<TakeoverReport> {
    let report = device.report(zone)?.clone();
    if report.state != ZoneState::Offline {
        return Err(Error::InvalidState(format!("zone {zone} is {} but takeover requires offline", report.state)));
    }
    let mut live = catalog.live_in_zone(zone);
    live.sort_by(|a, b| a.key.cmp(&b.key));
    if live.is_empty() {
        // Idempotent: a second takeover after the catalog has moved everything
        // off the zone reports an empty, already-finished transaction.
        return Ok(TakeoverReport {
            zone, segments_moved: 0, segments_damaged: 0, moved_keys: Vec::new(),
            damaged_keys: Vec::new(), logical_bytes_moved: 0, physical_bytes_written: 0,
            commit_seq: catalog.last_commit_seq(),
        });
    }
    let seq = catalog.next_commit_seq()?;
    journal.append(&JournalRecord::TakeoverBegin { seq, zone })?;

    let mut moves: Vec<(String, Extent, Extent)> = Vec::new();
    let mut damaged: Vec<DamagedSegment> = Vec::new();
    let mut logical = 0u64;
    let mut physical = 0u64;

    for (index, record) in live.iter().enumerate() {
        let old = record.extent.as_ref().ok_or_else(|| Error::InvalidState("live takeover record has no extent".into()))?.clone();
        match device.read_frame(&old) {
            Ok(source) => {
                if source.key != record.key || source.version != record.version {
                    return Err(Error::InvalidState(format!("offline frame disagrees with catalog for {}", record.key)));
                }
                let mut coordinator = AppendCoordinator {
                    device, catalog, journal,
                    policy: AppendPolicy { reserve_empty_zones: 0, close_open_zone_on_miss: true },
                };
                let request_id = format!("takeover:{seq}:{}", record.key);
                let new = coordinator.append_relocated(&source, seq, request_id, zone, FaultPoint::None)?;
                journal.append(&JournalRecord::TakeoverMove { seq, key: record.key.clone(), old_extent: old.clone(), new_extent: new.clone() })?;
                logical = logical.saturating_add(new.logical_len);
                physical = physical.saturating_add(new.physical_len);
                moves.push((record.key.clone(), old, new));
            }
            Err(err) => {
                // The current value cannot be recovered.  Record the key as
                // damaged rather than silently falling back to any older frame
                // still present on the device.
                let reason = format!("current extent {}:{} unreadable: {err}", old.zone, old.offset);
                let damage = SegmentDamage {
                    zone: old.zone,
                    offset: old.offset,
                    version: record.version,
                    commit_seq: record.commit_seq,
                    reason: reason.clone(),
                };
                journal.append(&JournalRecord::TakeoverDamage {
                    seq,
                    damaged: DamagedSegment {
                        key: record.key.clone(),
                        version: record.version,
                        commit_seq: record.commit_seq,
                        request_id: record.request_id.clone(),
                        damage,
                    },
                })?;
                damaged.push(DamagedSegment {
                    key: record.key.clone(),
                    version: record.version,
                    commit_seq: record.commit_seq,
                    request_id: record.request_id.clone(),
                    damage: SegmentDamage { zone: old.zone, offset: old.offset, version: record.version, commit_seq: record.commit_seq, reason },
                });
            }
        }
        if fault == FaultPoint::AfterRelocateOne && index == 0 {
            return Err(Error::FaultInjected(fault.as_str().into()));
        }
    }

    if fault == FaultPoint::BeforeCatalogRelocateCommit {
        return Err(Error::FaultInjected(fault.as_str().into()));
    }
    journal.append(&JournalRecord::TakeoverCommit { seq, zone })?;
    catalog.commit_takeover(seq, zone, &moves, &damaged)?;

    let mut moved_keys: Vec<String> = moves.iter().map(|(key, _, _)| key.clone()).collect();
    let mut damaged_keys: Vec<String> = damaged.iter().map(|item| item.key.clone()).collect();
    moved_keys.sort();
    damaged_keys.sort();
    Ok(TakeoverReport {
        zone,
        segments_moved: moves.len(),
        segments_damaged: damaged.len(),
        moved_keys,
        damaged_keys,
        logical_bytes_moved: logical,
        physical_bytes_written: physical,
        commit_seq: seq,
    })
}
