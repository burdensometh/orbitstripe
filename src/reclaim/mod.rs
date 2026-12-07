//! Victim selection and crash-safe relocation of live extents.

use crate::append::{AppendCoordinator, AppendPolicy};
use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::recovery::{Journal, JournalRecord};
use crate::types::{FaultPoint, FrameKind, ZoneId, ZoneState};

#[derive(Clone, Debug)]
pub struct ReclaimPolicy {
    pub minimum_garbage_ratio_millis: u32,
    pub minimum_dead_bytes: u64,
    pub prefer_closed: bool,
}

impl Default for ReclaimPolicy {
    fn default() -> Self { Self { minimum_garbage_ratio_millis: 250, minimum_dead_bytes: 512, prefer_closed: true } }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimCandidate {
    pub zone: ZoneId,
    pub physical_bytes: u64,
    pub live_bytes: u64,
    pub dead_bytes: u64,
    pub garbage_ratio_millis: u32,
    pub score: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimReport {
    pub victim: ZoneId,
    pub segments_moved: usize,
    pub logical_bytes_moved: u64,
    pub physical_bytes_written: u64,
    pub dead_bytes_reclaimed: u64,
    pub write_amplification_millis: u32,
    pub reset_generation: u64,
}

pub fn candidates(device: &ZonedDevice, catalog: &Catalog, policy: &ReclaimPolicy) -> Vec<ReclaimCandidate> {
    let mut result = Vec::new();
    for report in device.reports() {
        if matches!(report.state, ZoneState::Empty | ZoneState::Open | ZoneState::Offline) { continue; }
        let usage = catalog.zone_usage().get(&report.id).cloned().unwrap_or_default();
        let ratio = usage.garbage_ratio_millis();
        if usage.dead_bytes < policy.minimum_dead_bytes || ratio < policy.minimum_garbage_ratio_millis { continue; }
        let closed_bonus = if policy.prefer_closed && report.state == ZoneState::Closed { 1_000_000u64 } else { 0 };
        let score = closed_bonus + u64::from(ratio) * 100_000 + usage.dead_bytes.saturating_sub(usage.live_bytes / 2);
        result.push(ReclaimCandidate { zone: report.id, physical_bytes: usage.physical_bytes, live_bytes: usage.live_bytes, dead_bytes: usage.dead_bytes, garbage_ratio_millis: ratio, score });
    }
    result.sort_by(|a, b| b.score.cmp(&a.score).then_with(|| a.zone.cmp(&b.zone)));
    result
}

pub fn reclaim_one(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, policy: &ReclaimPolicy, fault: FaultPoint) -> Result<ReclaimReport> {
    let candidate = candidates(device, catalog, policy).into_iter().next().ok_or_else(|| Error::ReclaimUnavailable("no zone meets the garbage threshold".into()))?;
    reclaim_zone(device, catalog, journal, candidate.zone, fault)
}

pub fn reclaim_zone(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, victim: ZoneId, fault: FaultPoint) -> Result<ReclaimReport> {
    let victim_report = device.report(victim)?.clone();
    if matches!(victim_report.state, ZoneState::Empty | ZoneState::Open | ZoneState::Offline) {
        return Err(Error::ReclaimUnavailable(format!("zone {victim} is {}", victim_report.state)));
    }
    // Deleted segments are part of the live set here: their tombstone frames
    // are the only proof that older data versions must not be rebuilt, so they
    // must be relocated (or otherwise kept) before the victim is reset.
    let live = catalog.live_in_zone(victim);
    let seq = catalog.next_commit_seq()?;
    journal.append(&JournalRecord::RelocateBegin { seq, victim })?;
    let mut moves = Vec::new();
    let mut logical = 0u64;
    let mut physical = 0u64;
    for (index, record) in live.iter().enumerate() {
        let old = record.proof_extent().ok_or_else(|| Error::InvalidState("live relocation record has no proof extent".into()))?.clone();
        let source = device.read_frame(&old)?;
        if source.key != record.key || source.version != record.version { return Err(Error::InvalidState(format!("victim frame disagrees with catalog for {}", record.key))); }
        if record.is_deleted() && source.kind != FrameKind::Tombstone { return Err(Error::InvalidState(format!("deleted record {} does not point at a tombstone", record.key))); }
        let mut coordinator = AppendCoordinator { device, catalog, journal, policy: AppendPolicy { reserve_empty_zones: 0, close_open_zone_on_miss: true } };
        let request_id = format!("relocate:{seq}:{}", record.key);
        let move_fault = if fault == FaultPoint::AfterRelocateOne && index == 0 { FaultPoint::None } else { FaultPoint::None };
        let new = coordinator.append_relocated(&source, seq, request_id, victim, move_fault)?;
        coordinator.journal.append(&JournalRecord::RelocateMove { seq, key: record.key.clone(), old_extent: old.clone(), new_extent: new.clone() })?;
        logical = logical.saturating_add(new.logical_len);
        physical = physical.saturating_add(new.physical_len);
        moves.push((record.key.clone(), old, new));
        if fault == FaultPoint::AfterRelocateOne && index == 0 { return Err(Error::FaultInjected(fault.as_str().into())); }
    }
    if fault == FaultPoint::BeforeCatalogRelocateCommit { return Err(Error::FaultInjected(fault.as_str().into())); }
    journal.append(&JournalRecord::RelocateCommit { seq })?;
    catalog.commit_relocations(seq, &moves)?;
    if fault == FaultPoint::BeforeVictimReset { return Err(Error::FaultInjected(fault.as_str().into())); }
    device.reset_zone(victim)?;
    let generation = device.report(victim)?.generation;
    journal.append(&JournalRecord::ZoneReset { seq, zone: victim, generation })?;
    catalog.forget_zone_after_reset(victim)?;
    let dead = catalog.zone_usage().get(&victim).map(|u| u.dead_bytes).unwrap_or(0).max(victim_report.write_pointer.saturating_sub(logical));
    let amp = if logical == 0 { 0 } else { ((physical.saturating_mul(1000)) / logical).min(u32::MAX as u64) as u32 };
    Ok(ReclaimReport { victim, segments_moved: moves.len(), logical_bytes_moved: logical, physical_bytes_written: physical, dead_bytes_reclaimed: dead, write_amplification_millis: amp, reset_generation: generation })
}

