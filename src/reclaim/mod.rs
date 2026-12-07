//! Victim selection and crash-safe, queryable reclaim transactions.
//!
//! A reclaim run is a durable transaction with three observable phases:
//!
//! 1. `moving` — relocation frames are written outside the victim while every
//!    catalog key keeps pointing at its old extent.  Readers therefore never
//!    observe a half-switched directory.
//! 2. `committed` — one journal boundary publishes the complete key-to-extent
//!    switch inside a single catalog mutation epoch.
//! 3. reset — the victim is erased only after zero live records reference it.
//!
//! Cancellation while moving keeps the old mapping authoritative and leaves
//! every relocation frame behind as a classified reclaimable orphan.  Reopening
//! the store reconstructs the transaction from the journal and the checkpoint,
//! so the caller can either resume it or abort it.

use crate::append::{AppendCoordinator, AppendPolicy};
use crate::catalog::{Catalog, ReclaimTransaction, ReclaimTxnState};
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::recovery::{Journal, JournalRecord};
use crate::types::{CommitSeq, FaultPoint, ZoneId, ZoneState};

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
    pub seq: CommitSeq,
    pub segments_moved: usize,
    pub logical_bytes_moved: u64,
    pub physical_bytes_written: u64,
    pub dead_bytes_reclaimed: u64,
    pub write_amplification_millis: u32,
    pub reset_generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimAbortReport {
    pub seq: CommitSeq,
    pub victim: ZoneId,
    pub orphan_frames: usize,
    pub orphan_bytes: u64,
}

/// Queryable snapshot of the durable reclaim transaction, safe to expose to
/// callers without borrowing the catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimTxnStatus {
    pub seq: CommitSeq,
    pub victim: ZoneId,
    pub state: ReclaimTxnState,
    pub moves_planned: usize,
    pub moves_recorded: usize,
    pub orphan_frames: usize,
    pub orphan_bytes: u64,
}

impl ReclaimTxnStatus {
    pub fn from_txn(txn: &ReclaimTransaction) -> Self {
        let (orphan_frames, orphan_bytes) = match txn.state {
            ReclaimTxnState::Moving | ReclaimTxnState::Aborted => (
                txn.moves.len(),
                txn.moves.iter().map(|m| m.new_extent.physical_len).sum(),
            ),
            ReclaimTxnState::Committed => (0, 0),
        };
        Self {
            seq: txn.seq,
            victim: txn.victim,
            state: txn.state,
            moves_planned: txn.moves.len(),
            moves_recorded: txn.moves.len(),
            orphan_frames,
            orphan_bytes,
        }
    }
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

fn select_victim(device: &ZonedDevice, catalog: &Catalog, policy: &ReclaimPolicy) -> Result<ZoneId> {
    catalog.ensure_no_active_reclaim()?;
    candidates(device, catalog, policy).into_iter().next().map(|c| c.zone).ok_or_else(|| Error::ReclaimUnavailable("no zone meets the garbage threshold".into()))
}

/// Backward-compatible one-shot entry point: begin, move every live record,
/// publish the atomic mapping switch, and reset the victim.
pub fn reclaim_one(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, policy: &ReclaimPolicy, fault: FaultPoint) -> Result<ReclaimReport> {
    let victim = select_victim(device, catalog, policy)?;
    reclaim_zone(device, catalog, journal, victim, fault)
}

/// Backward-compatible explicit-victim entry point over the phased API.
pub fn reclaim_zone(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, victim: ZoneId, fault: FaultPoint) -> Result<ReclaimReport> {
    begin_reclaim(device, catalog, journal, victim)?;
    let seq = catalog.reclaim_transaction().map(|t| t.seq).unwrap();
    drive_moves(device, catalog, journal, seq, fault)?;
    commit_reclaim(device, catalog, journal, seq, fault)?;
    finish_reset(device, catalog, journal, seq, fault)
}

/// Phase one: open the durable transaction.  Nothing is moved yet and no key
/// mapping changes.
pub fn begin_reclaim(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, victim: ZoneId) -> Result<ReclaimTxnStatus> {
    catalog.ensure_no_active_reclaim()?;
    let victim_report = device.report(victim)?.clone();
    if matches!(victim_report.state, ZoneState::Empty | ZoneState::Open | ZoneState::Offline) {
        return Err(Error::ReclaimUnavailable(format!("zone {victim} is {}", victim_report.state)));
    }
    let seq = catalog.next_commit_seq()?;
    journal.append(&JournalRecord::RelocateBegin { seq, victim })?;
    catalog.begin_reclaim(seq, victim)?;
    Ok(catalog.reclaim_transaction().map(ReclaimTxnStatus::from_txn).unwrap())
}

/// Phase two: write relocation frames for live victim records that this
/// transaction has not already copied.  Repeated calls after an interruption
/// skip completed moves, so a reopened store can resume the same transaction.
pub fn drive_moves(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, seq: CommitSeq, fault: FaultPoint) -> Result<ReclaimTxnStatus> {
    let (victim, live) = {
        let txn = require_txn(catalog, seq)?;
        if txn.state != ReclaimTxnState::Moving { return Err(Error::InvalidState(format!("reclaim {seq} is {}, not moving", txn.state.as_str()))); }
        (txn.victim, catalog.live_in_zone(txn.victim))
    };
    let done: std::collections::HashSet<String> = catalog.reclaim_transaction().unwrap().moves.iter().map(|m| m.key.clone()).collect();
    for (index, record) in live.iter().enumerate() {
        if done.contains(&record.key) { continue; }
        let old = record.extent.as_ref().ok_or_else(|| Error::InvalidState("live relocation record has no extent".into()))?.clone();
        let source = device.read_frame(&old)?;
        if source.key != record.key || source.version != record.version {
            return Err(Error::InvalidState(format!("victim frame disagrees with catalog for {}", record.key)));
        }
        let request_id = format!("relocate:{seq}:{}", record.key);
        let new = {
            let mut coordinator = AppendCoordinator {
                device, catalog, journal,
                policy: AppendPolicy { reserve_empty_zones: 0, close_open_zone_on_miss: true },
            };
            coordinator.append_relocated(&source, seq, request_id, victim, FaultPoint::None)?
        };
        journal.append(&JournalRecord::RelocateMove { seq, key: record.key.clone(), old_extent: old.clone(), new_extent: new.clone() })?;
        catalog.record_reclaim_move(seq, record.key.clone(), old, new)?;
        if fault == FaultPoint::AfterRelocateOne && index == 0 {
            return Err(Error::FaultInjected(fault.as_str().into()));
        }
    }
    if fault == FaultPoint::BeforeCatalogRelocateCommit {
        return Err(Error::FaultInjected(fault.as_str().into()));
    }
    Ok(catalog.reclaim_transaction().map(ReclaimTxnStatus::from_txn).unwrap())
}

/// Phase three: durable all-or-nothing commit.  The journal boundary lands
/// first; only then does the catalog switch every moved key within one epoch.
pub fn commit_reclaim(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, seq: CommitSeq, fault: FaultPoint) -> Result<ReclaimTxnStatus> {
    {
        let txn = require_txn(catalog, seq)?;
        if txn.state == ReclaimTxnState::Aborted { return Err(Error::InvalidState(format!("reclaim {seq} was aborted"))); }
        if txn.state == ReclaimTxnState::Committed { return Ok(ReclaimTxnStatus::from_txn(txn)); }
    }
    if fault == FaultPoint::BeforeCatalogRelocateCommit {
        return Err(Error::FaultInjected(fault.as_str().into()));
    }
    journal.append(&JournalRecord::RelocateCommit { seq })?;
    catalog.commit_reclaim(seq)?;
    let _ = device;
    Ok(catalog.reclaim_transaction().map(ReclaimTxnStatus::from_txn).unwrap())
}

/// Phase four: reset the victim.  The catalog refuses while any live record
/// still references the zone, so reset remains a zero-reference operation.
pub fn finish_reset(device: &mut ZonedDevice, catalog: &mut Catalog, journal: &mut Journal, seq: CommitSeq, fault: FaultPoint) -> Result<ReclaimReport> {
    let (victim, moves, logical, physical) = {
        let txn = require_txn(catalog, seq)?;
        if txn.state != ReclaimTxnState::Committed {
            return Err(Error::InvalidState(format!("reclaim {seq} is {}, not committed", txn.state.as_str())));
        }
        let logical: u64 = txn.moves.iter().map(|m| m.new_extent.logical_len).sum();
        let physical: u64 = txn.moves.iter().map(|m| m.new_extent.physical_len).sum();
        (txn.victim, txn.moves.len(), logical, physical)
    };
    let victim_report = device.report(victim)?.clone();
    if fault == FaultPoint::BeforeVictimReset {
        return Err(Error::FaultInjected(fault.as_str().into()));
    }
    device.reset_zone(victim)?;
    let generation = device.report(victim)?.generation;
    journal.append(&JournalRecord::ZoneReset { seq, zone: victim, generation })?;
    catalog.forget_zone_after_reset(victim)?;
    let dead = catalog.zone_usage().get(&victim).map(|u| u.dead_bytes).unwrap_or(0).max(victim_report.write_pointer.saturating_sub(logical));
    let amp = if logical == 0 { 0 } else { ((physical.saturating_mul(1000)) / logical).min(u32::MAX as u64) as u32 };
    Ok(ReclaimReport { victim, seq, segments_moved: moves, logical_bytes_moved: logical, physical_bytes_written: physical, dead_bytes_reclaimed: dead, write_amplification_millis: amp, reset_generation: generation })
}

/// Cancel a moving transaction.  Old mappings stay authoritative; the new
/// frames are classified as reclaimable orphans.
pub fn abort_reclaim(catalog: &mut Catalog, journal: &mut Journal, seq: CommitSeq) -> Result<ReclaimAbortReport> {
    let txn = require_txn(catalog, seq)?.clone();
    if txn.state != ReclaimTxnState::Moving {
        return Err(Error::InvalidState(format!("reclaim {seq} is {}, only moving transactions can be aborted", txn.state.as_str())));
    }
    journal.append(&JournalRecord::RelocateAbort { seq })?;
    catalog.abort_reclaim(seq)?;
    Ok(ReclaimAbortReport {
        seq,
        victim: txn.victim,
        orphan_frames: txn.moves.len(),
        orphan_bytes: txn.moves.iter().map(|m| m.new_extent.physical_len).sum(),
    })
}

/// Forget the retained record of an aborted transaction.  The orphan frames
/// stay on the device until their zone is reset, but the transaction is no
/// longer reported to queryers.
pub fn forget_reclaim(catalog: &mut Catalog, journal: &mut Journal, seq: CommitSeq) -> Result<()> {
    require_txn(catalog, seq)?;
    journal.append(&JournalRecord::RelocateForget { seq })?;
    catalog.forget_reclaim(seq)
}

pub fn transaction_status(catalog: &Catalog) -> Option<ReclaimTxnStatus> {
    catalog.reclaim_transaction().map(ReclaimTxnStatus::from_txn)
}

fn require_txn<'a>(catalog: &'a Catalog, seq: CommitSeq) -> Result<&'a ReclaimTransaction> {
    let txn = catalog.reclaim_transaction().ok_or_else(|| Error::InvalidState(format!("no reclaim transaction {seq}")))?;
    if txn.seq != seq { return Err(Error::InvalidState(format!("reclaim transaction is {}, not {seq}", txn.seq))); }
    Ok(txn)
}
