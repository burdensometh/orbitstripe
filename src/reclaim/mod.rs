//! Victim selection and crash-safe relocation of live extents.
//!
//! A reclaim transaction is now backed by an explicit capacity reservation:
//! before any relocation byte is written the engine reads the victim's live
//! frames, sizes every copy, and simulates target placement under the same
//! open-zone rules as the foreground allocator.  The resulting per-zone holdout
//! is persisted as a `reclaim-reserve` journal record and installed in the
//! [`ReclaimRegistry`]; foreground allocation treats the holdout as unavailable
//! capacity.  The reservation is released exactly once — on commit (the copied
//! bytes become live), on failure (partial copies are reconciled as orphan
//! garbage), or by an explicit cancel.  Reopen recovers the durable commitment
//! in [`crate::recovery::recover_catalog`].

use crate::append::{AppendCoordinator, AppendPolicy};
use crate::catalog::Catalog;
use crate::device::ZonedDevice;
use crate::error::{Error, Result};
use crate::recovery::{Journal, JournalRecord};
use crate::reserve::{CapacityReservation, ReclaimLease, ReclaimRegistry};
use crate::types::{Extent, FaultPoint, Frame, FrameKind, ZoneId, ZoneState};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct ReclaimPolicy {
    pub minimum_garbage_ratio_millis: u32,
    pub minimum_dead_bytes: u64,
    pub prefer_closed: bool,
}

impl Default for ReclaimPolicy {
    fn default() -> Self {
        Self {
            minimum_garbage_ratio_millis: 250,
            minimum_dead_bytes: 512,
            prefer_closed: true,
        }
    }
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
    pub reserved_bytes: u64,
}

pub fn candidates(
    device: &ZonedDevice,
    catalog: &Catalog,
    policy: &ReclaimPolicy,
) -> Vec<ReclaimCandidate> {
    let mut result = Vec::new();
    for report in device.reports() {
        if matches!(
            report.state,
            ZoneState::Empty | ZoneState::Open | ZoneState::Offline
        ) {
            continue;
        }
        let usage = catalog
            .zone_usage()
            .get(&report.id)
            .cloned()
            .unwrap_or_default();
        let ratio = usage.garbage_ratio_millis();
        if usage.dead_bytes < policy.minimum_dead_bytes
            || ratio < policy.minimum_garbage_ratio_millis
        {
            continue;
        }
        let closed_bonus = if policy.prefer_closed && report.state == ZoneState::Closed {
            1_000_000u64
        } else {
            0
        };
        let score = closed_bonus
            + u64::from(ratio) * 100_000
            + usage.dead_bytes.saturating_sub(usage.live_bytes / 2);
        result.push(ReclaimCandidate {
            zone: report.id,
            physical_bytes: usage.physical_bytes,
            live_bytes: usage.live_bytes,
            dead_bytes: usage.dead_bytes,
            garbage_ratio_millis: ratio,
            score,
        });
    }
    result.sort_by(|a, b| b.score.cmp(&a.score).then_with(|| a.zone.cmp(&b.zone)));
    result
}

pub fn reclaim_one(
    device: &mut ZonedDevice,
    catalog: &mut Catalog,
    journal: &mut Journal,
    registry: &mut ReclaimRegistry,
    policy: &ReclaimPolicy,
    fault: FaultPoint,
) -> Result<ReclaimReport> {
    let candidate = candidates(device, catalog, policy)
        .into_iter()
        .next()
        .ok_or_else(|| Error::ReclaimUnavailable("no zone meets the garbage threshold".into()))?;
    run_reclaim(
        device,
        catalog,
        journal,
        registry,
        candidate.zone,
        fault,
        None,
    )
}

/// Back-compat entry point for callers that drive the engine pieces directly
/// without a [`crate::Store`]; the reservation lives in a local registry and
/// is released when the call returns.
pub fn reclaim_zone(
    device: &mut ZonedDevice,
    catalog: &mut Catalog,
    journal: &mut Journal,
    victim: ZoneId,
    fault: FaultPoint,
) -> Result<ReclaimReport> {
    let mut registry = ReclaimRegistry::new();
    run_reclaim(device, catalog, journal, &mut registry, victim, fault, None)
}

/// Store-driven entry point using the store's persistent registry so the
/// reservation stays visible to foreground writes.
pub fn reclaim_zone_registered(
    device: &mut ZonedDevice,
    catalog: &mut Catalog,
    journal: &mut Journal,
    registry: &mut ReclaimRegistry,
    victim: ZoneId,
    fault: FaultPoint,
) -> Result<ReclaimReport> {
    run_reclaim(device, catalog, journal, registry, victim, fault, None)
}

/// Plan and durably reserve capacity for a reclaim without moving anything.
/// Returns an owned [`ReclaimLease`]; foreground writes remain possible and
/// are constrained by the reservation holdout until the lease is completed or
/// cancelled.
pub fn plan_lease(
    device: &mut ZonedDevice,
    catalog: &mut Catalog,
    journal: &mut Journal,
    registry: &mut ReclaimRegistry,
    victim: Option<ZoneId>,
    policy: &ReclaimPolicy,
) -> Result<ReclaimLease> {
    registry.ensure_idle()?;
    let victim = match victim {
        Some(zone) => zone,
        None => {
            candidates(device, catalog, policy)
                .into_iter()
                .next()
                .ok_or_else(|| {
                    Error::ReclaimUnavailable("no zone meets the garbage threshold".into())
                })?
                .zone
        }
    };
    let seq = catalog.allocate_seq()?;
    let plan = build_plan(device, catalog, victim, seq)?;
    let reservation =
        CapacityReservation::new(seq, victim, plan.required_bytes, plan.holdout.clone());
    journal.append(&JournalRecord::ReclaimReserve {
        seq,
        victim,
        required_bytes: reservation.required_bytes,
        holdout: reservation
            .holdout
            .iter()
            .map(|(zone, bytes)| (*zone, *bytes))
            .collect(),
    })?;
    registry.register(reservation.clone())?;
    Ok(ReclaimLease::new(reservation))
}

/// Run the relocation for a lease created by [`plan_lease`].
pub fn execute_lease(
    device: &mut ZonedDevice,
    catalog: &mut Catalog,
    journal: &mut Journal,
    registry: &mut ReclaimRegistry,
    lease: &ReclaimLease,
    fault: FaultPoint,
) -> Result<ReclaimReport> {
    run_reclaim(
        device,
        catalog,
        journal,
        registry,
        lease.victim(),
        fault,
        Some(lease.reservation().clone()),
    )
}

/// Durably cancel a lease and return its holdout to the foreground allocator.
pub fn cancel_lease(
    journal: &mut Journal,
    registry: &mut ReclaimRegistry,
    lease: &ReclaimLease,
) -> Result<()> {
    if lease.settled() {
        return Err(Error::ReservationConflict(format!(
            "lease {} was already settled",
            lease.seq()
        )));
    }
    journal.append(&JournalRecord::ReclaimRelease {
        seq: lease.seq(),
        victim: lease.victim(),
        reason: "cancelled".into(),
    })?;
    registry.release(lease.seq())?;
    Ok(())
}

struct ReclaimPlan {
    required_bytes: u64,
    holdout: BTreeMap<ZoneId, u64>,
}

/// Read every live frame of the victim, size the relocated frames, and simulate
/// target placement.  Returns the per-zone holdout the transaction must keep
/// free.  This is a pure pre-flight check with respect to metadata and the
/// catalog (it only reads device frames); it mutates nothing on disk.
fn build_plan(
    device: &mut ZonedDevice,
    catalog: &Catalog,
    victim: ZoneId,
    seq: crate::types::CommitSeq,
) -> Result<ReclaimPlan> {
    let victim_report = device.report(victim)?.clone();
    if matches!(
        victim_report.state,
        ZoneState::Empty | ZoneState::Open | ZoneState::Offline
    ) {
        return Err(Error::ReclaimUnavailable(format!(
            "zone {victim} is {}",
            victim_report.state
        )));
    }
    let live = catalog.live_in_zone(victim);
    let mut lengths = Vec::with_capacity(live.len());
    let mut required = 0u64;
    for record in &live {
        let old = record
            .extent
            .as_ref()
            .ok_or_else(|| Error::InvalidState("live relocation record has no extent".into()))?;
        let source = device.read_frame(old)?;
        if source.key != record.key || source.version != record.version {
            return Err(Error::InvalidState(format!(
                "victim frame disagrees with catalog for {}",
                record.key
            )));
        }
        // The request id carries the transaction sequence; its length feeds the
        // frame size, so use the real sequence to get an exact physical length.
        let template = Frame {
            kind: FrameKind::Relocated,
            commit_seq: seq,
            version: source.version,
            key: source.key.clone(),
            value: source.value.clone(),
            request_id: format!("relocate:{seq}:{}", record.key),
        };
        let physical_len = device.frame_physical_len(&template)?;
        required = required.saturating_add(physical_len);
        lengths.push(physical_len);
    }
    let holdout = simulate_placement(device, victim, &lengths)?;
    Ok(ReclaimPlan {
        required_bytes: required,
        holdout,
    })
}

/// Mirror of [`AppendCoordinator::select_zone`]'s placement rules applied to a
/// virtual copy of the zone reports, so a doomed reclaim fails before it writes
/// `relocate-begin` or any copy.  The maximum-open-zone quota is respected: the
/// simulator closes every non-fitting open zone before opening a new one, exactly
/// as the real allocator does.
fn simulate_placement(
    device: &ZonedDevice,
    victim: ZoneId,
    lengths: &[u64],
) -> Result<BTreeMap<ZoneId, u64>> {
    let geometry = device.geometry();
    let capacity = geometry.zone_capacity;
    struct SimZone {
        state: ZoneState,
        write_pointer: u64,
    }
    let mut sim: Vec<SimZone> = device
        .reports()
        .iter()
        .map(|report| SimZone {
            state: report.state,
            write_pointer: report.write_pointer,
        })
        .collect();
    let mut holdout: BTreeMap<ZoneId, u64> = BTreeMap::new();
    for &needed in lengths {
        if needed > capacity {
            return Err(Error::ReclaimUnavailable(format!(
                "relocation frame needs {needed} bytes but zones hold at most {capacity}"
            )));
        }
        let mut target = sim
            .iter()
            .enumerate()
            .find(|(id, zone)| {
                *id as ZoneId != victim
                    && zone.state == ZoneState::Open
                    && capacity.saturating_sub(zone.write_pointer) >= needed
            })
            .map(|(id, _)| id);
        if target.is_none() {
            // Rollover: close open zones (other than the victim) that cannot
            // accept this frame, matching select_zone's close-on-miss.
            for (id, zone) in sim.iter_mut().enumerate() {
                if id as ZoneId == victim {
                    continue;
                }
                if zone.state == ZoneState::Open
                    && capacity.saturating_sub(zone.write_pointer) < needed
                {
                    zone.state = if zone.write_pointer == capacity {
                        ZoneState::Full
                    } else {
                        ZoneState::Closed
                    };
                }
            }
            target = sim
                .iter()
                .enumerate()
                .find(|(id, zone)| {
                    *id as ZoneId != victim && zone.state == ZoneState::Empty && capacity >= needed
                })
                .map(|(id, _)| id)
                .or_else(|| {
                    sim.iter()
                        .enumerate()
                        .find(|(id, zone)| {
                            *id as ZoneId != victim
                                && zone.state == ZoneState::Closed
                                && capacity.saturating_sub(zone.write_pointer) >= needed
                        })
                        .map(|(id, _)| id)
                });
            match target {
                Some(id) => sim[id].state = ZoneState::Open,
                None => {
                    let free: u64 = sim
                        .iter()
                        .enumerate()
                        .filter(|(id, zone)| {
                            *id as ZoneId != victim
                                && matches!(
                                    zone.state,
                                    ZoneState::Open | ZoneState::Empty | ZoneState::Closed
                                )
                        })
                        .map(|(_, zone)| capacity.saturating_sub(zone.write_pointer))
                        .sum();
                    return Err(Error::ReclaimUnavailable(format!(
                        "victim {victim} has {} live frame(s) to move ({needed} bytes for the next); no destination respects the open-zone limit ({free} bytes free outside the victim)",
                        lengths.len()
                    )));
                }
            }
        }
        let id = target.expect("target was just selected");
        sim[id].write_pointer = sim[id].write_pointer.saturating_add(needed);
        holdout
            .entry(id as ZoneId)
            .and_modify(|value| *value = value.saturating_add(needed))
            .or_insert(needed);
    }
    Ok(holdout)
}

#[allow(clippy::too_many_arguments)]
fn run_reclaim(
    device: &mut ZonedDevice,
    catalog: &mut Catalog,
    journal: &mut Journal,
    registry: &mut ReclaimRegistry,
    victim: ZoneId,
    fault: FaultPoint,
    preassigned: Option<CapacityReservation>,
) -> Result<ReclaimReport> {
    let victim_report = device.report(victim)?.clone();
    if matches!(
        victim_report.state,
        ZoneState::Empty | ZoneState::Open | ZoneState::Offline
    ) {
        return Err(Error::ReclaimUnavailable(format!(
            "zone {victim} is {}",
            victim_report.state
        )));
    }
    let seq = match &preassigned {
        Some(reservation) => reservation.seq,
        None => catalog.allocate_seq()?,
    };
    // Up-front feasibility + sizing.  For a lease this re-validates the plan
    // against the current frontier; the registry still owns the original holdout.
    let plan = build_plan(device, catalog, victim, seq)?;

    if let Some(reservation) = preassigned {
        if reservation.victim != victim {
            return Err(Error::ReservationConflict(format!(
                "lease victim {} does not match requested victim {victim}",
                reservation.victim
            )));
        }
        if registry.active_seq() != Some(seq) {
            return Err(Error::ReservationConflict(format!(
                "reservation {seq} is not the active reclaim transaction"
            )));
        }
    } else {
        registry.ensure_idle()?;
        let reservation =
            CapacityReservation::new(seq, victim, plan.required_bytes, plan.holdout.clone());
        journal.append(&JournalRecord::ReclaimReserve {
            seq,
            victim,
            required_bytes: reservation.required_bytes,
            holdout: reservation
                .holdout
                .iter()
                .map(|(zone, bytes)| (*zone, *bytes))
                .collect(),
        })?;
        registry.register(reservation)?;
    }

    journal.append(&JournalRecord::RelocateBegin { seq, victim })?;
    let live = catalog.live_in_zone(victim);
    let moves = match relocate_all(device, catalog, journal, seq, victim, &live, fault) {
        Ok(moves) => moves,
        Err(err) => {
            // relocate_all already reconciled the copies it durably wrote.
            registry.abort(seq);
            return Err(err);
        }
    };

    if fault == FaultPoint::BeforeCatalogRelocateCommit {
        let new_extents: Vec<Extent> = moves.iter().map(|(_, _, new)| new.clone()).collect();
        catalog.account_aborted_moves(&new_extents);
        registry.abort(seq);
        return Err(Error::FaultInjected(fault.as_str().into()));
    }

    journal.append(&JournalRecord::RelocateCommit { seq })?;
    catalog.commit_relocations(seq, &moves)?;
    // The transaction is committed: the copied extents are now the catalog's
    // live extents and the reservation holdout is consumed.  The reset window
    // below is crash-recoverable without the reservation.
    registry.complete(seq);

    if fault == FaultPoint::BeforeVictimReset {
        return Err(Error::FaultInjected(fault.as_str().into()));
    }

    device.reset_zone(victim)?;
    let generation = device.report(victim)?.generation;
    journal.append(&JournalRecord::ZoneReset {
        seq,
        zone: victim,
        generation,
    })?;
    catalog.forget_zone_after_reset(victim)?;

    let physical: u64 = moves.iter().map(|(_, _, new)| new.physical_len).sum();
    let logical: u64 = moves.iter().map(|(_, _, new)| new.logical_len).sum();
    let dead = catalog
        .zone_usage()
        .get(&victim)
        .map(|u| u.dead_bytes)
        .unwrap_or(0)
        .max(victim_report.write_pointer.saturating_sub(logical));
    let amp = if logical == 0 {
        0
    } else {
        ((physical.saturating_mul(1000)) / logical).min(u32::MAX as u64) as u32
    };
    let reserved_bytes = plan.required_bytes;
    Ok(ReclaimReport {
        victim,
        segments_moved: moves.len(),
        logical_bytes_moved: logical,
        physical_bytes_written: physical,
        dead_bytes_reclaimed: dead,
        write_amplification_millis: amp,
        reset_generation: generation,
        reserved_bytes,
    })
}

/// Copy every live record of the victim outside the victim, journaling one
/// `relocate-move` per durable copy.  On error the copies already written are
/// immediately accounted as unreferenced garbage so an in-process verify stays
/// consistent; the caller releases the registry reservation.
fn relocate_all(
    device: &mut ZonedDevice,
    catalog: &mut Catalog,
    journal: &mut Journal,
    seq: crate::types::CommitSeq,
    victim: ZoneId,
    live: &[crate::types::SegmentRecord],
    fault: FaultPoint,
) -> Result<Vec<(String, Extent, Extent)>> {
    let mut moves = Vec::new();
    let mut moved_extents = Vec::new();
    for (index, record) in live.iter().enumerate() {
        let old = record
            .extent
            .as_ref()
            .ok_or_else(|| Error::InvalidState("live relocation record has no extent".into()))?
            .clone();
        let source = device.read_frame(&old)?;
        if source.key != record.key || source.version != record.version {
            let err = Error::InvalidState(format!(
                "victim frame disagrees with catalog for {}",
                record.key
            ));
            catalog.account_aborted_moves(&moved_extents);
            return Err(err);
        }
        let mut coordinator = AppendCoordinator {
            device,
            catalog,
            journal,
            policy: AppendPolicy {
                reserve_empty_zones: 0,
                close_open_zone_on_miss: true,
            },
            holdout: None,
        };
        let request_id = format!("relocate:{seq}:{}", record.key);
        let new =
            coordinator.append_relocated(&source, seq, request_id, victim, FaultPoint::None)?;
        if let Err(err) = coordinator.journal.append(&JournalRecord::RelocateMove {
            seq,
            key: record.key.clone(),
            old_extent: old.clone(),
            new_extent: new.clone(),
        }) {
            catalog.account_aborted_moves(&moved_extents);
            return Err(err);
        }
        moves.push((record.key.clone(), old, new.clone()));
        moved_extents.push(new);
        if fault == FaultPoint::AfterRelocateOne && index == 0 {
            catalog.account_aborted_moves(&moved_extents);
            return Err(Error::FaultInjected(fault.as_str().into()));
        }
    }
    Ok(moves)
}
