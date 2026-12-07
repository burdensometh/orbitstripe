//! Transaction-scoped capacity reservations for reclamation.
//!
//! A reclaim transaction first plans where every live extent of its victim will
//! be copied and registers a [`CapacityReservation`].  The reservation carries
//! a per-zone byte holdout: the foreground allocator treats those bytes as
//! unavailable, so ordinary writes can never consume capacity promised to the
//! in-flight reclaim.  Relocation itself owns the reservation and is not
//! restricted by its own holdout; every target open still goes through the
//! device's maximum-open-zone check.
//!
//! The durable half of a reservation is the `reclaim-reserve` journal record
//! written before any relocation copy.  On reopen the recovery path reconciles
//! unfinished reservations: a transaction without `relocate-commit` is aborted
//! and its partial copies are accounted as orphan garbage, returning the
//! promised capacity to the allocator.

use crate::error::{Error, Result};
use crate::types::{CommitSeq, ZoneId};
use std::collections::BTreeMap;

/// Capacity promised to one reclaim transaction, split by target zone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapacityReservation {
    /// Commit sequence that identifies the reclaim transaction in the journal.
    pub seq: CommitSeq,
    /// Zone selected as the reclaim victim.
    pub victim: ZoneId,
    /// Total physical bytes that must be written for the live moves.
    pub required_bytes: u64,
    /// Bytes held out in each destination zone for the planned moves.
    pub holdout: BTreeMap<ZoneId, u64>,
}

impl CapacityReservation {
    pub fn new(
        seq: CommitSeq,
        victim: ZoneId,
        required_bytes: u64,
        holdout: BTreeMap<ZoneId, u64>,
    ) -> Self {
        Self {
            seq,
            victim,
            required_bytes,
            holdout,
        }
    }

    /// Sum of all per-zone holdouts (equals `required_bytes` for a complete plan).
    pub fn reserved_bytes(&self) -> u64 {
        self.holdout.values().copied().sum()
    }

    /// Bytes reserved in `zone` (zero when the plan does not target it).
    pub fn holdout_for(&self, zone: ZoneId) -> u64 {
        self.holdout.get(&zone).copied().unwrap_or(0)
    }

    /// Whether a foreground append of `needed` bytes may use `zone` given the
    /// zone's current free space and this reservation's holdout.
    pub fn foreground_fits(&self, zone: ZoneId, free_bytes: u64, needed: u64) -> bool {
        let held = self.holdout_for(zone);
        let usable = free_bytes.saturating_sub(held);
        usable >= needed
    }
}

/// An owned handle to a reservation created by [`crate::Store::begin_reclaim`].
///
/// The handle does not borrow the store, so foreground writes may proceed while
/// it is held.  Pass it to [`crate::Store::complete_reclaim`] to run the
/// relocation or [`crate::Store::cancel_reclaim`] to return the capacity.
/// The store's registry is the authoritative active reservation; the handle is
/// a token that must match it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimLease {
    reservation: CapacityReservation,
    settled: bool,
}

impl ReclaimLease {
    pub(crate) fn new(reservation: CapacityReservation) -> Self {
        Self {
            reservation,
            settled: false,
        }
    }

    pub fn seq(&self) -> CommitSeq {
        self.reservation.seq
    }
    pub fn victim(&self) -> ZoneId {
        self.reservation.victim
    }
    pub fn required_bytes(&self) -> u64 {
        self.reservation.required_bytes
    }
    pub fn reserved_bytes(&self) -> u64 {
        self.reservation.reserved_bytes()
    }
    pub fn holdout(&self) -> &BTreeMap<ZoneId, u64> {
        &self.reservation.holdout
    }
    /// `true` once the lease was completed or cancelled.
    pub fn settled(&self) -> bool {
        self.settled
    }
    pub(crate) fn reservation(&self) -> &CapacityReservation {
        &self.reservation
    }
    pub(crate) fn mark_settled(&mut self) {
        self.settled = true;
    }
}

/// In-process registry of the active reservation and reclaim transactions that
/// were aborted in this session (used by the independent verifier to ignore
/// copies belonging to uncommitted transactions).
#[derive(Clone, Debug, Default)]
pub struct ReclaimRegistry {
    active: Option<CapacityReservation>,
    aborted_seqs: Vec<CommitSeq>,
}

impl ReclaimRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn active(&self) -> Option<&CapacityReservation> {
        self.active.as_ref()
    }

    /// Clone the per-zone holdout map for a foreground allocator.
    pub fn holdout(&self) -> Option<BTreeMap<ZoneId, u64>> {
        self.active.as_ref().map(|r| r.holdout.clone())
    }

    /// Sequence of the active reservation, if any.
    pub fn active_seq(&self) -> Option<CommitSeq> {
        self.active.as_ref().map(|r| r.seq)
    }

    /// Fail fast if a reservation is already outstanding, before any durable
    /// record for a second transaction is written.
    pub fn ensure_idle(&self) -> Result<()> {
        if let Some(existing) = &self.active {
            return Err(Error::ReservationConflict(format!(
                "reclaim transaction {} (victim {}) is still active; complete or cancel it first",
                existing.seq, existing.victim
            )));
        }
        Ok(())
    }

    /// Install a reservation.  Only one reclaim transaction may be active at a
    /// time because reclaim is an exclusive space operation.
    pub fn register(&mut self, reservation: CapacityReservation) -> Result<()> {
        if let Some(existing) = &self.active {
            return Err(Error::ReservationConflict(format!(
                "reclaim transaction {} is still active (victim {}); finish or cancel it before {}",
                existing.seq, existing.victim, reservation.seq
            )));
        }
        self.active = Some(reservation);
        Ok(())
    }

    /// Remove the active reservation when its transaction committed.
    pub fn complete(&mut self, seq: CommitSeq) {
        if self.active.as_ref().map(|r| r.seq) == Some(seq) {
            self.active = None;
        }
    }

    /// Release the active reservation after failure or cancellation and remember
    /// `seq` as an aborted transaction for verification scoping.
    pub fn abort(&mut self, seq: CommitSeq) {
        if self.active.as_ref().map(|r| r.seq) == Some(seq) {
            self.active = None;
        }
        if !self.aborted_seqs.contains(&seq) {
            self.aborted_seqs.push(seq);
        }
    }

    /// Release the active reservation after an explicit cancellation without
    /// marking it as a failed transaction (no copies were published).
    pub fn release(&mut self, seq: CommitSeq) -> Result<()> {
        if self.active.as_ref().map(|r| r.seq) != Some(seq) {
            return Err(Error::ReservationConflict(format!(
                "no active reclaim reservation for sequence {seq}"
            )));
        }
        self.active = None;
        Ok(())
    }

    /// Aborted reclaim sequences known to this process (live faults plus the
    /// set recovered from the journal during open).
    pub fn aborted_sequences(&self) -> &[CommitSeq] {
        &self.aborted_seqs
    }

    /// Populate the aborted set from recovery results after reopening.
    pub fn restore_aborted(&mut self, sequences: impl IntoIterator<Item = CommitSeq>) {
        for seq in sequences {
            if !self.aborted_seqs.contains(&seq) {
                self.aborted_seqs.push(seq);
            }
        }
    }
}
