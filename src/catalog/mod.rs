//! Authoritative logical-key catalog and per-zone accounting.

use crate::error::{Error, Result};
use crate::types::{AppendReceipt, CommitSeq, Extent, SegmentRecord, ZoneId, ZoneUsage};
use std::collections::{BTreeMap, HashMap};

/// Lifecycle phase of a durable reclaim transaction.
///
/// `Moving` holds the uncommitted phase: relocation frames may already exist on
/// the device, but no catalog mapping has changed.  `Committed` means the
/// all-or-nothing mapping switch has happened and the victim still awaits its
/// zero-reference reset.  `Aborted` is the terminal cancellation phase whose
/// relocation frames are classified as reclaimable orphans.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReclaimTxnState { Moving, Committed, Aborted }

impl ReclaimTxnState {
    pub fn as_str(self) -> &'static str {
        match self { Self::Moving => "moving", Self::Committed => "committed", Self::Aborted => "aborted" }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value { "moving" => Some(Self::Moving), "committed" => Some(Self::Committed), "aborted" => Some(Self::Aborted), _ => None }
    }
    pub fn is_active(self) -> bool { matches!(self, Self::Moving | Self::Committed) }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimMove {
    pub key: String,
    pub old_extent: Extent,
    pub new_extent: Extent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimTransaction {
    pub seq: CommitSeq,
    pub victim: ZoneId,
    pub state: ReclaimTxnState,
    pub moves: Vec<ReclaimMove>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestOutcome {
    pub key: String,
    pub version: u64,
    pub commit_seq: CommitSeq,
    pub extent: Option<Extent>,
    pub deleted: bool,
}

impl RequestOutcome {
    pub fn receipt(&self, duplicate: bool) -> AppendReceipt {
        AppendReceipt { key: self.key.clone(), version: self.version, commit_seq: self.commit_seq, extent: self.extent.clone(), duplicate }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    records: BTreeMap<String, SegmentRecord>,
    requests: HashMap<String, RequestOutcome>,
    zone_usage: BTreeMap<ZoneId, ZoneUsage>,
    last_commit_seq: CommitSeq,
    mutation_epoch: u64,
    /// At most one in-flight reclaim transaction; a retained aborted transaction
    /// stays queryable until it is explicitly forgotten.
    reclaim: Option<ReclaimTransaction>,
    /// Sequences durably consumed by aborted reclaim transactions.  They are
    /// gaps in the commit history that must never be reallocated.
    used_commit_seqs: std::collections::BTreeSet<CommitSeq>,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct CatalogSnapshot {
    pub records: Vec<SegmentRecord>,
    pub requests: Vec<(String, RequestOutcome)>,
    pub zone_usage: Vec<(ZoneId, ZoneUsage)>,
    pub last_commit_seq: CommitSeq,
    pub mutation_epoch: u64,
    pub reclaim: Option<ReclaimTransaction>,
    pub used_commit_seqs: Vec<CommitSeq>,
}

impl Catalog {
    pub fn new(zone_count: u32) -> Self {
        let mut zone_usage = BTreeMap::new();
        for zone in 0..zone_count { zone_usage.insert(zone, ZoneUsage::default()); }
        Self { records: BTreeMap::new(), requests: HashMap::new(), zone_usage, last_commit_seq: 0, mutation_epoch: 0, reclaim: None, used_commit_seqs: std::collections::BTreeSet::new() }
    }

    pub fn from_snapshot(snapshot: CatalogSnapshot, zone_count: u32) -> Result<Self> {
        let mut catalog = Self::new(zone_count);
        catalog.last_commit_seq = snapshot.last_commit_seq;
        catalog.mutation_epoch = snapshot.mutation_epoch;
        for record in snapshot.records {
            if catalog.records.insert(record.key.clone(), record).is_some() { return Err(Error::RecoveryConflict("duplicate segment key in checkpoint".into())); }
        }
        for (request_id, outcome) in snapshot.requests {
            if request_id.is_empty() { return Err(Error::RecoveryConflict("empty request id in checkpoint".into())); }
            if catalog.requests.insert(request_id, outcome).is_some() { return Err(Error::RecoveryConflict("duplicate request id in checkpoint".into())); }
        }
        for (zone, usage) in snapshot.zone_usage {
            if zone >= zone_count { return Err(Error::RecoveryConflict(format!("checkpoint references zone {zone}"))); }
            catalog.zone_usage.insert(zone, usage);
        }
        catalog.reclaim = snapshot.reclaim;
        catalog.used_commit_seqs = snapshot.used_commit_seqs.into_iter().collect();
        catalog.validate()?;
        Ok(catalog)
    }

    pub fn snapshot(&self) -> CatalogSnapshot {
        let mut requests: Vec<_> = self.requests.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        requests.sort_by(|a, b| a.0.cmp(&b.0));
        CatalogSnapshot {
            records: self.records.values().cloned().collect(),
            requests,
            zone_usage: self.zone_usage.iter().map(|(k, v)| (*k, v.clone())).collect(),
            last_commit_seq: self.last_commit_seq,
            mutation_epoch: self.mutation_epoch,
            reclaim: self.reclaim.clone(),
            used_commit_seqs: self.used_commit_seqs.iter().copied().collect(),
        }
    }

    pub fn last_commit_seq(&self) -> CommitSeq { self.last_commit_seq }
    /// The next free sequence.  Sequences consumed by aborted reclaims are
    /// permanent gaps in the commit history and get skipped here.
    pub fn next_commit_seq(&self) -> Result<CommitSeq> {
        let mut candidate = self.last_commit_seq.checked_add(1).ok_or_else(|| Error::InvalidState("commit sequence exhausted".into()))?;
        while self.used_commit_seqs.contains(&candidate) {
            candidate = candidate.checked_add(1).ok_or_else(|| Error::InvalidState("commit sequence exhausted".into()))?;
        }
        Ok(candidate)
    }
    /// Recovery-only: remember a sequence as consumed without changing any
    /// mapping.  Used when a journal abort record used a sequence the
    /// checkpoint never saw.
    pub fn mark_seq_used(&mut self, seq: CommitSeq) { self.used_commit_seqs.insert(seq); }
    pub fn mutation_epoch(&self) -> u64 { self.mutation_epoch }
    pub fn records(&self) -> impl Iterator<Item = &SegmentRecord> { self.records.values() }
    pub fn record_count(&self) -> usize { self.records.len() }
    pub fn live_count(&self) -> usize { self.records.values().filter(|r| !r.is_deleted()).count() }
    pub fn deleted_count(&self) -> usize { self.records.values().filter(|r| r.is_deleted()).count() }
    pub fn zone_usage(&self) -> &BTreeMap<ZoneId, ZoneUsage> { &self.zone_usage }

    pub fn lookup(&self, key: &str) -> Result<&SegmentRecord> {
        let record = self.records.get(key).ok_or_else(|| Error::SegmentNotFound(key.to_string()))?;
        if record.is_deleted() { return Err(Error::DeletedSegment(key.to_string())); }
        Ok(record)
    }

    pub fn lookup_any(&self, key: &str) -> Option<&SegmentRecord> { self.records.get(key) }
    pub fn request_outcome(&self, request_id: &str) -> Option<&RequestOutcome> { self.requests.get(request_id) }
    pub fn next_version(&self, key: &str) -> Result<u64> {
        self.records.get(key).map(|r| r.version.checked_add(1).ok_or_else(|| Error::InvalidState("segment version exhausted".into()))).unwrap_or(Ok(1))
    }

    pub fn publish_data(&mut self, key: String, version: u64, commit_seq: CommitSeq, request_id: String, extent: Extent) -> Result<AppendReceipt> {
        self.ensure_new_request(&request_id, &key)?;
        self.ensure_monotonic(&key, version, commit_seq)?;
        self.account_physical(&extent);
        let previous = self.records.get(&key).and_then(|r| r.extent.clone());
        if let Some(previous) = previous.as_ref() { self.mark_dead(previous); }
        self.mark_live(&extent);
        let record = SegmentRecord { key: key.clone(), version, commit_seq, extent: Some(extent.clone()), request_id: request_id.clone() };
        self.records.insert(key.clone(), record);
        let outcome = RequestOutcome { key: key.clone(), version, commit_seq, extent: Some(extent.clone()), deleted: false };
        self.requests.insert(request_id, outcome);
        self.advance(commit_seq)?;
        Ok(AppendReceipt { key, version, commit_seq, extent: Some(extent), duplicate: false })
    }

    pub fn publish_delete(&mut self, key: String, version: u64, commit_seq: CommitSeq, request_id: String, tombstone: &Extent) -> Result<AppendReceipt> {
        self.ensure_new_request(&request_id, &key)?;
        self.ensure_monotonic(&key, version, commit_seq)?;
        self.account_physical(tombstone);
        self.account_unreferenced(tombstone);
        let previous = self.records.get(&key).and_then(|r| r.extent.clone());
        if let Some(previous) = previous.as_ref() { self.mark_dead(previous); }
        self.records.insert(key.clone(), SegmentRecord { key: key.clone(), version, commit_seq, extent: None, request_id: request_id.clone() });
        self.requests.insert(request_id, RequestOutcome { key: key.clone(), version, commit_seq, extent: None, deleted: true });
        self.advance(commit_seq)?;
        Ok(AppendReceipt { key, version, commit_seq, extent: None, duplicate: false })
    }

    pub fn replay_data(&mut self, key: String, version: u64, commit_seq: CommitSeq, request_id: String, extent: Extent) -> Result<()> {
        if let Some(existing) = self.requests.get(&request_id) {
            if existing.key == key && existing.version == version && existing.commit_seq == commit_seq { return Ok(()); }
            return Err(Error::RecoveryConflict(format!("request {request_id} has conflicting outcomes")));
        }
        if commit_seq <= self.last_commit_seq {
            if self.records.get(&key).map(|r| r.version >= version).unwrap_or(false) { return Ok(()); }
            return Err(Error::RecoveryConflict(format!("commit {commit_seq} predates catalog but changes {key}")));
        }
        self.publish_data(key, version, commit_seq, request_id, extent)?;
        Ok(())
    }

    pub fn replay_delete(&mut self, key: String, version: u64, commit_seq: CommitSeq, request_id: String, tombstone: Extent) -> Result<()> {
        if let Some(existing) = self.requests.get(&request_id) {
            if existing.key == key && existing.version == version && existing.commit_seq == commit_seq && existing.deleted { return Ok(()); }
            return Err(Error::RecoveryConflict(format!("request {request_id} has conflicting outcomes")));
        }
        if commit_seq <= self.last_commit_seq {
            if self.records.get(&key).map(|r| r.version >= version).unwrap_or(false) { return Ok(()); }
            return Err(Error::RecoveryConflict(format!("delete {commit_seq} predates catalog but changes {key}")));
        }
        self.publish_delete(key, version, commit_seq, request_id, &tombstone)?;
        Ok(())
    }

    /// Switch every moved key to its new extent inside one mutation epoch.
    /// Callers have already validated that the old extents still belong to the
    /// keys; this routine must never publish a partial subset of the moves.
    fn switch_relocation_extents(&mut self, commit_seq: CommitSeq, moves: &[(String, Extent, Extent)]) -> Result<()> {
        for (key, old_extent, new_extent) in moves {
            self.account_physical(new_extent);
            self.mark_dead(old_extent);
            self.mark_live(new_extent);
            let current = self.records.get_mut(key).ok_or_else(|| Error::RecoveryConflict(format!("relocation references unknown segment {key}")))?;
            current.extent = Some(new_extent.clone());
            current.commit_seq = commit_seq;
        }
        self.advance(commit_seq)
    }

    // ----- durable reclaim transaction machinery -----

    pub fn reclaim_transaction(&self) -> Option<&ReclaimTransaction> { self.reclaim.as_ref() }
    pub fn active_reclaim(&self) -> Option<&ReclaimTransaction> { self.reclaim.as_ref().filter(|txn| txn.state.is_active()) }

    /// Foreground mutations are forbidden while a reclaim transaction owns the
    /// move set; readers always keep seeing the stable old extents.
    pub fn ensure_no_active_reclaim(&self) -> Result<()> {
        match self.active_reclaim() {
            Some(txn) => Err(Error::ReclaimBusy { seq: txn.seq, state: txn.state.as_str().into() }),
            None => Ok(()),
        }
    }

    /// Begin a transaction.  Idempotent when reopening the same durable
    /// transaction (same sequence and victim); a second distinct begin while a
    /// transaction is retained is rejected.
    pub fn begin_reclaim(&mut self, seq: CommitSeq, victim: ZoneId) -> Result<()> {
        if let Some(existing) = &self.reclaim {
            if existing.seq == seq && existing.victim == victim && existing.state == ReclaimTxnState::Moving { return Ok(()); }
            return Err(Error::ReclaimBusy { seq: existing.seq, state: existing.state.as_str().into() });
        }
        if seq <= self.last_commit_seq { return Err(Error::InvalidState(format!("reclaim sequence {seq} must be newer than {}", self.last_commit_seq))); }
        if victim >= self.zone_usage.len() as ZoneId { return Err(Error::ZoneNotFound(victim)); }
        self.reclaim = Some(ReclaimTransaction { seq, victim, state: ReclaimTxnState::Moving, moves: Vec::new() });
        Ok(())
    }

    pub fn record_reclaim_move(&mut self, seq: CommitSeq, key: String, old_extent: Extent, new_extent: Extent) -> Result<()> {
        let txn = self.reclaim.as_mut().ok_or_else(|| Error::InvalidState(format!("reclaim move for {seq} has no transaction")))?;
        if txn.seq != seq { return Err(Error::InvalidState(format!("reclaim move belongs to {seq}, active transaction is {}", txn.seq))); }
        if txn.state != ReclaimTxnState::Moving { return Err(Error::InvalidState(format!("reclaim {seq} is not moving"))); }
        if txn.moves.iter().any(|m| m.key == key) { return Ok(()); }
        txn.moves.push(ReclaimMove { key, old_extent, new_extent });
        Ok(())
    }

    /// All-or-nothing commit: validate every old extent is still current, then
    /// switch the complete directory to new extents in a single epoch.  Safe to
    /// call during journal replay even when the pre-pass already labelled the
    /// transaction committed: the mapping switch itself is idempotent.
    pub fn commit_reclaim(&mut self, seq: CommitSeq) -> Result<()> {
        let txn = self.reclaim.as_ref().ok_or_else(|| Error::InvalidState(format!("reclaim commit {seq} has no transaction")))?;
        if txn.seq != seq { return Err(Error::InvalidState(format!("reclaim commit belongs to {seq}, active transaction is {}", txn.seq))); }
        if txn.state == ReclaimTxnState::Aborted { return Err(Error::InvalidState(format!("reclaim {seq} was aborted and cannot commit"))); }
        let moves: Vec<(String, Extent, Extent)> = txn.moves.iter().map(|m| (m.key.clone(), m.old_extent.clone(), m.new_extent.clone())).collect();
        let all_switched = moves.iter().all(|(key, _, new)| self.records.get(key).and_then(|r| r.extent.as_ref()) == Some(new));
        // Idempotent fast path: the mapping switch already happened.
        if all_switched {
            if let Some(txn) = self.reclaim.as_mut() { txn.state = ReclaimTxnState::Committed; }
            return Ok(());
        }
        if seq <= self.last_commit_seq {
            return Err(Error::RecoveryConflict(format!("partial relocation replay at {seq}")));
        }
        for (key, expected_old, _) in &moves {
            let current = self.lookup(key)?;
            if current.extent.as_ref() != Some(expected_old) { return Err(Error::RecoveryConflict(format!("segment {key} changed during relocation"))); }
        }
        self.switch_relocation_extents(seq, &moves)?;
        let txn = self.reclaim.as_mut().unwrap();
        txn.state = ReclaimTxnState::Committed;
        Ok(())
    }

    /// Cancel a moving transaction.  No mapping is touched; the relocation
    /// frames remain on the device as reclaimable orphans until the victim is
    /// eventually reset or overwritten by later writes.  The transaction's
    /// sequence is consumed (recorded as used) so it can never be handed to a
    /// later transaction, keeping journal history unambiguous across recovery.
    pub fn abort_reclaim(&mut self, seq: CommitSeq) -> Result<()> {
        let txn = self.reclaim.as_mut().ok_or_else(|| Error::InvalidState(format!("reclaim abort {seq} has no transaction")))?;
        if txn.seq != seq { return Err(Error::InvalidState(format!("reclaim abort belongs to {seq}, active transaction is {}", txn.seq))); }
        match txn.state {
            ReclaimTxnState::Aborted => Ok(()),
            ReclaimTxnState::Committed => Err(Error::InvalidState(format!("reclaim {seq} already committed; its mapping switch cannot be undone"))),
            ReclaimTxnState::Moving => {
                txn.state = ReclaimTxnState::Aborted;
                self.used_commit_seqs.insert(seq);
                Ok(())
            }
        }
    }

    /// Drop the retained record of a terminal aborted transaction.
    pub fn forget_reclaim(&mut self, seq: CommitSeq) -> Result<()> {
        match &self.reclaim {
            Some(txn) if txn.seq == seq && txn.state == ReclaimTxnState::Aborted => { self.reclaim = None; Ok(()) }
            Some(txn) if txn.seq == seq => Err(Error::InvalidState(format!("reclaim {seq} is still {}", txn.state.as_str()))),
            Some(txn) => Err(Error::InvalidState(format!("reclaim forget references {seq}, active transaction is {}", txn.seq))),
            None => Ok(()),
        }
    }

    /// Recovery-only installation of a transaction reconstructed from the
    /// journal pre-pass and/or the last checkpoint.
    pub fn install_reclaim(&mut self, txn: ReclaimTransaction) -> Result<()> {
        if let Some(existing) = self.reclaim.as_mut() {
            if existing.seq != txn.seq {
                // A different transaction exists (typically carried over from an
                // older checkpoint).  It is only safe to replace when it has
                // already terminated: aborted transactions may linger as
                // queryable records, while an active overlapping transaction
                // would violate the single-writer rule.
                if existing.state == ReclaimTxnState::Aborted {
                    self.reclaim = Some(txn);
                    return Ok(());
                }
                return Err(Error::RecoveryConflict(format!("checkpoint/journal disagree on reclaim transaction: {} vs {}", existing.seq, txn.seq)));
            }
            if existing.victim != txn.victim { return Err(Error::RecoveryConflict(format!("reclaim {0} victim disagreement", txn.seq))); }
            if existing.state != txn.state
                && !matches!((existing.state, txn.state), (ReclaimTxnState::Moving, _) | (ReclaimTxnState::Committed, ReclaimTxnState::Committed) | (ReclaimTxnState::Aborted, ReclaimTxnState::Aborted))
            {
                return Err(Error::RecoveryConflict(format!("reclaim {} state disagreement: {} vs {}", txn.seq, existing.state.as_str(), txn.state.as_str())));
            }
            for move_record in &txn.moves {
                if !existing.moves.iter().any(|m| m.key == move_record.key && m.new_extent == move_record.new_extent) {
                    existing.moves.push(move_record.clone());
                }
            }
            // Journal evidence is the later authority whenever states differ,
            // but a committed state cannot outrun the catalog sequence: the
            // mapping switch must be replayed by the main loop below.
            let journal_state = match (existing.state, txn.state) {
                (ReclaimTxnState::Aborted, _) | (_, ReclaimTxnState::Aborted) => ReclaimTxnState::Aborted,
                (ReclaimTxnState::Committed, _) | (_, ReclaimTxnState::Committed) => ReclaimTxnState::Committed,
                _ => ReclaimTxnState::Moving,
            };
            existing.state = if journal_state == ReclaimTxnState::Committed && existing.seq > self.last_commit_seq {
                ReclaimTxnState::Moving
            } else {
                journal_state
            };
            return Ok(());
        }
        // Journal evidence says the transaction committed, but the catalog
        // snapshot still owes the mapping switch.  Hold the transaction in the
        // moving phase so the journal's relocate-commit replay performs the
        // authoritative all-at-once switch instead of short-circuiting it.
        let effective_state = if txn.state == ReclaimTxnState::Committed && txn.seq > self.last_commit_seq {
            ReclaimTxnState::Moving
        } else {
            txn.state
        };
        let mut txn = txn;
        txn.state = effective_state;
        self.reclaim = Some(txn);
        Ok(())
    }

    /// Recovery-only replay of an abort record found after the checkpoint.
    /// The abort durably consumed the transaction's sequence even when the
    /// checkpoint predates it, so the sequence is marked used here too.
    pub fn replay_reclaim_abort(&mut self, seq: CommitSeq) -> Result<()> {
        if let Some(txn) = self.reclaim.as_mut() {
            if txn.seq == seq && txn.state == ReclaimTxnState::Moving { txn.state = ReclaimTxnState::Aborted; }
            // A younger transaction may already have superseded an aborted one.
            if txn.seq != seq && seq > txn.seq {
                return Err(Error::RecoveryConflict(format!("abort references {seq}, active reclaim is {}", txn.seq)));
            }
        }
        self.used_commit_seqs.insert(seq);
        Ok(())
    }

    /// Recovery-only replay of a forget record.
    pub fn replay_reclaim_forget(&mut self, seq: CommitSeq) -> Result<()> {
        match &self.reclaim {
            Some(txn) if txn.seq == seq => {
                if txn.state != ReclaimTxnState::Aborted { return Err(Error::RecoveryConflict(format!("cannot forget reclaim {seq} in state {}", txn.state.as_str()))); }
                self.reclaim = None; Ok(())
            }
            // The forgotten transaction was already replaced by a younger one.
            Some(txn) if seq < txn.seq => Ok(()),
            Some(txn) => Err(Error::RecoveryConflict(format!("forget references {seq}, active reclaim is {}", txn.seq))),
            None => Ok(()),
        }
    }

    /// Recovery-only replay of a begin record.
    pub fn replay_reclaim_begin(&mut self, seq: CommitSeq, victim: ZoneId) -> Result<()> {
        if let Some(txn) = &self.reclaim {
            if txn.seq == seq {
                if txn.victim != victim { return Err(Error::RecoveryConflict(format!("reclaim {seq} victim disagreement"))); }
                return Ok(());
            }
            // A younger transaction has superseded this older begin.  The older
            // one must have terminated without an active mapping switch; an
            // aborted predecessor is the expected resume/redo case.
            if seq < txn.seq && txn.state != ReclaimTxnState::Moving { return Ok(()); }
            return Err(Error::RecoveryConflict(format!("overlapping reclaim transactions {} and {seq}", txn.seq)));
        }
        self.reclaim = Some(ReclaimTransaction { seq, victim, state: ReclaimTxnState::Moving, moves: Vec::new() });
        Ok(())
    }

    /// Recovery-only replay of a move record.
    pub fn replay_reclaim_move(&mut self, seq: CommitSeq, key: String, old_extent: Extent, new_extent: Extent) -> Result<()> {
        match self.reclaim.as_mut() {
            Some(txn) if txn.seq == seq => {
                if !txn.moves.iter().any(|m| m.key == key) { txn.moves.push(ReclaimMove { key, old_extent, new_extent }); }
                Ok(())
            }
            // The move belongs to an older transaction already superseded by a
            // younger one; its frames are classified via journal history instead.
            Some(txn) if seq < txn.seq => Ok(()),
            Some(txn) => Err(Error::RecoveryConflict(format!("relocate-move belongs to {seq}, active reclaim is {}", txn.seq))),
            None => Err(Error::RecoveryConflict(format!("relocate-move {seq} has no begin"))),
        }
    }

    /// Reset is only legal once zero live records reference the zone.  A
    /// committed reclaim transaction is removed only at this boundary.
    pub fn forget_zone_after_reset(&mut self, zone: ZoneId) -> Result<()> {
        if self.records.values().any(|record| record.extent.as_ref().map(|e| e.zone == zone).unwrap_or(false)) {
            return Err(Error::InvalidState(format!("zone {zone} is still referenced by live segments")));
        }
        if let Some(txn) = &self.reclaim {
            if txn.victim == zone && txn.state != ReclaimTxnState::Committed {
                return Err(Error::InvalidState(format!("zone {zone} reset requires reclaim {} to be committed, not {}", txn.seq, txn.state.as_str())));
            }
            if txn.victim == zone { self.reclaim = None; }
        }
        self.zone_usage.insert(zone, ZoneUsage::default());
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        Ok(())
    }

    pub fn live_in_zone(&self, zone: ZoneId) -> Vec<SegmentRecord> {
        self.records.values().filter(|record| record.extent.as_ref().map(|e| e.zone == zone).unwrap_or(false)).cloned().collect()
    }

    pub fn validate(&self) -> Result<()> {
        let mut seen_extent: HashMap<(ZoneId, u64, u64), &str> = HashMap::new();
        for (key, record) in &self.records {
            if key != &record.key { return Err(Error::InvalidState("catalog key differs from record key".into())); }
            if record.commit_seq > self.last_commit_seq { return Err(Error::InvalidState(format!("record {key} is ahead of catalog sequence"))); }
            if record.request_id.is_empty() { return Err(Error::InvalidState(format!("record {key} has empty request id"))); }
            if let Some(extent) = &record.extent {
                let identity = (extent.zone, extent.offset, extent.generation);
                if let Some(other) = seen_extent.insert(identity, key) { return Err(Error::InvalidState(format!("segments {other} and {key} share an extent"))); }
            }
        }
        for (request_id, outcome) in &self.requests {
            if request_id.is_empty() { return Err(Error::InvalidState("empty request id".into())); }
            if outcome.commit_seq > self.last_commit_seq { return Err(Error::InvalidState(format!("request {request_id} is ahead of catalog"))); }
        }
        for (zone, usage) in &self.zone_usage {
            if usage.live_bytes.saturating_add(usage.dead_bytes) > usage.physical_bytes {
                return Err(Error::InvalidState(format!("zone {zone} accounting exceeds physical bytes")));
            }
        }
        if let Some(txn) = &self.reclaim {
            if txn.victim >= self.zone_usage.len() as ZoneId { return Err(Error::InvalidState(format!("reclaim {} references unknown victim", txn.seq))); }
            let mut seen = HashMap::new();
            for move_record in &txn.moves {
                if seen.insert(move_record.key.clone(), move_record.new_extent.clone()).is_some() {
                    return Err(Error::InvalidState(format!("reclaim {} moves {} twice", txn.seq, move_record.key)));
                }
                let current = self.records.get(&move_record.key).and_then(|r| r.extent.as_ref());
                match txn.state {
                    // Once the catalog sequence has reached the transaction, the
                    // complete directory must sit on the new extents together.
                    ReclaimTxnState::Committed if txn.seq <= self.last_commit_seq && current != Some(&move_record.new_extent) => {
                        return Err(Error::InvalidState(format!("committed reclaim {} did not switch {}", txn.seq, move_record.key)));
                    }
                    // A committed transaction ahead of the sequence must not have
                    // switched anything yet; replay performs the atomic switch.
                    ReclaimTxnState::Committed if txn.seq > self.last_commit_seq && current == Some(&move_record.new_extent) => {
                        return Err(Error::InvalidState(format!("committed reclaim {} partially published {}", txn.seq, move_record.key)));
                    }
                    // Moving is the pre-commit phase; recovery may transiently
                    // observe new extents while replaying, so no hard check here.
                    ReclaimTxnState::Moving | ReclaimTxnState::Aborted => {}
                    ReclaimTxnState::Committed => {}
                }
            }
        }
        Ok(())
    }

    pub fn replace_usage(&mut self, usage: BTreeMap<ZoneId, ZoneUsage>) { self.zone_usage = usage; self.mutation_epoch = self.mutation_epoch.saturating_add(1); }

    fn ensure_new_request(&self, request_id: &str, key: &str) -> Result<()> {
        if request_id.is_empty() { return Err(Error::InvalidArgument("request id must not be empty".into())); }
        if let Some(existing) = self.requests.get(request_id) {
            return Err(Error::InvalidState(format!("request {request_id} is already committed for {} version {}", existing.key, existing.version)));
        }
        if key.is_empty() { return Err(Error::InvalidArgument("segment key must not be empty".into())); }
        Ok(())
    }

    fn ensure_monotonic(&self, key: &str, version: u64, commit_seq: CommitSeq) -> Result<()> {
        if commit_seq <= self.last_commit_seq { return Err(Error::InvalidState(format!("commit sequence {commit_seq} is not newer than {}", self.last_commit_seq))); }
        if let Some(previous) = self.records.get(key) {
            let expected = previous.version.checked_add(1).ok_or_else(|| Error::InvalidState("segment version exhausted".into()))?;
            if version != expected { return Err(Error::InvalidState(format!("segment {key} expects version {expected}, got {version}"))); }
        } else if version != 1 { return Err(Error::InvalidState(format!("new segment {key} must begin at version 1"))); }
        Ok(())
    }

    fn account_physical(&mut self, extent: &Extent) {
        let usage = self.zone_usage.entry(extent.zone).or_default();
        usage.physical_bytes = usage.physical_bytes.saturating_add(extent.physical_len);
        usage.frame_count = usage.frame_count.saturating_add(1);
    }

    fn mark_live(&mut self, extent: &Extent) {
        let usage = self.zone_usage.entry(extent.zone).or_default();
        usage.live_bytes = usage.live_bytes.saturating_add(extent.physical_len);
        usage.live_segments = usage.live_segments.saturating_add(1);
    }

    fn account_unreferenced(&mut self, extent: &Extent) {
        let usage = self.zone_usage.entry(extent.zone).or_default();
        usage.dead_bytes = usage.dead_bytes.saturating_add(extent.physical_len);
    }

    fn mark_dead(&mut self, extent: &Extent) {
        let usage = self.zone_usage.entry(extent.zone).or_default();
        let move_from_live = usage.live_bytes.min(extent.physical_len);
        usage.live_bytes -= move_from_live;
        if move_from_live > 0 { usage.live_segments = usage.live_segments.saturating_sub(1); }
        usage.dead_bytes = usage.dead_bytes.saturating_add(extent.physical_len);
    }

    fn advance(&mut self, commit_seq: CommitSeq) -> Result<()> {
        if commit_seq <= self.last_commit_seq { return Err(Error::InvalidState("catalog commit sequence did not advance".into())); }
        self.last_commit_seq = commit_seq;
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        Ok(())
    }
}

