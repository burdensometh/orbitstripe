//! Authoritative logical-key catalog and per-zone accounting.

use crate::error::{Error, Result};
use crate::types::{AppendReceipt, CommitSeq, Extent, SegmentDamage, SegmentRecord, SegmentState, ZoneId, ZoneUsage};
use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestOutcome {
    pub key: String,
    pub version: u64,
    pub commit_seq: CommitSeq,
    pub extent: Option<Extent>,
    pub deleted: bool,
    pub damaged: bool,
}

impl RequestOutcome {
    pub fn receipt(&self, duplicate: bool) -> AppendReceipt {
        AppendReceipt { key: self.key.clone(), version: self.version, commit_seq: self.commit_seq, extent: self.extent.clone(), duplicate }
    }
}

/// A current segment that could not be read during offline takeover.  The
/// catalog reclassifies the key as damaged and retains the failed extent for
/// forensics instead of pointing any reader at stale bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DamagedSegment {
    pub key: String,
    pub version: u64,
    pub commit_seq: CommitSeq,
    pub request_id: String,
    pub damage: SegmentDamage,
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    records: BTreeMap<String, SegmentRecord>,
    requests: HashMap<String, RequestOutcome>,
    zone_usage: BTreeMap<ZoneId, ZoneUsage>,
    last_commit_seq: CommitSeq,
    mutation_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogSnapshot {
    pub records: Vec<SegmentRecord>,
    pub requests: Vec<(String, RequestOutcome)>,
    pub zone_usage: Vec<(ZoneId, ZoneUsage)>,
    pub last_commit_seq: CommitSeq,
    pub mutation_epoch: u64,
}

impl Catalog {
    pub fn new(zone_count: u32) -> Self {
        let mut zone_usage = BTreeMap::new();
        for zone in 0..zone_count { zone_usage.insert(zone, ZoneUsage::default()); }
        Self { records: BTreeMap::new(), requests: HashMap::new(), zone_usage, last_commit_seq: 0, mutation_epoch: 0 }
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
        for record in catalog.records.values() {
            match record.state {
                SegmentState::Live if record.extent.is_none() || record.damage.is_some() => {
                    return Err(Error::RecoveryConflict(format!("checkpoint segment {} is live without an extent", record.key)));
                }
                SegmentState::Deleted if record.extent.is_some() || record.damage.is_some() => {
                    return Err(Error::RecoveryConflict(format!("checkpoint segment {} is deleted but retains an extent", record.key)));
                }
                SegmentState::Damaged if record.extent.is_some() || record.damage.is_none() => {
                    return Err(Error::RecoveryConflict(format!("checkpoint segment {} is damaged without forensics", record.key)));
                }
                _ => {}
            }
        }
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
        }
    }

    pub fn last_commit_seq(&self) -> CommitSeq { self.last_commit_seq }
    pub fn next_commit_seq(&self) -> Result<CommitSeq> { self.last_commit_seq.checked_add(1).ok_or_else(|| Error::InvalidState("commit sequence exhausted".into())) }
    pub fn mutation_epoch(&self) -> u64 { self.mutation_epoch }
    pub fn records(&self) -> impl Iterator<Item = &SegmentRecord> { self.records.values() }
    pub fn record_count(&self) -> usize { self.records.len() }
    pub fn live_count(&self) -> usize { self.records.values().filter(|r| r.is_live()).count() }
    pub fn deleted_count(&self) -> usize { self.records.values().filter(|r| r.is_deleted()).count() }
    pub fn damaged_count(&self) -> usize { self.records.values().filter(|r| r.is_damaged()).count() }
    pub fn damaged_records(&self) -> impl Iterator<Item = &SegmentRecord> { self.records.values().filter(|r| r.is_damaged()) }
    pub fn zone_usage(&self) -> &BTreeMap<ZoneId, ZoneUsage> { &self.zone_usage }

    pub fn lookup(&self, key: &str) -> Result<&SegmentRecord> {
        let record = self.records.get(key).ok_or_else(|| Error::SegmentNotFound(key.to_string()))?;
        if record.is_deleted() { return Err(Error::DeletedSegment(key.to_string())); }
        if record.is_damaged() {
            let reason = record.damage.as_ref().map(|d| d.reason.clone()).unwrap_or_else(|| "no readable current copy".into());
            return Err(Error::SegmentDamaged { key: key.to_string(), reason });
        }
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
        let record = SegmentRecord { key: key.clone(), version, commit_seq, extent: Some(extent.clone()), request_id: request_id.clone(), state: SegmentState::Live, damage: None };
        self.records.insert(key.clone(), record);
        let outcome = RequestOutcome { key: key.clone(), version, commit_seq, extent: Some(extent.clone()), deleted: false, damaged: false };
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
        self.records.insert(key.clone(), SegmentRecord { key: key.clone(), version, commit_seq, extent: None, request_id: request_id.clone(), state: SegmentState::Deleted, damage: None });
        self.requests.insert(request_id, RequestOutcome { key: key.clone(), version, commit_seq, extent: None, deleted: true, damaged: false });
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

    pub fn commit_relocations(&mut self, commit_seq: CommitSeq, moves: &[(String, Extent, Extent)]) -> Result<()> {
        if commit_seq <= self.last_commit_seq { return Err(Error::RecoveryConflict(format!("relocation commit {commit_seq} is not newer than {}", self.last_commit_seq))); }
        for (key, expected_old, _) in moves {
            let current = self.lookup(key)?;
            if current.extent.as_ref() != Some(expected_old) { return Err(Error::RecoveryConflict(format!("segment {key} changed during relocation"))); }
        }
        for (key, old_extent, new_extent) in moves {
            self.account_physical(new_extent);
            self.mark_dead(old_extent);
            self.mark_live(new_extent);
            let current = self.records.get_mut(key).unwrap();
            current.extent = Some(new_extent.clone());
            current.commit_seq = commit_seq;
        }
        self.advance(commit_seq)
    }

    pub fn replay_relocations(&mut self, commit_seq: CommitSeq, moves: &[(String, Extent, Extent)]) -> Result<()> {
        if commit_seq <= self.last_commit_seq {
            let already = moves.iter().all(|(key, _, new)| self.records.get(key).and_then(|r| r.extent.as_ref()) == Some(new));
            return if already { Ok(()) } else { Err(Error::RecoveryConflict(format!("partial relocation replay at {commit_seq}"))) };
        }
        self.commit_relocations(commit_seq, moves)
    }

    /// Publish one offline takeover transaction atomically: readable segments
    /// swap to their relocated extents and unreadable segments are reclassified
    /// as damaged.  Afterward no current record points into the failed zone, so
    /// no stale frame from that zone can be read as the key's current value.
    pub fn commit_takeover(
        &mut self,
        commit_seq: CommitSeq,
        zone: ZoneId,
        moves: &[(String, Extent, Extent)],
        damaged: &[DamagedSegment],
    ) -> Result<()> {
        if commit_seq <= self.last_commit_seq {
            return Err(Error::RecoveryConflict(format!("takeover commit {commit_seq} is not newer than {}", self.last_commit_seq)));
        }
        let mut touched: HashMap<&str, ()> = HashMap::new();
        for (key, expected_old, _) in moves {
            if touched.insert(key.as_str(), ()).is_some() { return Err(Error::RecoveryConflict(format!("takeover touches {key} twice"))); }
            let current = self.lookup(key)?;
            if current.extent.as_ref() != Some(expected_old) {
                return Err(Error::RecoveryConflict(format!("segment {key} changed during offline takeover")));
            }
            if expected_old.zone != zone { return Err(Error::RecoveryConflict(format!("segment {key} extent is not inside failed zone {zone}"))); }
        }
        for item in damaged {
            if touched.insert(item.key.as_str(), ()).is_some() { return Err(Error::RecoveryConflict(format!("takeover touches {} twice", item.key))); }
            let current = self.lookup(&item.key)?;
            let extent = current.extent.as_ref().ok_or_else(|| Error::RecoveryConflict(format!("damaged segment {} has no extent", item.key)))?;
            if extent.zone != zone || extent.offset != item.damage.offset || current.version != item.version {
                return Err(Error::RecoveryConflict(format!("damaged segment {} does not match its catalog extent", item.key)));
            }
        }
        for (key, old_extent, new_extent) in moves {
            self.account_physical(new_extent);
            self.mark_dead(old_extent);
            self.mark_live(new_extent);
            let current = self.records.get_mut(key).unwrap();
            current.extent = Some(new_extent.clone());
            current.commit_seq = commit_seq;
            debug_assert!(current.is_live());
        }
        for item in damaged {
            let old = {
                let current = self.records.get_mut(&item.key).unwrap();
                let old = current.extent.take().unwrap();
                current.state = SegmentState::Damaged;
                current.damage = Some(item.damage.clone());
                current.commit_seq = commit_seq;
                old
            };
            self.mark_dead(&old);
            self.requests.insert(item.request_id.clone(), RequestOutcome {
                key: item.key.clone(),
                version: item.version,
                commit_seq,
                extent: None,
                deleted: false,
                damaged: true,
            });
        }
        self.advance(commit_seq)
    }

    pub fn replay_takeover(
        &mut self,
        commit_seq: CommitSeq,
        zone: ZoneId,
        moves: &[(String, Extent, Extent)],
        damaged: &[DamagedSegment],
    ) -> Result<()> {
        if commit_seq <= self.last_commit_seq {
            let already_moved = moves.iter().all(|(key, _, new)| self.records.get(key).and_then(|r| r.extent.as_ref()) == Some(new));
            let already_damaged = damaged.iter().all(|item| {
                self.records.get(&item.key).map(|r| r.is_damaged() && r.damage.as_ref().map(|d| d.offset) == Some(item.damage.offset)).unwrap_or(false)
            });
            return if already_moved && already_damaged { Ok(()) } else { Err(Error::RecoveryConflict(format!("partial takeover replay at {commit_seq}"))) };
        }
        self.commit_takeover(commit_seq, zone, moves, damaged)
    }

    pub fn forget_zone_after_reset(&mut self, zone: ZoneId) -> Result<()> {
        if self.records.values().any(|record| record.extent.as_ref().map(|e| e.zone == zone).unwrap_or(false)) {
            return Err(Error::InvalidState(format!("zone {zone} is still referenced by live segments")));
        }
        self.zone_usage.insert(zone, ZoneUsage::default());
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        Ok(())
    }

    pub fn live_in_zone(&self, zone: ZoneId) -> Vec<SegmentRecord> {
        self.records.values().filter(|record| record.is_live() && record.extent.as_ref().map(|e| e.zone == zone).unwrap_or(false)).cloned().collect()
    }

    pub fn validate(&self) -> Result<()> {
        let mut seen_extent: HashMap<(ZoneId, u64, u64), &str> = HashMap::new();
        for (key, record) in &self.records {
            if key != &record.key { return Err(Error::InvalidState("catalog key differs from record key".into())); }
            if record.commit_seq > self.last_commit_seq { return Err(Error::InvalidState(format!("record {key} is ahead of catalog sequence"))); }
            if record.request_id.is_empty() { return Err(Error::InvalidState(format!("record {key} has empty request id"))); }
            match record.state {
                SegmentState::Live => {
                    let extent = record.extent.as_ref().ok_or_else(|| Error::InvalidState(format!("live record {key} has no extent")))?;
                    if record.damage.is_some() { return Err(Error::InvalidState(format!("live record {key} carries damage forensics"))); }
                    let identity = (extent.zone, extent.offset, extent.generation);
                    if let Some(other) = seen_extent.insert(identity, key) { return Err(Error::InvalidState(format!("segments {other} and {key} share an extent"))); }
                }
                SegmentState::Deleted => {
                    if record.extent.is_some() || record.damage.is_some() { return Err(Error::InvalidState(format!("deleted record {key} retains extent data"))); }
                }
                SegmentState::Damaged => {
                    if record.extent.is_some() { return Err(Error::InvalidState(format!("damaged record {key} still references an extent"))); }
                    if record.damage.is_none() { return Err(Error::InvalidState(format!("damaged record {key} has no forensics"))); }
                }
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

