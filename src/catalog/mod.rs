//! Authoritative logical-key catalog and per-zone accounting.

use crate::error::{Error, Result};
use crate::types::{logical_checksum, AppendReceipt, CommitSeq, Extent, SegmentRecord, ZoneId, ZoneUsage};
use std::collections::{BTreeMap, HashMap};

/// Why an extent entered the quarantine registry.  The classification tells the
/// caller whether this is an isolated bad extent or evidence of a zone-wide
/// failure without them re-running the scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuarantineScope { Key, Zone }

impl QuarantineScope {
    pub fn as_str(self) -> &'static str {
        match self { Self::Key => "key", Self::Zone => "zone" }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value { "key" => Some(Self::Key), "zone" => Some(Self::Zone), _ => None }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuarantineEntry {
    pub extent: Extent,
    pub key: String,
    pub version: u64,
    pub scope: QuarantineScope,
    pub reason: String,
    pub seq: CommitSeq,
    /// True once a proven same-version replica replaced this extent in the
    /// catalog.  The entry itself is retained as durable evidence.
    pub repaired: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrozenRecord {
    pub key: String,
    pub version: u64,
    pub bad_extent: Extent,
    pub logical_checksum: u64,
    pub scope: QuarantineScope,
    pub reason: String,
    pub seq: CommitSeq,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ZoneQuarantine {
    pub zone: ZoneId,
    pub reason: String,
    pub seq: CommitSeq,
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
    frozen: BTreeMap<String, FrozenRecord>,
    quarantine: BTreeMap<(ZoneId, u64, u64), QuarantineEntry>,
    zone_quarantine: BTreeMap<ZoneId, ZoneQuarantine>,
    last_commit_seq: CommitSeq,
    mutation_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogSnapshot {
    pub records: Vec<SegmentRecord>,
    pub requests: Vec<(String, RequestOutcome)>,
    pub zone_usage: Vec<(ZoneId, ZoneUsage)>,
    pub frozen: Vec<FrozenRecord>,
    pub quarantine: Vec<QuarantineEntry>,
    pub zone_quarantine: Vec<ZoneQuarantine>,
    pub last_commit_seq: CommitSeq,
    pub mutation_epoch: u64,
}

impl Catalog {
    pub fn new(zone_count: u32) -> Self {
        let mut zone_usage = BTreeMap::new();
        for zone in 0..zone_count { zone_usage.insert(zone, ZoneUsage::default()); }
        Self { records: BTreeMap::new(), requests: HashMap::new(), zone_usage, frozen: BTreeMap::new(), quarantine: BTreeMap::new(), zone_quarantine: BTreeMap::new(), last_commit_seq: 0, mutation_epoch: 0 }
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
        for entry in snapshot.quarantine {
            if entry.extent.zone >= zone_count { return Err(Error::RecoveryConflict(format!("quarantine references zone {}", entry.extent.zone))); }
            catalog.quarantine.insert(extent_identity(&entry.extent), entry);
        }
        for frozen in snapshot.frozen {
            if frozen.bad_extent.zone >= zone_count { return Err(Error::RecoveryConflict(format!("frozen key references zone {}", frozen.bad_extent.zone))); }
            catalog.frozen.insert(frozen.key.clone(), frozen);
        }
        for quarantined in snapshot.zone_quarantine {
            if quarantined.zone >= zone_count { return Err(Error::RecoveryConflict(format!("zone quarantine references zone {}", quarantined.zone))); }
            catalog.zone_quarantine.insert(quarantined.zone, quarantined);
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
            frozen: self.frozen.values().cloned().collect(),
            quarantine: self.quarantine.values().cloned().collect(),
            zone_quarantine: self.zone_quarantine.values().cloned().collect(),
            last_commit_seq: self.last_commit_seq,
            mutation_epoch: self.mutation_epoch,
        }
    }

    pub fn last_commit_seq(&self) -> CommitSeq { self.last_commit_seq }
    pub fn next_commit_seq(&self) -> Result<CommitSeq> { self.last_commit_seq.checked_add(1).ok_or_else(|| Error::InvalidState("commit sequence exhausted".into())) }
    pub fn mutation_epoch(&self) -> u64 { self.mutation_epoch }
    pub fn records(&self) -> impl Iterator<Item = &SegmentRecord> { self.records.values() }
    pub fn record_count(&self) -> usize { self.records.len() }
    pub fn live_count(&self) -> usize { self.records.values().filter(|r| !r.is_deleted()).count() }
    pub fn deleted_count(&self) -> usize { self.records.values().filter(|r| r.is_deleted()).count() }
    pub fn zone_usage(&self) -> &BTreeMap<ZoneId, ZoneUsage> { &self.zone_usage }
    pub fn frozen(&self) -> &BTreeMap<String, FrozenRecord> { &self.frozen }
    pub fn quarantine(&self) -> &BTreeMap<(ZoneId, u64, u64), QuarantineEntry> { &self.quarantine }
    pub fn zone_quarantine(&self) -> &BTreeMap<ZoneId, ZoneQuarantine> { &self.zone_quarantine }
    pub fn is_frozen(&self, key: &str) -> bool { self.frozen.contains_key(key) }
    pub fn is_zone_quarantined(&self, zone: ZoneId) -> bool { self.zone_quarantine.contains_key(&zone) }
    pub fn is_extent_quarantined(&self, extent: &Extent) -> bool { self.quarantine.contains_key(&extent_identity(extent)) }
    pub fn frozen_record(&self, key: &str) -> Option<&FrozenRecord> { self.frozen.get(key) }
    pub fn quarantine_entry(&self, extent: &Extent) -> Option<&QuarantineEntry> { self.quarantine.get(&extent_identity(extent)) }

    pub fn lookup(&self, key: &str) -> Result<&SegmentRecord> {
        if self.frozen.contains_key(key) { return Err(Error::KeyFrozen(key.to_string())); }
        let record = self.records.get(key).ok_or_else(|| Error::SegmentNotFound(key.to_string()))?;
        if record.is_deleted() { return Err(Error::DeletedSegment(key.to_string())); }
        Ok(record)
    }

    pub fn lookup_any(&self, key: &str) -> Option<&SegmentRecord> { self.records.get(key) }
    pub fn request_outcome(&self, request_id: &str) -> Option<&RequestOutcome> { self.requests.get(request_id) }
    pub fn next_version(&self, key: &str) -> Result<u64> {
        self.records.get(key).map(|r| r.version.checked_add(1).ok_or_else(|| Error::InvalidState("segment version exhausted".into()))).unwrap_or(Ok(1))
    }

    pub fn publish_data(&mut self, key: String, version: u64, commit_seq: CommitSeq, request_id: String, extent: Extent, value: &[u8]) -> Result<AppendReceipt> {
        self.ensure_not_frozen(&key)?;
        self.ensure_new_request(&request_id, &key)?;
        self.ensure_monotonic(&key, version, commit_seq)?;
        self.account_physical(&extent);
        let previous = self.records.get(&key).and_then(|r| r.extent.clone());
        if let Some(previous) = previous.as_ref() { self.mark_dead(previous); }
        self.mark_live(&extent);
        let record = SegmentRecord { key: key.clone(), version, commit_seq, extent: Some(extent.clone()), request_id: request_id.clone(), logical_checksum: logical_checksum(&key, version, value) };
        self.records.insert(key.clone(), record);
        let outcome = RequestOutcome { key: key.clone(), version, commit_seq, extent: Some(extent.clone()), deleted: false };
        self.requests.insert(request_id, outcome);
        self.advance(commit_seq)?;
        Ok(AppendReceipt { key, version, commit_seq, extent: Some(extent), duplicate: false })
    }

    pub fn publish_delete(&mut self, key: String, version: u64, commit_seq: CommitSeq, request_id: String, tombstone: &Extent) -> Result<AppendReceipt> {
        self.ensure_not_frozen(&key)?;
        self.ensure_new_request(&request_id, &key)?;
        self.ensure_monotonic(&key, version, commit_seq)?;
        self.account_physical(tombstone);
        self.account_unreferenced(tombstone);
        let previous = self.records.get(&key).and_then(|r| r.extent.clone());
        if let Some(previous) = previous.as_ref() { self.mark_dead(previous); }
        self.records.insert(key.clone(), SegmentRecord { key: key.clone(), version, commit_seq, extent: None, request_id: request_id.clone(), logical_checksum: 0 });
        self.requests.insert(request_id, RequestOutcome { key: key.clone(), version, commit_seq, extent: None, deleted: true });
        self.advance(commit_seq)?;
        Ok(AppendReceipt { key, version, commit_seq, extent: None, duplicate: false })
    }

    pub fn replay_data(&mut self, key: String, version: u64, commit_seq: CommitSeq, request_id: String, extent: Extent, value_checksum: u64) -> Result<()> {
        if let Some(existing) = self.requests.get(&request_id) {
            if existing.key == key && existing.version == version && existing.commit_seq == commit_seq { return Ok(()); }
            return Err(Error::RecoveryConflict(format!("request {request_id} has conflicting outcomes")));
        }
        if commit_seq <= self.last_commit_seq {
            if self.records.get(&key).map(|r| r.version >= version).unwrap_or(false) { return Ok(()); }
            return Err(Error::RecoveryConflict(format!("commit {commit_seq} predates catalog but changes {key}")));
        }
        self.publish_data_with_checksum(key, version, commit_seq, request_id, extent, value_checksum)?;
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

    fn publish_data_with_checksum(&mut self, key: String, version: u64, commit_seq: CommitSeq, request_id: String, extent: Extent, value_checksum: u64) -> Result<AppendReceipt> {
        self.ensure_not_frozen(&key)?;
        self.ensure_new_request(&request_id, &key)?;
        self.ensure_monotonic(&key, version, commit_seq)?;
        self.account_physical(&extent);
        let previous = self.records.get(&key).and_then(|r| r.extent.clone());
        if let Some(previous) = previous.as_ref() { self.mark_dead(previous); }
        self.mark_live(&extent);
        let record = SegmentRecord { key: key.clone(), version, commit_seq, extent: Some(extent.clone()), request_id: request_id.clone(), logical_checksum: value_checksum };
        self.records.insert(key.clone(), record);
        let outcome = RequestOutcome { key: key.clone(), version, commit_seq, extent: Some(extent.clone()), deleted: false };
        self.requests.insert(request_id, outcome);
        self.advance(commit_seq)?;
        Ok(AppendReceipt { key, version, commit_seq, extent: Some(extent), duplicate: false })
    }

    /// Freeze a key whose current extent is corrupt: the record keeps its
    /// version facts (version, logical checksum, original commit sequence) and
    /// the bad extent enters the quarantine registry.  No newer or older
    /// version may overwrite the key until a proven same-version repair lands.
    pub fn freeze_key(&mut self, frozen: FrozenRecord) -> Result<()> {
        let identity = extent_identity(&frozen.bad_extent);
        if let Some(existing) = self.frozen.get(&frozen.key) {
            if existing.version != frozen.version || existing.bad_extent != frozen.bad_extent {
                return Err(Error::InvalidState(format!("key {} is already frozen at version {} on another extent", frozen.key, existing.version)));
            }
            return Ok(());
        }
        let record = self.records.get(&frozen.key).ok_or_else(|| Error::SegmentNotFound(frozen.key.clone()))?;
        if record.is_deleted() { return Err(Error::DeletedSegment(frozen.key.clone())); }
        if record.version != frozen.version || record.extent.as_ref() != Some(&frozen.bad_extent) {
            return Err(Error::InvalidState(format!("freeze facts for {} do not match the current catalog record", frozen.key)));
        }
        if record.logical_checksum != frozen.logical_checksum {
            return Err(Error::InvalidState(format!("freeze logical checksum for {} does not match catalog", frozen.key)));
        }
        let entry = QuarantineEntry {
            extent: frozen.bad_extent.clone(), key: frozen.key.clone(), version: frozen.version,
            scope: frozen.scope, reason: frozen.reason.clone(), seq: frozen.seq, repaired: false,
        };
        self.quarantine.insert(identity, entry);
        self.frozen.insert(frozen.key.clone(), frozen);
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        Ok(())
    }

    pub fn quarantine_zone(&mut self, quarantined: ZoneQuarantine) -> Result<()> {
        if let Some(existing) = self.zone_quarantine.get(&quarantined.zone) {
            if existing.reason != quarantined.reason {
                return Err(Error::InvalidState(format!("zone {} already quarantined: {}", quarantined.zone, existing.reason)));
            }
            return Ok(());
        }
        self.zone_quarantine.insert(quarantined.zone, quarantined);
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        Ok(())
    }

    /// Atomically publish a repair: the frozen key swaps to the proven
    /// same-version replica, the old extent stays quarantined and is marked
    /// repaired, and the freeze is lifted.  A replica whose version or logical
    /// bytes differ is refused so an old version can never silently take over.
    pub fn commit_repair(&mut self, key: &str, repair_seq: CommitSeq, replica: Extent, logical: u64) -> Result<()> {
        let frozen = self.frozen.get(key).ok_or_else(|| Error::InvalidState(format!("key {key} is not frozen")))?.clone();
        if frozen.version != self.records.get(key).map(|r| r.version).ok_or_else(|| Error::SegmentNotFound(key.to_string()))? {
            return Err(Error::InvalidState(format!("repair for {key} would change the version facts")));
        }
        if frozen.logical_checksum != logical {
            return Err(Error::InvalidState(format!("replica for {key} does not carry the frozen version's bytes")));
        }
        if extent_identity(&replica) == extent_identity(&frozen.bad_extent) {
            return Err(Error::InvalidState(format!("repair replica for {key} is the quarantined extent itself")));
        }
        if self.quarantine.contains_key(&extent_identity(&replica)) {
            return Err(Error::InvalidState(format!("repair replica for {key} is itself quarantined")));
        }
        if self.zone_quarantine.contains_key(&replica.zone) {
            return Err(Error::ZoneQuarantined { zone: replica.zone, reason: format!("repair replica for {key} sits in a quarantined zone") });
        }
        let old = self.records.get(key).and_then(|record| record.extent.clone()).unwrap();
        self.account_physical(&replica);
        self.mark_dead(&old);
        self.mark_live(&replica);
        let record = self.records.get_mut(key).unwrap();
        record.extent = Some(replica.clone());
        record.commit_seq = repair_seq;
        let request_id = record.request_id.clone();
        if let Some(outcome) = self.requests.get_mut(&request_id) { outcome.extent = Some(replica.clone()); outcome.commit_seq = repair_seq; }
        let entry = self.quarantine.get_mut(&extent_identity(&frozen.bad_extent)).unwrap();
        entry.repaired = true;
        self.frozen.remove(key);
        self.advance(repair_seq)?;
        Ok(())
    }

    /// Replay a durable repair after reopen.  Idempotent: a replayed journal
    /// following a checkpoint never reaches this path, and a duplicate replay
    /// before the next checkpoint is accepted only when the outcome already
    /// matches exactly.
    pub fn replay_repair(&mut self, key: &str, repair_seq: CommitSeq, replica: Extent, logical: u64) -> Result<()> {
        if repair_seq <= self.last_commit_seq {
            let record = self.records.get(key).ok_or_else(|| Error::RecoveryConflict(format!("repair {repair_seq} references unknown key {key}")))?;
            if record.extent.as_ref() == Some(&replica) && !self.frozen.contains_key(key) { return Ok(()); }
            return Err(Error::RecoveryConflict(format!("partial repair replay at {repair_seq} for {key}")));
        }
        self.commit_repair(key, repair_seq, replica, logical)
    }

    pub fn replay_freeze(&mut self, frozen: FrozenRecord) -> Result<()> { self.freeze_key(frozen) }
    pub fn replay_quarantine_zone(&mut self, quarantined: ZoneQuarantine) -> Result<()> { self.quarantine_zone(quarantined) }

    pub fn commit_relocations(&mut self, commit_seq: CommitSeq, moves: &[(String, Extent, Extent)]) -> Result<()> {
        if commit_seq <= self.last_commit_seq { return Err(Error::RecoveryConflict(format!("relocation commit {commit_seq} is not newer than {}", self.last_commit_seq))); }
        for (key, expected_old, _) in moves {
            if self.frozen.contains_key(key) { return Err(Error::KeyFrozen(key.clone())); }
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

    pub fn forget_zone_after_reset(&mut self, zone: ZoneId) -> Result<()> {
        if self.records.values().any(|record| record.extent.as_ref().map(|e| e.zone == zone).unwrap_or(false)) {
            return Err(Error::InvalidState(format!("zone {zone} is still referenced by live segments")));
        }
        if self.frozen.values().any(|frozen| frozen.bad_extent.zone == zone) {
            return Err(Error::InvalidState(format!("zone {zone} still holds a frozen key's bad extent")));
        }
        self.quarantine.retain(|_, entry| entry.extent.zone != zone);
        self.zone_quarantine.remove(&zone);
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
        for (key, frozen) in &self.frozen {
            let record = self.records.get(key).ok_or_else(|| Error::InvalidState(format!("frozen key {key} has no catalog record")))?;
            if record.version != frozen.version { return Err(Error::InvalidState(format!("frozen key {key} version facts disagree with its record"))); }
            if record.extent.as_ref() != Some(&frozen.bad_extent) { return Err(Error::InvalidState(format!("frozen key {key} no longer points at the quarantined extent"))); }
            if record.logical_checksum != frozen.logical_checksum { return Err(Error::InvalidState(format!("frozen key {key} logical checksum disagrees with its record"))); }
            let entry = self.quarantine.get(&extent_identity(&frozen.bad_extent)).ok_or_else(|| Error::InvalidState(format!("frozen key {key} extent is not quarantined")))?;
            if entry.repaired { return Err(Error::InvalidState(format!("frozen key {key} points at an extent already marked repaired"))); }
        }
        for (identity, entry) in &self.quarantine {
            if extent_identity(&entry.extent) != *identity { return Err(Error::InvalidState(format!("quarantine key disagrees with extent identity for {}", entry.key))); }
            if !entry.repaired && self.frozen.get(&entry.key).map(|f| f.bad_extent == entry.extent).unwrap_or(false) {
                // Live, still-frozen quarantine: expected shape.
            }
            if entry.repaired && self.frozen.contains_key(&entry.key) {
                return Err(Error::InvalidState(format!("repaired quarantine for {} still freezes the key", entry.key)));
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

    fn ensure_not_frozen(&self, key: &str) -> Result<()> {
        if self.frozen.contains_key(key) { return Err(Error::KeyFrozen(key.to_string())); }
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

pub fn extent_identity(extent: &Extent) -> (ZoneId, u64, u64) {
    (extent.zone, extent.offset, extent.generation)
}

