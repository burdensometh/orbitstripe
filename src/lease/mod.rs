//! Independently managed, renewable per-zone write leases.
//!
//! A lease reserves the exclusive right to append to one zone for one holder.
//! It is persisted separately from `zones.meta` in `leases.meta` so that
//! maintenance can suspend new write permissions for a zone without rewriting
//! the device report.  A lease pins both the zone generation and an absolute
//! deadline:
//!
//! * the generation pin makes a reserved append unable to leak into a later
//!   generation (after a reset/reclaim the old token is stale);
//! * the deadline pin lets an expired lease stop new appends while every frame
//!   already committed stays readable through the ordinary catalog;
//! * transfer and restart reload the same generation/deadline pair that the
//!   lease was issued with, so a late append from the previous holder is
//!   rejected rather than silently accepted.

use crate::encoding::{atomic_write, checksum64, decode_hex, encode_hex, metadata_error, parse_u64, split_exact};
use crate::error::{Error, Result};
use crate::types::{CommitSeq, ZoneId};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const LEASE_FILE: &str = "leases.meta";
const LEASE_MAGIC: &str = "ORBIT-LEASES|1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteLease {
    pub zone: ZoneId,
    pub holder: String,
    pub token: u64,
    pub generation: u64,
    pub acquired_seq: CommitSeq,
    pub deadline_ms: u64,
    pub start_write_pointer: u64,
    pub consumed_frames: u64,
    /// True when acquiring the lease itself opened the zone and therefore
    /// consumed an `max_open_zones` slot.  Cancelling an unconsumed lease with
    /// this flag closes the zone again and returns the slot to the budget.
    pub opened_slot: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseGrant {
    pub zone: ZoneId,
    pub token: u64,
    pub generation: u64,
    pub deadline_ms: u64,
}

impl LeaseGrant {
    pub fn from_lease(lease: &WriteLease) -> Self {
        Self { zone: lease.zone, token: lease.token, generation: lease.generation, deadline_ms: lease.deadline_ms }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseView {
    pub lease: WriteLease,
    pub expired: bool,
    pub stale_generation: bool,
    pub suspended: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseCancelReport {
    pub zone: ZoneId,
    pub token: u64,
    pub consumed_frames: u64,
    pub quota_released: bool,
}

#[derive(Clone, Debug)]
pub struct LeaseTable {
    path: PathBuf,
    leases: BTreeMap<ZoneId, WriteLease>,
    suspended: BTreeSet<ZoneId>,
    next_token: u64,
    read_only: bool,
}

impl LeaseTable {
    pub fn create(root: &Path) -> Result<Self> {
        let path = root.join(LEASE_FILE);
        let table = Self { path, leases: BTreeMap::new(), suspended: BTreeSet::new(), next_token: 1, read_only: false };
        table.persist()?;
        Ok(table)
    }

    pub fn open(root: &Path, read_only: bool) -> Result<Self> {
        let path = root.join(LEASE_FILE);
        if !path.exists() {
            let table = Self { path: path.clone(), leases: BTreeMap::new(), suspended: BTreeSet::new(), next_token: 1, read_only };
            if !read_only { table.persist()?; }
            return Ok(table);
        }
        let text = fs::read_to_string(&path)?;
        let mut lines: Vec<&str> = text.lines().collect();
        if lines.len() < 2 { return Err(metadata_error(&path, 0, "lease metadata is incomplete")); }
        let checksum_line = lines.pop().unwrap();
        let checksum_fields = split_exact(checksum_line, '|', 2).map_err(|e| metadata_error(&path, lines.len() + 1, e))?;
        if checksum_fields[0] != "checksum" { return Err(metadata_error(&path, lines.len() + 1, "missing checksum record")); }
        let expected = u64::from_str_radix(checksum_fields[1], 16).map_err(|_| metadata_error(&path, lines.len() + 1, "invalid checksum"))?;
        let mut body = lines.join("\n"); body.push('\n');
        let actual = checksum64(body.as_bytes());
        if expected != actual { return Err(Error::ChecksumMismatch { object: path.display().to_string(), expected, actual }); }
        if lines[0] != LEASE_MAGIC { return Err(metadata_error(&path, 1, "bad lease metadata magic")); }
        let mut next_token = None;
        let mut leases = BTreeMap::new();
        let mut suspended = BTreeSet::new();
        for (index, line) in lines.iter().enumerate().skip(1) {
            let line_no = index + 1;
            let fields: Vec<&str> = line.split('|').collect();
            match fields.first().copied() {
                Some("next") if fields.len() == 2 => {
                    if next_token.is_some() { return Err(metadata_error(&path, line_no, "duplicate next-token record")); }
                    next_token = Some(parse_u64(fields[1], "next token").map_err(|e| metadata_error(&path, line_no, e))?);
                }
                Some("lease") if fields.len() == 10 => {
                    let zone = fields[1].parse::<u32>().map_err(|_| metadata_error(&path, line_no, "invalid lease zone"))?;
                    let holder = String::from_utf8(decode_hex(fields[2]).map_err(|e| metadata_error(&path, line_no, e))?).map_err(|_| metadata_error(&path, line_no, "lease holder is not UTF-8"))?;
                    let lease = WriteLease {
                        zone,
                        holder,
                        token: parse_u64(fields[3], "lease token").map_err(|e| metadata_error(&path, line_no, e))?,
                        generation: parse_u64(fields[4], "lease generation").map_err(|e| metadata_error(&path, line_no, e))?,
                        acquired_seq: parse_u64(fields[5], "lease sequence").map_err(|e| metadata_error(&path, line_no, e))?,
                        deadline_ms: parse_u64(fields[6], "lease deadline").map_err(|e| metadata_error(&path, line_no, e))?,
                        start_write_pointer: parse_u64(fields[7], "lease start pointer").map_err(|e| metadata_error(&path, line_no, e))?,
                        consumed_frames: parse_u64(fields[8], "lease consumed frames").map_err(|e| metadata_error(&path, line_no, e))?,
                        opened_slot: match fields[9] { "1" => true, "0" => false, _ => return Err(metadata_error(&path, line_no, "invalid opened-slot flag")) },
                    };
                    if leases.insert(zone, lease).is_some() { return Err(metadata_error(&path, line_no, "duplicate lease for one zone")); }
                }
                Some("suspended") if fields.len() == 2 => {
                    let zone = fields[1].parse::<u32>().map_err(|_| metadata_error(&path, line_no, "invalid suspended zone"))?;
                    suspended.insert(zone);
                }
                _ => return Err(metadata_error(&path, line_no, "invalid lease metadata record")),
            }
        }
        Ok(Self { path, leases, suspended, next_token: next_token.unwrap_or(1), read_only })
    }

    pub fn validate(&self, zone_count: u32) -> Result<()> {
        let mut seen_tokens = BTreeSet::new();
        for (zone, lease) in &self.leases {
            if zone != &lease.zone { return Err(Error::InvalidState("lease zone differs from key".into())); }
            if *zone >= zone_count { return Err(Error::InvalidState(format!("lease references zone {zone}"))); }
            if lease.holder.is_empty() { return Err(Error::InvalidState(format!("lease on zone {zone} has an empty holder"))); }
            if !seen_tokens.insert(lease.token) { return Err(Error::InvalidState(format!("duplicate lease token {}", lease.token))); }
        }
        for zone in &self.suspended {
            if *zone >= zone_count { return Err(Error::InvalidState(format!("suspended zone {zone} does not exist"))); }
        }
        if self.next_token == 0 { return Err(Error::InvalidState("lease token space is exhausted".into())); }
        Ok(())
    }

    fn persist(&self) -> Result<()> {
        if self.read_only { return Ok(()); }
        self.persist_table(self)
    }

    fn persist_table(&self, table: &LeaseTable) -> Result<()> {
        let mut body = String::new();
        body.push_str(LEASE_MAGIC); body.push('\n');
        body.push_str(&format!("next|{}\n", table.next_token));
        for lease in table.leases.values() {
            body.push_str(&format!(
                "lease|{}|{}|{}|{}|{}|{}|{}|{}|{}\n",
                lease.zone, encode_hex(lease.holder.as_bytes()), lease.token, lease.generation,
                lease.acquired_seq, lease.deadline_ms, lease.start_write_pointer, lease.consumed_frames,
                u8::from(lease.opened_slot),
            ));
        }
        for zone in &table.suspended { body.push_str(&format!("suspended|{zone}\n")); }
        let checksum = checksum64(body.as_bytes());
        body.push_str(&format!("checksum|{checksum:016x}\n"));
        atomic_write(&self.path, body.as_bytes())
    }

    pub fn path(&self) -> &Path { &self.path }
    pub fn read_only(&self) -> bool { self.read_only }
    pub fn leases(&self) -> impl Iterator<Item = &WriteLease> { self.leases.values() }
    pub fn lease(&self, zone: ZoneId) -> Option<&WriteLease> { self.leases.get(&zone) }
    pub fn has_lease(&self, zone: ZoneId) -> bool { self.leases.contains_key(&zone) }
    pub fn is_suspended(&self, zone: ZoneId) -> bool { self.suspended.contains(&zone) }
    pub fn suspended_zones(&self) -> Vec<ZoneId> { self.suspended.iter().copied().collect() }
    pub fn next_token_value(&self) -> u64 { self.next_token }

    /// Zones that no foreground, unleased append may touch: every suspended
    /// zone and every zone whose holder still owns a live append right (deadline
    /// not passed and pinned generation current).  An expired or stale lease
    /// no longer blocks ordinary writes — it only refuses its own late appends
    /// and cannot be renewed — so a maintenance-suspended zone stays blocked
    /// until it is explicitly resumed.
    pub fn blocked_zones(&self, now_ms: u64, device_generation: impl Fn(ZoneId) -> Option<u64>) -> Vec<ZoneId> {
        let mut zones: BTreeSet<ZoneId> = self.suspended.iter().copied().collect();
        zones.extend(self.active_zones(now_ms, device_generation));
        zones.into_iter().collect()
    }

    /// Zones whose holder currently owns a live append right: the lease
    /// deadline has not passed and the pinned generation still matches.
    pub fn active_zones(&self, now_ms: u64, device_generation: impl Fn(ZoneId) -> Option<u64>) -> Vec<ZoneId> {
        self.leases.values().filter(|lease| {
            now_ms < lease.deadline_ms && device_generation(lease.zone).map(|g| g == lease.generation).unwrap_or(false)
        }).map(|lease| lease.zone).collect()
    }

    pub fn view(&self, lease: &WriteLease, now_ms: u64, device_generation: u64) -> LeaseView {
        LeaseView {
            lease: lease.clone(),
            expired: now_ms >= lease.deadline_ms,
            stale_generation: device_generation != lease.generation,
            suspended: self.is_suspended(lease.zone),
        }
    }

    pub fn upsert_new(&mut self, lease: WriteLease) -> Result<()> {
        let backup = self.clone();
        self.leases.insert(lease.zone, lease.clone());
        // A newly issued lease always consumes a fresh token.
        match lease.token.checked_add(1) {
            Some(next) => self.next_token = next,
            None => { *self = backup; return Err(Error::InvalidState("lease token space is exhausted".into())); }
        }
        if let Err(err) = self.persist() { *self = backup; return Err(err); }
        Ok(())
    }

    pub fn replace(&mut self, lease: WriteLease) -> Result<()> {
        let backup = self.clone();
        self.leases.insert(lease.zone, lease);
        if let Err(err) = self.persist() { *self = backup; return Err(err); }
        Ok(())
    }

    pub fn remove(&mut self, zone: ZoneId) -> Result<Option<WriteLease>> {
        let backup = self.clone();
        let removed = self.leases.remove(&zone);
        if let Err(err) = self.persist() { *self = backup; return Err(err); }
        Ok(removed)
    }

    pub fn record_consumption(&mut self, zone: ZoneId, token: u64) -> Result<()> {
        let backup = self.clone();
        let lease = self.leases.get_mut(&zone).ok_or_else(|| Error::InvalidState(format!("lease for zone {zone} disappeared during append")))?;
        if lease.token != token { *self = backup; return Err(Error::LeaseTokenMismatch { zone }); }
        lease.consumed_frames = lease.consumed_frames.saturating_add(1);
        if let Err(err) = self.persist() { *self = backup; return Err(err); }
        Ok(())
    }

    pub fn set_suspended(&mut self, zone: ZoneId, suspended: bool) -> Result<()> {
        let backup = self.clone();
        if suspended { self.suspended.insert(zone); } else { self.suspended.remove(&zone); }
        if let Err(err) = self.persist() { *self = backup; return Err(err); }
        Ok(())
    }
}

pub fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}
