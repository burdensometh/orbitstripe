use crate::encoding::checksum_parts;
use crate::error::{Error, Result};
use std::fmt::{self, Display, Formatter};

pub type ZoneId = u32;
pub type CommitSeq = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeviceGeometry {
    pub zone_count: u32,
    pub zone_capacity: u64,
    pub block_size: u32,
    pub max_open_zones: u32,
}

impl DeviceGeometry {
    pub fn validate(&self) -> Result<()> {
        if self.zone_count < 2 { return Err(Error::InvalidGeometry("at least two zones are required".into())); }
        if self.zone_capacity < 4096 { return Err(Error::InvalidGeometry("zone capacity must be at least 4096 bytes".into())); }
        if self.block_size == 0 || !self.block_size.is_power_of_two() { return Err(Error::InvalidGeometry("block size must be a non-zero power of two".into())); }
        if self.zone_capacity % u64::from(self.block_size) != 0 { return Err(Error::InvalidGeometry("zone capacity must be block aligned".into())); }
        if self.max_open_zones == 0 || self.max_open_zones > self.zone_count { return Err(Error::InvalidGeometry("max_open_zones must be within the zone count".into())); }
        self.total_capacity().ok_or_else(|| Error::InvalidGeometry("total capacity overflows u64".into()))?;
        Ok(())
    }

    pub fn total_capacity(&self) -> Option<u64> { self.zone_capacity.checked_mul(u64::from(self.zone_count)) }
    pub fn zone_base(&self, zone: ZoneId) -> Result<u64> {
        if zone >= self.zone_count { return Err(Error::ZoneNotFound(zone)); }
        self.zone_capacity.checked_mul(u64::from(zone)).ok_or_else(|| Error::InvalidGeometry("zone base overflows".into()))
    }

    /// Check that `self` can be adopted on top of `base` by appending zones.
    ///
    /// Expansion is deliberately restricted: the device grows one whole zone
    /// at a time at the tail, so every existing zone keeps its physical base.
    /// Any other change would either move already-written frames or invalidate
    /// frame alignment, and is rejected instead of migrated silently.
    pub fn check_growth_from(&self, base: &Self) -> Result<()> {
        if self.zone_capacity != base.zone_capacity {
            let verb = if self.zone_capacity < base.zone_capacity { "shrinks" } else { "changes" };
            return Err(Error::InvalidGeometry(format!(
                "zone capacity {} {} the existing {}; only appending zones is supported",
                self.zone_capacity, verb, base.zone_capacity
            )));
        }
        if self.block_size != base.block_size {
            return Err(Error::InvalidGeometry(format!(
                "block size {} differs from the existing {}; block size changes are rejected",
                self.block_size, base.block_size
            )));
        }
        if self.zone_count < base.zone_count {
            return Err(Error::InvalidGeometry(format!(
                "zone count {} shrinks below the existing {}; shrinking is rejected",
                self.zone_count, base.zone_count
            )));
        }
        self.validate()
    }

    /// True when `self` keeps the existing zones in place and appends new ones.
    pub fn appends_zones_to(&self, base: &Self) -> bool {
        self.zone_count > base.zone_count
            && self.zone_capacity == base.zone_capacity
            && self.block_size == base.block_size
    }
}

/// Result of a completed geometry expansion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GeometryExpansion {
    pub previous: DeviceGeometry,
    pub current: DeviceGeometry,
    pub appended_zones: u32,
    pub bytes_added: u64,
}

impl Default for DeviceGeometry {
    fn default() -> Self { Self { zone_count: 8, zone_capacity: 1024 * 1024, block_size: 512, max_open_zones: 2 } }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ZoneState { Empty, Open, Closed, Full, Offline }

impl ZoneState {
    pub fn as_str(self) -> &'static str {
        match self { Self::Empty => "empty", Self::Open => "open", Self::Closed => "closed", Self::Full => "full", Self::Offline => "offline" }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value { "empty" => Some(Self::Empty), "open" => Some(Self::Open), "closed" => Some(Self::Closed), "full" => Some(Self::Full), "offline" => Some(Self::Offline), _ => None }
    }
    pub fn may_read(self) -> bool { !matches!(self, Self::Offline) }
    pub fn may_append(self) -> bool { matches!(self, Self::Open) }
}

impl Display for ZoneState {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result { f.write_str(self.as_str()) }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ZoneReport {
    pub id: ZoneId,
    pub state: ZoneState,
    pub write_pointer: u64,
    pub generation: u64,
    pub reset_count: u64,
}

impl ZoneReport {
    pub fn remaining(&self, geometry: &DeviceGeometry) -> u64 { geometry.zone_capacity.saturating_sub(self.write_pointer) }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Extent {
    pub zone: ZoneId,
    pub offset: u64,
    pub physical_len: u64,
    pub logical_len: u64,
    pub checksum: u64,
    pub generation: u64,
}

impl Extent {
    pub fn end(&self) -> Option<u64> { self.offset.checked_add(self.physical_len) }
    pub fn validate(&self, geometry: &DeviceGeometry) -> Result<()> {
        if self.zone >= geometry.zone_count { return Err(Error::ZoneNotFound(self.zone)); }
        let end = self.end().ok_or_else(|| Error::InvalidState("extent end overflows".into()))?;
        if end > geometry.zone_capacity { return Err(Error::InvalidState(format!("extent {}:{}+{} leaves zone", self.zone, self.offset, self.physical_len))); }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentRecord {
    pub key: String,
    pub version: u64,
    pub commit_seq: CommitSeq,
    pub extent: Option<Extent>,
    pub request_id: String,
}

impl SegmentRecord {
    pub fn is_deleted(&self) -> bool { self.extent.is_none() }
    pub fn logical_len(&self) -> u64 { self.extent.as_ref().map(|v| v.logical_len).unwrap_or(0) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameKind { Data, Tombstone, Relocated }

impl FrameKind {
    pub fn to_byte(self) -> u8 { match self { Self::Data => 1, Self::Tombstone => 2, Self::Relocated => 3 } }
    pub fn from_byte(value: u8) -> Option<Self> { match value { 1 => Some(Self::Data), 2 => Some(Self::Tombstone), 3 => Some(Self::Relocated), _ => None } }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    pub kind: FrameKind,
    pub commit_seq: CommitSeq,
    pub version: u64,
    pub key: String,
    pub value: Vec<u8>,
    pub request_id: String,
}

impl Frame {
    pub fn payload_checksum(&self) -> u64 {
        checksum_parts(&[
            &[self.kind.to_byte()],
            &self.commit_seq.to_le_bytes(),
            &self.version.to_le_bytes(),
            self.key.as_bytes(),
            &self.value,
            self.request_id.as_bytes(),
        ])
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ZoneUsage {
    pub physical_bytes: u64,
    pub live_bytes: u64,
    pub dead_bytes: u64,
    pub frame_count: u64,
    pub live_segments: u64,
}

impl ZoneUsage {
    pub fn garbage_ratio_millis(&self) -> u32 {
        if self.physical_bytes == 0 { 0 } else { ((self.dead_bytes.saturating_mul(1000)) / self.physical_bytes).min(1000) as u32 }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendReceipt {
    pub key: String,
    pub version: u64,
    pub commit_seq: CommitSeq,
    pub extent: Option<Extent>,
    pub duplicate: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultPoint {
    None,
    AfterJournalPrepare,
    AfterFrameHeader,
    AfterDeviceSync,
    BeforeJournalCommit,
    AfterJournalCommit,
    DuringCheckpoint,
    AfterRelocateOne,
    BeforeCatalogRelocateCommit,
    BeforeVictimReset,
    AfterGrowthIntent,
    AfterDeviceExtend,
    AfterGrowthCommit,
}

impl FaultPoint {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "none" => Some(Self::None),
            "after-journal-prepare" => Some(Self::AfterJournalPrepare),
            "after-frame-header" => Some(Self::AfterFrameHeader),
            "after-device-sync" => Some(Self::AfterDeviceSync),
            "before-journal-commit" => Some(Self::BeforeJournalCommit),
            "after-journal-commit" => Some(Self::AfterJournalCommit),
            "during-checkpoint" => Some(Self::DuringCheckpoint),
            "after-relocate-one" => Some(Self::AfterRelocateOne),
            "before-catalog-relocate-commit" => Some(Self::BeforeCatalogRelocateCommit),
            "before-victim-reset" => Some(Self::BeforeVictimReset),
            "after-growth-intent" => Some(Self::AfterGrowthIntent),
            "after-device-extend" => Some(Self::AfterDeviceExtend),
            "after-growth-commit" => Some(Self::AfterGrowthCommit),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none", Self::AfterJournalPrepare => "after-journal-prepare", Self::AfterFrameHeader => "after-frame-header",
            Self::AfterDeviceSync => "after-device-sync", Self::BeforeJournalCommit => "before-journal-commit", Self::AfterJournalCommit => "after-journal-commit",
            Self::DuringCheckpoint => "during-checkpoint", Self::AfterRelocateOne => "after-relocate-one", Self::BeforeCatalogRelocateCommit => "before-catalog-relocate-commit",
            Self::BeforeVictimReset => "before-victim-reset", Self::AfterGrowthIntent => "after-growth-intent",
            Self::AfterDeviceExtend => "after-device-extend", Self::AfterGrowthCommit => "after-growth-commit",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScannedFrame {
    pub extent: Extent,
    pub frame: Frame,
}

pub fn align_up(value: u64, alignment: u64) -> Option<u64> {
    if alignment == 0 { return None; }
    let remainder = value % alignment;
    if remainder == 0 { Some(value) } else { value.checked_add(alignment - remainder) }
}

