//! File-backed zoned device and its persisted zone report.

use crate::encoding::{atomic_write, checksum64, metadata_error, parse_u32, parse_u64, split_exact};
use crate::error::{Error, Result};
use crate::types::{align_up, DeviceGeometry, Extent, FaultPoint, Frame, FrameKind, GeometryExpansion, ScannedFrame, ZoneId, ZoneReport, ZoneState};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const DEVICE_FILE: &str = "device.bin";
const ZONE_META_FILE: &str = "zones.meta";
const GROWTH_INTENT_FILE: &str = "geometry.pending";
const ZONE_META_MAGIC: &str = "ORBIT-ZONES|2";
const GROWTH_INTENT_MAGIC: &str = "ORBIT-GROWTH|1";
const FRAME_MAGIC: &[u8; 8] = b"ORBITF2\0";
const FRAME_FORMAT: u16 = 2;
const HEADER_LEN: usize = 64;
const MIN_FRAME_ALIGNMENT: u64 = 8;

#[derive(Debug)]
pub struct ZonedDevice {
    root: PathBuf,
    file: File,
    geometry: DeviceGeometry,
    zones: Vec<ZoneReport>,
    read_only: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendPosition {
    pub extent: Extent,
    pub state_after: ZoneState,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanStop {
    WritePointer,
    ZeroHeader,
    TornTail { offset: u64, reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ZoneScan {
    pub zone: ZoneId,
    pub frames: Vec<ScannedFrame>,
    pub stop: ScanStop,
    pub observed_frontier: u64,
}

impl ZonedDevice {
    pub fn create(root: &Path, geometry: DeviceGeometry) -> Result<Self> {
        geometry.validate()?;
        fs::create_dir_all(root)?;
        let device_path = root.join(DEVICE_FILE);
        if device_path.exists() || root.join(ZONE_META_FILE).exists() {
            return Err(Error::InvalidState(format!("device already exists at {}", root.display())));
        }
        let file = OpenOptions::new().create_new(true).read(true).write(true).open(&device_path)?;
        file.set_len(geometry.total_capacity().unwrap())?;
        file.sync_all()?;
        let zones = (0..geometry.zone_count).map(|id| ZoneReport {
            id,
            state: ZoneState::Empty,
            write_pointer: 0,
            generation: 1,
            reset_count: 0,
        }).collect();
        let mut device = Self { root: root.to_path_buf(), file, geometry, zones, read_only: false };
        device.persist_zone_meta()?;
        Ok(device)
    }

    pub fn open(root: &Path, read_only: bool) -> Result<Self> {
        let intent_path = root.join(GROWTH_INTENT_FILE);
        let intent = if intent_path.exists() { read_growth_intent(&intent_path)? } else { None };
        if let Some(intent) = &intent {
            let (persisted, _) = read_zone_meta(&root.join(ZONE_META_FILE))?;
            if persisted.zone_count < intent.target.zone_count {
                // A previous expansion did not reach its commit point. Finish
                // it before any geometry comparison, so a crash mid-resize is
                // either completely old geometry or completely new geometry.
                if !read_only { apply_growth(root, intent.target)?; }
            } else if !read_only {
                // The metadata already carries the new geometry; the intent
                // file is a harmless leftover from a crash after the commit.
                fs::remove_file(&intent_path)?;
            }
        }
        let (geometry, zones) = read_zone_meta(&root.join(ZONE_META_FILE))?;
        geometry.validate()?;
        if zones.len() != geometry.zone_count as usize {
            return Err(Error::CorruptMetadata { path: root.join(ZONE_META_FILE), line: 0, reason: "zone count does not match geometry".into() });
        }
        let file = OpenOptions::new().read(true).write(!read_only).open(root.join(DEVICE_FILE))?;
        let actual_len = file.metadata()?.len();
        let expected_len = geometry.total_capacity().unwrap();
        if actual_len < expected_len {
            return Err(Error::InvalidState(format!("device length {actual_len} is shorter than geometry {expected_len}")));
        }
        if actual_len > expected_len {
            // A read-only open after the device file was extended but before
            // the zone report was replaced can still interpret the old
            // geometry by ignoring the appended tail.  Any other surplus is
            // an inconsistency rather than a recoverable growth.
            let extended_for_pending_growth = intent.as_ref()
                .and_then(|intent| intent.target.total_capacity())
                .map(|target_len| target_len == actual_len)
                .unwrap_or(false);
            if !(read_only && extended_for_pending_growth) {
                return Err(Error::InvalidState(format!("device length {actual_len} differs from geometry {expected_len}")));
            }
        }
        for (expected, report) in zones.iter().enumerate() {
            if report.id as usize != expected { return Err(Error::InvalidState("zone metadata is not ordered".into())); }
            if report.write_pointer > geometry.zone_capacity { return Err(Error::InvalidState(format!("zone {} write pointer leaves zone", report.id))); }
            if report.state == ZoneState::Empty && report.write_pointer != 0 { return Err(Error::InvalidState(format!("empty zone {} has nonzero write pointer", report.id))); }
        }
        Ok(Self { root: root.to_path_buf(), file, geometry, zones, read_only })
    }

    /// Append zones to the device, preserving every existing zone's base,
    /// generation, and write pointer.  The new zones begin empty.
    ///
    /// The operation is crash safe: an intent file is written and synced
    /// before the device grows, and the zone report is replaced only once the
    /// file has been extended.  Recovery either rolls forward to the complete
    /// new geometry or leaves the old geometry fully readable.
    pub fn grow(&mut self, target: DeviceGeometry, fault: FaultPoint) -> Result<GeometryExpansion> {
        self.ensure_writable()?;
        let previous = self.geometry;
        target.check_growth_from(&previous)?;
        if !target.appends_zones_to(&previous) {
            return Err(Error::InvalidGeometry("geometry is unchanged; growth must add zones".into()));
        }
        let appended_zones = target.zone_count - previous.zone_count;
        let bytes_added = u64::from(appended_zones)
            .checked_mul(target.zone_capacity)
            .ok_or_else(|| Error::InvalidGeometry("growth capacity overflows".into()))?;
        write_growth_intent(&self.root, target)?;
        if fault == FaultPoint::AfterGrowthIntent { return Err(Error::FaultInjected(fault.as_str().into())); }
        self.file.set_len(target.total_capacity().unwrap())?;
        self.file.sync_all()?;
        if fault == FaultPoint::AfterDeviceExtend { return Err(Error::FaultInjected(fault.as_str().into())); }
        let mut zones = self.zones.clone();
        zones.reserve(appended_zones as usize);
        for id in previous.zone_count..target.zone_count {
            zones.push(ZoneReport { id, state: ZoneState::Empty, write_pointer: 0, generation: 1, reset_count: 0 });
        }
        self.geometry = target;
        self.zones = zones;
        self.persist_zone_meta()?;
        fs::remove_file(self.root.join(GROWTH_INTENT_FILE))?;
        if fault == FaultPoint::AfterGrowthCommit { return Err(Error::FaultInjected(fault.as_str().into())); }
        Ok(GeometryExpansion { previous, current: target, appended_zones, bytes_added })
    }

    pub fn geometry(&self) -> DeviceGeometry { self.geometry }
    pub fn root(&self) -> &Path { &self.root }
    pub fn reports(&self) -> &[ZoneReport] { &self.zones }
    pub fn report(&self, zone: ZoneId) -> Result<&ZoneReport> { self.zones.get(zone as usize).ok_or(Error::ZoneNotFound(zone)) }
    pub fn read_only(&self) -> bool { self.read_only }
    pub fn open_count(&self) -> u32 { self.zones.iter().filter(|z| z.state == ZoneState::Open).count() as u32 }

    fn ensure_writable(&self) -> Result<()> {
        if self.read_only { Err(Error::ReadOnly("device was opened without write access".into())) } else { Ok(()) }
    }

    pub fn open_zone(&mut self, zone: ZoneId) -> Result<()> {
        self.ensure_writable()?;
        let current = self.report(zone)?.state;
        match current {
            ZoneState::Open => return Ok(()),
            ZoneState::Empty | ZoneState::Closed => {}
            state => return Err(Error::ZoneNotWritable { zone, state: state.to_string() }),
        }
        if self.open_count() >= self.geometry.max_open_zones { return Err(Error::OpenZoneLimit { limit: self.geometry.max_open_zones }); }
        self.zones[zone as usize].state = ZoneState::Open;
        self.persist_zone_meta()
    }

    pub fn close_zone(&mut self, zone: ZoneId) -> Result<()> {
        self.ensure_writable()?;
        let report = self.report(zone)?.clone();
        if report.state == ZoneState::Open {
            self.zones[zone as usize].state = if report.write_pointer == self.geometry.zone_capacity { ZoneState::Full } else { ZoneState::Closed };
            self.persist_zone_meta()?;
        }
        Ok(())
    }

    pub fn mark_offline(&mut self, zone: ZoneId) -> Result<()> {
        self.ensure_writable()?;
        self.report(zone)?;
        self.zones[zone as usize].state = ZoneState::Offline;
        self.persist_zone_meta()
    }

    pub fn reset_zone(&mut self, zone: ZoneId) -> Result<()> {
        self.ensure_writable()?;
        let report = self.report(zone)?.clone();
        if matches!(report.state, ZoneState::Open | ZoneState::Offline) {
            return Err(Error::InvalidState(format!("zone {zone} must be closed or full before reset")));
        }
        let base = self.geometry.zone_base(zone)?;
        self.file.seek(SeekFrom::Start(base))?;
        let zeroes = vec![0u8; 128 * 1024];
        let mut remaining = self.geometry.zone_capacity;
        while remaining > 0 {
            let count = remaining.min(zeroes.len() as u64) as usize;
            self.file.write_all(&zeroes[..count])?;
            remaining -= count as u64;
        }
        self.file.sync_data()?;
        let item = &mut self.zones[zone as usize];
        item.state = ZoneState::Empty;
        item.write_pointer = 0;
        item.generation = item.generation.saturating_add(1);
        item.reset_count = item.reset_count.saturating_add(1);
        self.persist_zone_meta()
    }

    pub fn frame_physical_len(&self, frame: &Frame) -> Result<u64> {
        let payload = frame.key.len().checked_add(frame.value.len()).and_then(|v| v.checked_add(frame.request_id.len()))
            .ok_or_else(|| Error::InvalidArgument("frame payload length overflows".into()))?;
        let unaligned = (HEADER_LEN as u64).checked_add(payload as u64).ok_or_else(|| Error::InvalidArgument("frame length overflows".into()))?;
        align_up(unaligned, u64::from(self.geometry.block_size).max(MIN_FRAME_ALIGNMENT)).ok_or_else(|| Error::InvalidArgument("frame alignment overflows".into()))
    }

    pub fn append(&mut self, zone: ZoneId, frame: &Frame, fault: FaultPoint) -> Result<AppendPosition> {
        self.ensure_writable()?;
        let report = self.report(zone)?.clone();
        if report.state != ZoneState::Open { return Err(Error::ZoneNotWritable { zone, state: report.state.to_string() }); }
        let physical_len = self.frame_physical_len(frame)?;
        let remaining = report.remaining(&self.geometry);
        if physical_len > remaining { return Err(Error::ZoneFull { zone, needed: physical_len, remaining }); }
        let encoded = encode_frame(frame, physical_len)?;
        let absolute = self.geometry.zone_base(zone)?.checked_add(report.write_pointer).ok_or_else(|| Error::InvalidState("device offset overflow".into()))?;
        self.file.seek(SeekFrom::Start(absolute))?;
        if fault == FaultPoint::AfterFrameHeader {
            self.file.write_all(&encoded[..HEADER_LEN])?;
            self.file.sync_data()?;
            return Err(Error::FaultInjected(fault.as_str().into()));
        }
        self.file.write_all(&encoded)?;
        self.file.sync_data()?;
        if fault == FaultPoint::AfterDeviceSync { return Err(Error::FaultInjected(fault.as_str().into())); }
        let item = &mut self.zones[zone as usize];
        item.write_pointer = item.write_pointer.checked_add(physical_len).ok_or_else(|| Error::InvalidState("write pointer overflow".into()))?;
        if item.write_pointer == self.geometry.zone_capacity { item.state = ZoneState::Full; }
        self.persist_zone_meta()?;
        Ok(AppendPosition {
            extent: Extent { zone, offset: report.write_pointer, physical_len, logical_len: frame.value.len() as u64, checksum: frame.payload_checksum(), generation: report.generation },
            state_after: self.zones[zone as usize].state,
        })
    }

    pub fn read_frame(&mut self, extent: &Extent) -> Result<Frame> {
        extent.validate(&self.geometry)?;
        let report = self.report(extent.zone)?;
        if !report.state.may_read() { return Err(Error::ZoneNotWritable { zone: extent.zone, state: report.state.to_string() }); }
        if report.generation != extent.generation { return Err(Error::InvalidState(format!("extent generation {} is stale; zone {} is generation {}", extent.generation, extent.zone, report.generation))); }
        if extent.end().unwrap() > report.write_pointer { return Err(Error::InvalidState("extent extends past reported write pointer".into())); }
        let absolute = self.geometry.zone_base(extent.zone)?.checked_add(extent.offset).unwrap();
        self.file.seek(SeekFrom::Start(absolute))?;
        let mut bytes = vec![0u8; extent.physical_len as usize];
        self.file.read_exact(&mut bytes)?;
        let frame = decode_frame(&bytes, extent.zone, extent.offset)?;
        let actual = frame.payload_checksum();
        if actual != extent.checksum { return Err(Error::ChecksumMismatch { object: format!("segment frame {}:{}", extent.zone, extent.offset), expected: extent.checksum, actual }); }
        Ok(frame)
    }

    pub fn scan_zone(&mut self, zone: ZoneId, tolerate_torn_tail: bool) -> Result<ZoneScan> {
        let report = self.report(zone)?.clone();
        let mut frames = Vec::new();
        let mut offset = 0u64;
        while offset < report.write_pointer {
            let absolute = self.geometry.zone_base(zone)?.checked_add(offset).unwrap();
            self.file.seek(SeekFrom::Start(absolute))?;
            let mut header = [0u8; HEADER_LEN];
            if let Err(err) = self.file.read_exact(&mut header) {
                let reason = format!("header read failed: {err}");
                if tolerate_torn_tail { return Ok(ZoneScan { zone, frames, stop: ScanStop::TornTail { offset, reason }, observed_frontier: offset }); }
                return Err(Error::CorruptFrame { zone, offset, reason });
            }
            if header.iter().all(|v| *v == 0) {
                return Ok(ZoneScan { zone, frames, stop: ScanStop::ZeroHeader, observed_frontier: offset });
            }
            let physical_len = match header_physical_len(&header) {
                Ok(value) if value >= HEADER_LEN as u64 && value <= report.write_pointer - offset => value,
                Ok(value) => {
                    let reason = format!("declared frame length {value} leaves reported frontier {}", report.write_pointer);
                    if tolerate_torn_tail { return Ok(ZoneScan { zone, frames, stop: ScanStop::TornTail { offset, reason }, observed_frontier: offset }); }
                    return Err(Error::CorruptFrame { zone, offset, reason });
                }
                Err(reason) => {
                    if tolerate_torn_tail { return Ok(ZoneScan { zone, frames, stop: ScanStop::TornTail { offset, reason }, observed_frontier: offset }); }
                    return Err(Error::CorruptFrame { zone, offset, reason });
                }
            };
            self.file.seek(SeekFrom::Start(absolute))?;
            let mut bytes = vec![0u8; physical_len as usize];
            self.file.read_exact(&mut bytes)?;
            match decode_frame(&bytes, zone, offset) {
                Ok(frame) => {
                    let extent = Extent { zone, offset, physical_len, logical_len: frame.value.len() as u64, checksum: frame.payload_checksum(), generation: report.generation };
                    frames.push(ScannedFrame { extent, frame });
                }
                Err(err) if tolerate_torn_tail => return Ok(ZoneScan { zone, frames, stop: ScanStop::TornTail { offset, reason: err.to_string() }, observed_frontier: offset }),
                Err(err) => return Err(err),
            }
            offset += physical_len;
        }
        Ok(ZoneScan { zone, frames, stop: ScanStop::WritePointer, observed_frontier: offset })
    }

    pub fn scan_all(&mut self, tolerate_torn_tail: bool) -> Result<Vec<ZoneScan>> {
        let mut scans = Vec::with_capacity(self.geometry.zone_count as usize);
        for zone in 0..self.geometry.zone_count { scans.push(self.scan_zone(zone, tolerate_torn_tail)?); }
        Ok(scans)
    }

    pub fn reconcile_frontier(&mut self, zone: ZoneId, observed: u64, allow_advance: bool) -> Result<()> {
        self.ensure_writable()?;
        let report = self.report(zone)?.clone();
        if observed > self.geometry.zone_capacity { return Err(Error::RecoveryConflict(format!("observed frontier {observed} leaves zone {zone}"))); }
        if observed < report.write_pointer { return Err(Error::RecoveryConflict(format!("zone {zone} valid scan stops at {observed} before reported pointer {}", report.write_pointer))); }
        if observed > report.write_pointer {
            if !allow_advance { return Err(Error::RecoveryConflict(format!("zone {zone} contains unreported data through {observed}"))); }
            let item = &mut self.zones[zone as usize];
            item.write_pointer = observed;
            item.state = if observed == self.geometry.zone_capacity { ZoneState::Full } else { ZoneState::Closed };
            self.persist_zone_meta()?;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> { self.file.sync_all()?; Ok(()) }

    fn persist_zone_meta(&mut self) -> Result<()> {
        let mut body = String::new();
        body.push_str(ZONE_META_MAGIC);
        body.push('\n');
        body.push_str(&format!("geometry|{}|{}|{}|{}\n", self.geometry.zone_count, self.geometry.zone_capacity, self.geometry.block_size, self.geometry.max_open_zones));
        for zone in &self.zones {
            body.push_str(&format!("zone|{}|{}|{}|{}|{}\n", zone.id, zone.state.as_str(), zone.write_pointer, zone.generation, zone.reset_count));
        }
        let checksum = checksum64(body.as_bytes());
        body.push_str(&format!("checksum|{checksum:016x}\n"));
        atomic_write(&self.root.join(ZONE_META_FILE), body.as_bytes())
    }
}

fn encode_frame(frame: &Frame, physical_len: u64) -> Result<Vec<u8>> {
    let key_len = u32::try_from(frame.key.len()).map_err(|_| Error::InvalidArgument("key exceeds frame format".into()))?;
    let value_len = u32::try_from(frame.value.len()).map_err(|_| Error::InvalidArgument("value exceeds frame format".into()))?;
    let request_len = u32::try_from(frame.request_id.len()).map_err(|_| Error::InvalidArgument("request id exceeds frame format".into()))?;
    let minimum = HEADER_LEN as u64 + u64::from(key_len) + u64::from(value_len) + u64::from(request_len);
    if physical_len < minimum || physical_len > usize::MAX as u64 { return Err(Error::InvalidArgument("invalid physical frame length".into())); }
    let mut out = vec![0u8; physical_len as usize];
    out[0..8].copy_from_slice(FRAME_MAGIC);
    out[8..10].copy_from_slice(&FRAME_FORMAT.to_le_bytes());
    out[10] = frame.kind.to_byte();
    out[11] = 0;
    out[12..16].copy_from_slice(&(HEADER_LEN as u32).to_le_bytes());
    out[16..24].copy_from_slice(&physical_len.to_le_bytes());
    out[24..32].copy_from_slice(&frame.commit_seq.to_le_bytes());
    out[32..40].copy_from_slice(&frame.version.to_le_bytes());
    out[40..44].copy_from_slice(&key_len.to_le_bytes());
    out[44..48].copy_from_slice(&value_len.to_le_bytes());
    out[48..52].copy_from_slice(&request_len.to_le_bytes());
    out[52..60].copy_from_slice(&frame.payload_checksum().to_le_bytes());
    let header_checksum = checksum64(&out[..60]) as u32;
    out[60..64].copy_from_slice(&header_checksum.to_le_bytes());
    let mut cursor = HEADER_LEN;
    out[cursor..cursor + frame.key.len()].copy_from_slice(frame.key.as_bytes());
    cursor += frame.key.len();
    out[cursor..cursor + frame.value.len()].copy_from_slice(&frame.value);
    cursor += frame.value.len();
    out[cursor..cursor + frame.request_id.len()].copy_from_slice(frame.request_id.as_bytes());
    Ok(out)
}

fn decode_frame(bytes: &[u8], zone: ZoneId, offset: u64) -> Result<Frame> {
    if bytes.len() < HEADER_LEN { return Err(Error::CorruptFrame { zone, offset, reason: "frame is shorter than header".into() }); }
    if &bytes[0..8] != FRAME_MAGIC { return Err(Error::CorruptFrame { zone, offset, reason: "bad magic".into() }); }
    let format = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
    if format != FRAME_FORMAT { return Err(Error::UnsupportedFormat { kind: "frame".into(), version: u32::from(format) }); }
    let kind = FrameKind::from_byte(bytes[10]).ok_or_else(|| Error::CorruptFrame { zone, offset, reason: format!("unknown frame kind {}", bytes[10]) })?;
    let header_len = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
    if header_len != HEADER_LEN { return Err(Error::CorruptFrame { zone, offset, reason: format!("unexpected header length {header_len}") }); }
    let physical_len = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    if physical_len != bytes.len() as u64 { return Err(Error::CorruptFrame { zone, offset, reason: format!("physical length {physical_len} differs from supplied {}", bytes.len()) }); }
    let expected_header = u32::from_le_bytes(bytes[60..64].try_into().unwrap());
    let actual_header = checksum64(&bytes[..60]) as u32;
    if expected_header != actual_header { return Err(Error::CorruptFrame { zone, offset, reason: "header checksum mismatch".into() }); }
    let commit_seq = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
    let version = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
    let key_len = u32::from_le_bytes(bytes[40..44].try_into().unwrap()) as usize;
    let value_len = u32::from_le_bytes(bytes[44..48].try_into().unwrap()) as usize;
    let request_len = u32::from_le_bytes(bytes[48..52].try_into().unwrap()) as usize;
    let expected_payload = u64::from_le_bytes(bytes[52..60].try_into().unwrap());
    let payload_end = HEADER_LEN.checked_add(key_len).and_then(|v| v.checked_add(value_len)).and_then(|v| v.checked_add(request_len))
        .ok_or_else(|| Error::CorruptFrame { zone, offset, reason: "payload length overflow".into() })?;
    if payload_end > bytes.len() { return Err(Error::CorruptFrame { zone, offset, reason: "payload leaves physical frame".into() }); }
    let key_end = HEADER_LEN + key_len;
    let value_end = key_end + value_len;
    let key = std::str::from_utf8(&bytes[HEADER_LEN..key_end]).map_err(|_| Error::CorruptFrame { zone, offset, reason: "key is not UTF-8".into() })?.to_string();
    let value = bytes[key_end..value_end].to_vec();
    let request_id = std::str::from_utf8(&bytes[value_end..payload_end]).map_err(|_| Error::CorruptFrame { zone, offset, reason: "request id is not UTF-8".into() })?.to_string();
    let frame = Frame { kind, commit_seq, version, key, value, request_id };
    let actual_payload = frame.payload_checksum();
    if expected_payload != actual_payload { return Err(Error::ChecksumMismatch { object: format!("frame {zone}:{offset}"), expected: expected_payload, actual: actual_payload }); }
    Ok(frame)
}

fn header_physical_len(header: &[u8; HEADER_LEN]) -> std::result::Result<u64, String> {
    if &header[0..8] != FRAME_MAGIC { return Err("bad magic".into()); }
    let expected = u32::from_le_bytes(header[60..64].try_into().unwrap());
    let actual = checksum64(&header[..60]) as u32;
    if expected != actual { return Err("header checksum mismatch".into()); }
    Ok(u64::from_le_bytes(header[16..24].try_into().unwrap()))
}

fn read_zone_meta(path: &Path) -> Result<(DeviceGeometry, Vec<ZoneReport>)> {
    let text = fs::read_to_string(path)?;
    let mut lines: Vec<&str> = text.lines().collect();
    if lines.len() < 3 { return Err(metadata_error(path, 0, "metadata is incomplete")); }
    let checksum_line = lines.pop().unwrap();
    let checksum_fields = split_exact(checksum_line, '|', 2).map_err(|e| metadata_error(path, lines.len() + 1, e))?;
    if checksum_fields[0] != "checksum" { return Err(metadata_error(path, lines.len() + 1, "missing checksum record")); }
    let expected = u64::from_str_radix(checksum_fields[1], 16).map_err(|_| metadata_error(path, lines.len() + 1, "invalid checksum"))?;
    let mut body = lines.join("\n"); body.push('\n');
    let actual = checksum64(body.as_bytes());
    if expected != actual { return Err(Error::ChecksumMismatch { object: path.display().to_string(), expected, actual }); }
    if lines[0] != ZONE_META_MAGIC { return Err(metadata_error(path, 1, "bad zone metadata magic")); }
    let geometry_fields = split_exact(lines[1], '|', 5).map_err(|e| metadata_error(path, 2, e))?;
    if geometry_fields[0] != "geometry" { return Err(metadata_error(path, 2, "missing geometry")); }
    let geometry = DeviceGeometry {
        zone_count: parse_u32(geometry_fields[1], "zone count").map_err(|e| metadata_error(path, 2, e))?,
        zone_capacity: parse_u64(geometry_fields[2], "zone capacity").map_err(|e| metadata_error(path, 2, e))?,
        block_size: parse_u32(geometry_fields[3], "block size").map_err(|e| metadata_error(path, 2, e))?,
        max_open_zones: parse_u32(geometry_fields[4], "max open zones").map_err(|e| metadata_error(path, 2, e))?,
    };
    let mut zones = Vec::new();
    for (index, line) in lines.iter().enumerate().skip(2) {
        let fields = split_exact(line, '|', 6).map_err(|e| metadata_error(path, index + 1, e))?;
        if fields[0] != "zone" { return Err(metadata_error(path, index + 1, "unexpected metadata record")); }
        zones.push(ZoneReport {
            id: parse_u32(fields[1], "zone id").map_err(|e| metadata_error(path, index + 1, e))?,
            state: ZoneState::parse(fields[2]).ok_or_else(|| metadata_error(path, index + 1, "invalid zone state"))?,
            write_pointer: parse_u64(fields[3], "write pointer").map_err(|e| metadata_error(path, index + 1, e))?,
            generation: parse_u64(fields[4], "generation").map_err(|e| metadata_error(path, index + 1, e))?,
            reset_count: parse_u64(fields[5], "reset count").map_err(|e| metadata_error(path, index + 1, e))?,
        });
    }
    Ok((geometry, zones))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GrowthIntent { target: DeviceGeometry }

fn write_growth_intent(root: &Path, target: DeviceGeometry) -> Result<()> {
    let mut body = String::new();
    body.push_str(GROWTH_INTENT_MAGIC);
    body.push('\n');
    body.push_str(&format!("geometry|{}|{}|{}|{}\n", target.zone_count, target.zone_capacity, target.block_size, target.max_open_zones));
    let checksum = checksum64(body.as_bytes());
    body.push_str(&format!("checksum|{checksum:016x}\n"));
    atomic_write(&root.join(GROWTH_INTENT_FILE), body.as_bytes())
}

fn read_growth_intent(path: &Path) -> Result<Option<GrowthIntent>> {
    let text = fs::read_to_string(path)?;
    let mut lines: Vec<&str> = text.lines().collect();
    if lines.len() < 3 { return Err(metadata_error(path, 0, "growth intent is incomplete")); }
    let checksum_line = lines.pop().unwrap();
    let checksum_fields = split_exact(checksum_line, '|', 2).map_err(|e| metadata_error(path, lines.len() + 1, e))?;
    if checksum_fields[0] != "checksum" { return Err(metadata_error(path, lines.len() + 1, "missing checksum record")); }
    let expected = u64::from_str_radix(checksum_fields[1], 16).map_err(|_| metadata_error(path, lines.len() + 1, "invalid checksum"))?;
    let mut body = lines.join("\n"); body.push('\n');
    let actual = checksum64(body.as_bytes());
    if expected != actual { return Err(Error::ChecksumMismatch { object: path.display().to_string(), expected, actual }); }
    if lines[0] != GROWTH_INTENT_MAGIC { return Err(metadata_error(path, 1, "bad growth intent magic")); }
    let fields = split_exact(lines[1], '|', 5).map_err(|e| metadata_error(path, 2, e))?;
    if fields[0] != "geometry" { return Err(metadata_error(path, 2, "missing geometry")); }
    Ok(Some(GrowthIntent {
        target: DeviceGeometry {
            zone_count: parse_u32(fields[1], "zone count").map_err(|e| metadata_error(path, 2, e))?,
            zone_capacity: parse_u64(fields[2], "zone capacity").map_err(|e| metadata_error(path, 2, e))?,
            block_size: parse_u32(fields[3], "block size").map_err(|e| metadata_error(path, 2, e))?,
            max_open_zones: parse_u32(fields[4], "max open zones").map_err(|e| metadata_error(path, 2, e))?,
        },
    }))
}

/// Roll a pending growth forward after an interruption.  The new zones are
/// appended as empty reports; existing zone records are preserved verbatim.
fn apply_growth(root: &Path, target: DeviceGeometry) -> Result<()> {
    let (persisted, mut zones) = read_zone_meta(&root.join(ZONE_META_FILE))?;
    target.check_growth_from(&persisted)?;
    let device_path = root.join(DEVICE_FILE);
    let file = OpenOptions::new().read(true).write(true).open(&device_path)?;
    let target_len = target.total_capacity().unwrap();
    if file.metadata()?.len() < target_len { file.set_len(target_len)?; file.sync_all()?; }
    for id in persisted.zone_count..target.zone_count {
        if zones.len() == id as usize {
            zones.push(ZoneReport { id, state: ZoneState::Empty, write_pointer: 0, generation: 1, reset_count: 0 });
        }
    }
    let mut body = String::new();
    body.push_str(ZONE_META_MAGIC);
    body.push('\n');
    body.push_str(&format!("geometry|{}|{}|{}|{}\n", target.zone_count, target.zone_capacity, target.block_size, target.max_open_zones));
    for zone in &zones {
        body.push_str(&format!("zone|{}|{}|{}|{}|{}\n", zone.id, zone.state.as_str(), zone.write_pointer, zone.generation, zone.reset_count));
    }
    let checksum = checksum64(body.as_bytes());
    body.push_str(&format!("checksum|{checksum:016x}\n"));
    atomic_write(&root.join(ZONE_META_FILE), body.as_bytes())?;
    fs::remove_file(root.join(GROWTH_INTENT_FILE))?;
    Ok(())
}

