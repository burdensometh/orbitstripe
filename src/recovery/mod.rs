//! Write-ahead journal, checkpoints, and deterministic catalog recovery.

use crate::catalog::{Catalog, CatalogSnapshot, RequestOutcome};
use crate::device::ZonedDevice;
use crate::encoding::{atomic_write, checksum64, decode_hex, encode_hex, metadata_error, parse_u32, parse_u64, split_exact};
use crate::error::{Error, Result};
use crate::types::{CommitSeq, DeviceGeometry, Extent, FrameKind, SegmentRecord, ZoneUsage};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub(crate) const JOURNAL_FILE: &str = "journal.log";
const CHECKPOINT_FILE: &str = "catalog.chk";
const JOURNAL_MAGIC: &str = "ORBIT-JOURNAL|2";
const CHECKPOINT_MAGIC: &str = "ORBIT-CHECKPOINT|2";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalRecord {
    Prepare { seq: CommitSeq, kind: FrameKind, key: String, version: u64, request_id: String },
    Commit { seq: CommitSeq, extent: Extent },
    RelocateBegin { seq: CommitSeq, victim: u32 },
    RelocateMove { seq: CommitSeq, key: String, old_extent: Extent, new_extent: Extent },
    RelocateCommit { seq: CommitSeq },
    ZoneReset { seq: CommitSeq, zone: u32, generation: u64 },
    Checkpoint { seq: CommitSeq, checksum: u64 },
}

impl JournalRecord {
    pub fn seq(&self) -> CommitSeq {
        match self {
            Self::Prepare { seq, .. } | Self::Commit { seq, .. } | Self::RelocateBegin { seq, .. } |
            Self::RelocateMove { seq, .. } | Self::RelocateCommit { seq } | Self::ZoneReset { seq, .. } |
            Self::Checkpoint { seq, .. } => *seq,
        }
    }

    fn encode(&self) -> String {
        match self {
            Self::Prepare { seq, kind, key, version, request_id } => format!("prepare|{seq}|{}|{version}|{}|{}", kind.to_byte(), encode_hex(key.as_bytes()), encode_hex(request_id.as_bytes())),
            Self::Commit { seq, extent } => format!("commit|{seq}|{}", encode_extent(extent)),
            Self::RelocateBegin { seq, victim } => format!("relocate-begin|{seq}|{victim}"),
            Self::RelocateMove { seq, key, old_extent, new_extent } => format!("relocate-move|{seq}|{}|{}|{}", encode_hex(key.as_bytes()), encode_extent(old_extent), encode_extent(new_extent)),
            Self::RelocateCommit { seq } => format!("relocate-commit|{seq}"),
            Self::ZoneReset { seq, zone, generation } => format!("zone-reset|{seq}|{zone}|{generation}"),
            Self::Checkpoint { seq, checksum } => format!("checkpoint|{seq}|{checksum:016x}"),
        }
    }

    fn decode(line: &str) -> std::result::Result<Self, String> {
        let fields: Vec<_> = line.split('|').collect();
        match fields.first().copied() {
            Some("prepare") if fields.len() == 6 => {
                let kind_byte = fields[2].parse::<u8>().map_err(|_| "invalid frame kind")?;
                Ok(Self::Prepare {
                    seq: parse_u64(fields[1], "sequence")?,
                    kind: FrameKind::from_byte(kind_byte).ok_or("unknown frame kind")?,
                    version: parse_u64(fields[3], "version")?,
                    key: String::from_utf8(decode_hex(fields[4])?).map_err(|_| "key is not UTF-8")?,
                    request_id: String::from_utf8(decode_hex(fields[5])?).map_err(|_| "request id is not UTF-8")?,
                })
            }
            Some("commit") if fields.len() == 8 => Ok(Self::Commit { seq: parse_u64(fields[1], "sequence")?, extent: decode_extent(&fields[2..8])? }),
            Some("relocate-begin") if fields.len() == 3 => Ok(Self::RelocateBegin { seq: parse_u64(fields[1], "sequence")?, victim: parse_u32(fields[2], "victim")? }),
            Some("relocate-move") if fields.len() == 15 => Ok(Self::RelocateMove {
                seq: parse_u64(fields[1], "sequence")?,
                key: String::from_utf8(decode_hex(fields[2])?).map_err(|_| "key is not UTF-8")?,
                old_extent: decode_extent(&fields[3..9])?,
                new_extent: decode_extent(&fields[9..15])?,
            }),
            Some("relocate-commit") if fields.len() == 2 => Ok(Self::RelocateCommit { seq: parse_u64(fields[1], "sequence")? }),
            Some("zone-reset") if fields.len() == 4 => Ok(Self::ZoneReset { seq: parse_u64(fields[1], "sequence")?, zone: parse_u32(fields[2], "zone")?, generation: parse_u64(fields[3], "generation")? }),
            Some("checkpoint") if fields.len() == 3 => Ok(Self::Checkpoint { seq: parse_u64(fields[1], "sequence")?, checksum: u64::from_str_radix(fields[2], 16).map_err(|_| "invalid checkpoint checksum")? }),
            Some(kind) => Err(format!("invalid {kind} journal record with {} fields", fields.len())),
            None => Err("empty journal record".into()),
        }
    }
}

#[derive(Debug)]
pub struct Journal {
    path: PathBuf,
    file: File,
    read_only: bool,
}

impl Journal {
    pub fn create(root: &Path) -> Result<Self> {
        let path = root.join(JOURNAL_FILE);
        let mut file = OpenOptions::new().create_new(true).read(true).write(true).open(&path)?;
        writeln!(file, "{JOURNAL_MAGIC}")?;
        file.sync_all()?;
        Ok(Self { path, file, read_only: false })
    }

    pub fn open(root: &Path, read_only: bool) -> Result<Self> {
        let path = root.join(JOURNAL_FILE);
        let mut file = OpenOptions::new().read(true).write(!read_only).open(&path)?;
        let mut first = String::new();
        BufReader::new(file.try_clone()?).read_line(&mut first)?;
        if first.trim_end() != JOURNAL_MAGIC { return Err(metadata_error(&path, 1, "bad journal magic")); }
        if !read_only { file.seek(SeekFrom::End(0))?; }
        Ok(Self { path, file, read_only })
    }

    pub fn append(&mut self, record: &JournalRecord) -> Result<()> {
        if self.read_only { return Err(Error::ReadOnly("journal is read-only".into())); }
        self.file.seek(SeekFrom::End(0))?;
        let body = record.encode();
        let checksum = checksum64(body.as_bytes());
        writeln!(self.file, "{body}|{checksum:016x}")?;
        self.file.sync_data()?;
        Ok(())
    }

    pub fn records(&self, tolerate_truncated_tail: bool) -> Result<JournalRead> {
        read_journal(&self.path, tolerate_truncated_tail)
    }

    pub fn sync(&mut self) -> Result<()> { self.file.sync_all()?; Ok(()) }
    pub fn path(&self) -> &Path { &self.path }
}

#[derive(Clone, Debug, Default)]
pub struct JournalRead {
    pub records: Vec<JournalRecord>,
    pub truncated_tail: Option<String>,
    pub valid_bytes: u64,
}

fn read_journal(path: &Path, tolerate_truncated_tail: bool) -> Result<JournalRead> {
    let bytes = fs::read(path)?;
    let ends_with_newline = bytes.last().copied() == Some(b'\n');
    let text = std::str::from_utf8(&bytes).map_err(|_| metadata_error(path, 0, "journal is not UTF-8"))?;
    let mut result = JournalRead::default();
    let mut consumed = 0u64;
    for (index, raw) in text.split_inclusive('\n').enumerate() {
        let complete = raw.ends_with('\n');
        let line = raw.trim_end_matches('\n').trim_end_matches('\r');
        if index == 0 {
            if line != JOURNAL_MAGIC { return Err(metadata_error(path, 1, "bad journal magic")); }
            consumed += raw.len() as u64;
            result.valid_bytes = consumed;
            continue;
        }
        if line.is_empty() { consumed += raw.len() as u64; result.valid_bytes = consumed; continue; }
        if !complete && !ends_with_newline {
            let reason = format!("truncated journal line {}", index + 1);
            if tolerate_truncated_tail { result.truncated_tail = Some(reason); break; }
            return Err(metadata_error(path, index + 1, reason));
        }
        let split = line.rsplit_once('|').ok_or_else(|| metadata_error(path, index + 1, "record has no checksum"))?;
        let expected = u64::from_str_radix(split.1, 16).map_err(|_| metadata_error(path, index + 1, "invalid record checksum"))?;
        let actual = checksum64(split.0.as_bytes());
        if expected != actual {
            let reason = format!("record checksum mismatch: expected {expected:016x}, got {actual:016x}");
            if tolerate_truncated_tail && index + 1 == text.lines().count() { result.truncated_tail = Some(reason); break; }
            return Err(metadata_error(path, index + 1, reason));
        }
        let record = JournalRecord::decode(split.0).map_err(|e| metadata_error(path, index + 1, e))?;
        result.records.push(record);
        consumed += raw.len() as u64;
        result.valid_bytes = consumed;
    }
    Ok(result)
}

/// Classification of the first unparseable region of a journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JournalDamageKind {
    /// The final line is missing its terminating newline (a torn append).
    TruncatedLine,
    /// A complete line carries a checksum that does not match its body.
    ChecksumMismatch,
    /// The checksum is valid but the record body cannot be decoded.
    MalformedRecord,
    /// The magic first line is missing or wrong.
    BadMagic,
    /// The file is not valid UTF-8 at the reported offset.
    NotUtf8,
}

impl JournalDamageKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TruncatedLine => "truncated-line",
            Self::ChecksumMismatch => "checksum-mismatch",
            Self::MalformedRecord => "malformed-record",
            Self::BadMagic => "bad-magic",
            Self::NotUtf8 => "not-utf8",
        }
    }
}

/// Exact location of the first damaged journal region.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalBoundary {
    /// 1-based line number at which the damaged region starts (0 for byte-level damage).
    pub line: usize,
    /// File offset where the damaged region starts; this is also the length of the
    /// prefix covered by fully valid lines.
    pub byte_offset: u64,
    /// True when the damaged region reaches end-of-file, i.e. the damage is a tail
    /// fragment that can be removed by a single truncation at `byte_offset`.
    pub reaches_eof: bool,
    pub kind: JournalDamageKind,
    pub reason: String,
}

/// A line-oriented journal diagnosis that keeps the precise truncation boundary and
/// every record from the valid prefix (even when the tail is damaged).
#[derive(Clone, Debug)]
pub struct JournalDiagnosis {
    pub path: PathBuf,
    pub file_len: u64,
    pub valid_bytes: u64,
    pub records: Vec<JournalRecord>,
    pub boundary: Option<JournalBoundary>,
    /// Raw bytes from `boundary.byte_offset` to EOF (empty when the journal is healthy).
    pub tail_bytes: Vec<u8>,
}

/// Parse the journal without tolerating damage, recording the first boundary precisely.
/// Unlike [`read_journal`] this never drops the valid prefix and never folds a bad
/// final line into a vague error string.
pub fn diagnose_journal(path: &Path) -> Result<JournalDiagnosis> {
    let bytes = fs::read(path)?;
    let file_len = bytes.len() as u64;
    let mut diagnosis = JournalDiagnosis {
        path: path.to_path_buf(), file_len, valid_bytes: 0, records: Vec::new(), boundary: None, tail_bytes: Vec::new(),
    };
    let text = match std::str::from_utf8(&bytes) {
        Ok(text) => text,
        Err(error) => {
            let offset = error.valid_up_to() as u64;
            diagnosis.boundary = Some(JournalBoundary {
                line: 0, byte_offset: offset, reaches_eof: true, kind: JournalDamageKind::NotUtf8,
                reason: format!("journal is not UTF-8 near byte {offset}: {error}"),
            });
            diagnosis.tail_bytes = bytes[offset as usize..].to_vec();
            return Ok(diagnosis);
        }
    };
    let mut cursor = 0u64;
    for (index, raw) in text.split_inclusive('\n').enumerate() {
        let start = cursor;
        cursor += raw.len() as u64;
        let reaches_eof = cursor == file_len;
        let complete = raw.ends_with('\n');
        let line = raw.trim_end_matches('\n').trim_end_matches('\r');
        let line_no = index + 1;
        let damage = |kind: JournalDamageKind, reason: String, diagnosis: &mut JournalDiagnosis| {
            diagnosis.boundary = Some(JournalBoundary { line: line_no, byte_offset: start, reaches_eof, kind, reason });
            diagnosis.tail_bytes = bytes[start as usize..].to_vec();
        };
        if index == 0 {
            if line != JOURNAL_MAGIC {
                damage(JournalDamageKind::BadMagic, "bad journal magic".into(), &mut diagnosis);
                break;
            }
            diagnosis.valid_bytes = cursor;
            continue;
        }
        if line.is_empty() {
            diagnosis.valid_bytes = cursor;
            continue;
        }
        if !complete {
            damage(JournalDamageKind::TruncatedLine, format!("truncated journal line {line_no}: no terminating newline"), &mut diagnosis);
            break;
        }
        let Some((body, expected_hex)) = line.rsplit_once('|') else {
            damage(JournalDamageKind::MalformedRecord, format!("journal line {line_no} has no checksum field"), &mut diagnosis);
            break;
        };
        let Ok(expected) = u64::from_str_radix(expected_hex, 16) else {
            damage(JournalDamageKind::MalformedRecord, format!("journal line {line_no} has an invalid checksum value {expected_hex:?}"), &mut diagnosis);
            break;
        };
        let actual = checksum64(body.as_bytes());
        if expected != actual {
            damage(
                JournalDamageKind::ChecksumMismatch,
                format!("journal line {line_no} record checksum mismatch: expected {expected:016x}, got {actual:016x}"),
                &mut diagnosis,
            );
            break;
        }
        match JournalRecord::decode(body) {
            Ok(record) => diagnosis.records.push(record),
            Err(reason) => {
                damage(JournalDamageKind::MalformedRecord, format!("journal line {line_no} decode failed: {reason}"), &mut diagnosis);
                break;
            }
        }
        diagnosis.valid_bytes = cursor;
    }
    if diagnosis.boundary.is_none() && file_len == 0 {
        diagnosis.boundary = Some(JournalBoundary {
            line: 1, byte_offset: 0, reaches_eof: true, kind: JournalDamageKind::BadMagic,
            reason: "journal is empty; missing ORBIT-JOURNAL|2 magic".into(),
        });
    }
    Ok(diagnosis)
}

#[derive(Clone, Debug)]
pub struct CheckpointStore { path: PathBuf }

impl CheckpointStore {
    pub fn new(root: &Path) -> Self { Self { path: root.join(CHECKPOINT_FILE) } }
    pub fn exists(&self) -> bool { self.path.exists() }
    pub fn path(&self) -> &Path { &self.path }

    pub fn save(&self, geometry: DeviceGeometry, catalog: &Catalog) -> Result<u64> {
        let snapshot = catalog.snapshot();
        let mut body = String::new();
        body.push_str(CHECKPOINT_MAGIC); body.push('\n');
        body.push_str(&format!("geometry|{}|{}|{}|{}\n", geometry.zone_count, geometry.zone_capacity, geometry.block_size, geometry.max_open_zones));
        body.push_str(&format!("state|{}|{}\n", snapshot.last_commit_seq, snapshot.mutation_epoch));
        for (zone, usage) in snapshot.zone_usage {
            body.push_str(&format!("usage|{zone}|{}|{}|{}|{}|{}\n", usage.physical_bytes, usage.live_bytes, usage.dead_bytes, usage.frame_count, usage.live_segments));
        }
        for record in snapshot.records {
            let extent = record.extent.as_ref().map(encode_extent).unwrap_or_else(|| "-|-|-|-|-|-".into());
            body.push_str(&format!("segment|{}|{}|{}|{}|{}\n", encode_hex(record.key.as_bytes()), record.version, record.commit_seq, encode_hex(record.request_id.as_bytes()), extent));
        }
        for (request, outcome) in snapshot.requests {
            let extent = outcome.extent.as_ref().map(encode_extent).unwrap_or_else(|| "-|-|-|-|-|-".into());
            body.push_str(&format!("request|{}|{}|{}|{}|{}|{}|{}\n", encode_hex(request.as_bytes()), encode_hex(outcome.key.as_bytes()), outcome.version, outcome.commit_seq, u8::from(outcome.deleted), extent, if outcome.deleted { "d" } else { "v" }));
        }
        let checksum = checksum64(body.as_bytes());
        body.push_str(&format!("checksum|{checksum:016x}\n"));
        atomic_write(&self.path, body.as_bytes())?;
        Ok(checksum)
    }

    pub fn load(&self, expected_geometry: DeviceGeometry) -> Result<Option<CatalogSnapshot>> {
        if !self.path.exists() { return Ok(None); }
        let text = fs::read_to_string(&self.path)?;
        let mut lines: Vec<&str> = text.lines().collect();
        if lines.len() < 4 { return Err(metadata_error(&self.path, 0, "checkpoint is incomplete")); }
        let check_line = lines.pop().unwrap();
        let check_fields = split_exact(check_line, '|', 2).map_err(|e| metadata_error(&self.path, lines.len() + 1, e))?;
        if check_fields[0] != "checksum" { return Err(metadata_error(&self.path, lines.len() + 1, "missing checksum")); }
        let expected = u64::from_str_radix(check_fields[1], 16).map_err(|_| metadata_error(&self.path, lines.len() + 1, "invalid checksum"))?;
        let mut body = lines.join("\n"); body.push('\n');
        let actual = checksum64(body.as_bytes());
        if expected != actual { return Err(Error::ChecksumMismatch { object: self.path.display().to_string(), expected, actual }); }
        if lines[0] != CHECKPOINT_MAGIC { return Err(metadata_error(&self.path, 1, "bad checkpoint magic")); }
        let geo = split_exact(lines[1], '|', 5).map_err(|e| metadata_error(&self.path, 2, e))?;
        if geo[0] != "geometry" { return Err(metadata_error(&self.path, 2, "missing geometry")); }
        let geometry = DeviceGeometry {
            zone_count: parse_u32(geo[1], "zone count").map_err(|e| metadata_error(&self.path, 2, e))?,
            zone_capacity: parse_u64(geo[2], "zone capacity").map_err(|e| metadata_error(&self.path, 2, e))?,
            block_size: parse_u32(geo[3], "block size").map_err(|e| metadata_error(&self.path, 2, e))?,
            max_open_zones: parse_u32(geo[4], "open limit").map_err(|e| metadata_error(&self.path, 2, e))?,
        };
        if geometry != expected_geometry { return Err(Error::RecoveryConflict(format!("checkpoint geometry {:?} differs from device {:?}", geometry, expected_geometry))); }
        let state = split_exact(lines[2], '|', 3).map_err(|e| metadata_error(&self.path, 3, e))?;
        if state[0] != "state" { return Err(metadata_error(&self.path, 3, "missing state record")); }
        let last_commit_seq = parse_u64(state[1], "last commit").map_err(|e| metadata_error(&self.path, 3, e))?;
        let mutation_epoch = parse_u64(state[2], "mutation epoch").map_err(|e| metadata_error(&self.path, 3, e))?;
        let mut records = Vec::new();
        let mut requests = Vec::new();
        let mut usage = Vec::new();
        for (index, line) in lines.iter().enumerate().skip(3) {
            let fields: Vec<_> = line.split('|').collect();
            match fields.first().copied() {
                Some("usage") if fields.len() == 7 => usage.push((
                    parse_u32(fields[1], "zone").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                    ZoneUsage {
                        physical_bytes: parse_u64(fields[2], "physical bytes").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        live_bytes: parse_u64(fields[3], "live bytes").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        dead_bytes: parse_u64(fields[4], "dead bytes").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        frame_count: parse_u64(fields[5], "frame count").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        live_segments: parse_u64(fields[6], "live segments").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                    }
                )),
                Some("segment") if fields.len() == 11 => {
                    let extent = decode_optional_extent(&fields[5..11]).map_err(|e| metadata_error(&self.path, index + 1, e))?;
                    records.push(SegmentRecord {
                        key: decode_utf8(fields[1], "key").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        version: parse_u64(fields[2], "version").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        commit_seq: parse_u64(fields[3], "sequence").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        request_id: decode_utf8(fields[4], "request id").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        extent,
                    });
                }
                Some("request") if fields.len() == 13 => {
                    let request_id = decode_utf8(fields[1], "request id").map_err(|e| metadata_error(&self.path, index + 1, e))?;
                    let deleted = match fields[5] { "0" => false, "1" => true, _ => return Err(metadata_error(&self.path, index + 1, "invalid deleted flag")) };
                    let extent = decode_optional_extent(&fields[6..12]).map_err(|e| metadata_error(&self.path, index + 1, e))?;
                    requests.push((request_id, RequestOutcome {
                        key: decode_utf8(fields[2], "key").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        version: parse_u64(fields[3], "version").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        commit_seq: parse_u64(fields[4], "sequence").map_err(|e| metadata_error(&self.path, index + 1, e))?,
                        extent,
                        deleted,
                    }));
                }
                _ => return Err(metadata_error(&self.path, index + 1, "invalid checkpoint record")),
            }
        }
        Ok(Some(CatalogSnapshot { records, requests, zone_usage: usage, last_commit_seq, mutation_epoch }))
    }
}

#[derive(Clone, Debug, Default)]
pub struct RecoveryReport {
    pub checkpoint_loaded: bool,
    pub checkpoint_seq: CommitSeq,
    pub replayed_commits: usize,
    pub ignored_prepares: usize,
    pub replayed_relocations: usize,
    pub truncated_journal_tail: Option<String>,
    pub device_frames_checked: usize,
    pub orphan_frames: usize,
}

#[derive(Clone, Debug)]
struct PendingWrite { kind: FrameKind, key: String, version: u64, request_id: String, extent: Option<Extent> }

pub fn recover_catalog(root: &Path, device: &mut ZonedDevice, tolerate_truncated_tail: bool) -> Result<(Catalog, RecoveryReport)> {
    let geometry = device.geometry();
    let checkpoint = CheckpointStore::new(root);
    let loaded = checkpoint.load(geometry)?;
    let mut report = RecoveryReport::default();
    let mut catalog = if let Some(snapshot) = loaded {
        report.checkpoint_loaded = true;
        report.checkpoint_seq = snapshot.last_commit_seq;
        Catalog::from_snapshot(snapshot, geometry.zone_count)?
    } else { Catalog::new(geometry.zone_count) };
    let journal = Journal::open(root, true)?;
    let read = journal.records(tolerate_truncated_tail)?;
    report.truncated_journal_tail = read.truncated_tail;
    apply_journal_records(&mut catalog, device, &read.records, report.checkpoint_seq, &mut report)?;
    Ok((catalog, report))
}

/// Replay the already-parsed journal records newer than `checkpoint_seq` into a
/// catalog and cross-check every referenced extent against the device scan.
///
/// This is the shared replay core used by ordinary recovery, the degraded diagnosis
/// dry-run (valid prefix only), and the post-repair reconciliation gate.
pub fn apply_journal_records(
    catalog: &mut Catalog,
    device: &mut ZonedDevice,
    records: &[JournalRecord],
    checkpoint_seq: CommitSeq,
    report: &mut RecoveryReport,
) -> Result<()> {
    let mut pending: HashMap<CommitSeq, PendingWrite> = HashMap::new();
    let mut relocation_moves: HashMap<CommitSeq, Vec<(String, Extent, Extent)>> = HashMap::new();
    for record in records {
        if record.seq() <= checkpoint_seq { continue; }
        match record {
            JournalRecord::Prepare { seq, kind, key, version, request_id } => { pending.insert(*seq, PendingWrite { kind: *kind, key: key.clone(), version: *version, request_id: request_id.clone(), extent: None }); }
            JournalRecord::Commit { seq, extent } => {
                let write = pending.get_mut(seq).ok_or_else(|| Error::RecoveryConflict(format!("commit {seq} has no prepare")))?;
                write.extent = Some(extent.clone());
                match write.kind {
                    FrameKind::Data | FrameKind::Relocated => catalog.replay_data(write.key.clone(), write.version, *seq, write.request_id.clone(), extent.clone())?,
                    FrameKind::Tombstone => catalog.replay_delete(write.key.clone(), write.version, *seq, write.request_id.clone(), extent.clone())?,
                }
                pending.remove(seq);
                report.replayed_commits += 1;
            }
            JournalRecord::RelocateBegin { seq, .. } => { relocation_moves.entry(*seq).or_default(); }
            JournalRecord::RelocateMove { seq, key, old_extent, new_extent } => relocation_moves.entry(*seq).or_default().push((key.clone(), old_extent.clone(), new_extent.clone())),
            JournalRecord::RelocateCommit { seq } => {
                let moves = relocation_moves.remove(seq).ok_or_else(|| Error::RecoveryConflict(format!("relocation {seq} has no begin")))?;
                catalog.replay_relocations(*seq, &moves)?;
                report.replayed_relocations += 1;
            }
            JournalRecord::ZoneReset { zone, generation, .. } => {
                let actual = device.report(*zone)?.generation;
                if actual < *generation { return Err(Error::RecoveryConflict(format!("journal records reset generation {generation} for zone {zone}, device reports {actual}"))); }
                if actual == *generation { catalog.forget_zone_after_reset(*zone)?; }
            }
            JournalRecord::Checkpoint { .. } => {}
        }
    }
    report.ignored_prepares = pending.len() + relocation_moves.len();
    validate_catalog_extents(device, catalog, report)?;
    Ok(())
}

fn validate_catalog_extents(device: &mut ZonedDevice, catalog: &Catalog, report: &mut RecoveryReport) -> Result<()> {
    let mut referenced = BTreeMap::new();
    for record in catalog.records() {
        if let Some(extent) = &record.extent { referenced.insert((extent.zone, extent.offset, extent.generation), record.key.clone()); }
    }
    for scan in device.scan_all(true)? {
        for scanned in scan.frames {
            report.device_frames_checked += 1;
            let identity = (scanned.extent.zone, scanned.extent.offset, scanned.extent.generation);
            if let Some(key) = referenced.get(&identity) {
                let current = catalog.lookup(key)?;
                if scanned.frame.key != *key || scanned.frame.version != current.version {
                    return Err(Error::RecoveryConflict(format!("catalog extent for {key} points to frame {} version {}", scanned.frame.key, scanned.frame.version)));
                }
            } else { report.orphan_frames += 1; }
        }
    }
    Ok(())
}

fn encode_extent(extent: &Extent) -> String {
    format!("{}|{}|{}|{}|{:016x}|{}", extent.zone, extent.offset, extent.physical_len, extent.logical_len, extent.checksum, extent.generation)
}

fn decode_extent(fields: &[&str]) -> std::result::Result<Extent, String> {
    if fields.len() != 6 { return Err(format!("extent needs six fields, got {}", fields.len())); }
    Ok(Extent {
        zone: parse_u32(fields[0], "extent zone")?,
        offset: parse_u64(fields[1], "extent offset")?,
        physical_len: parse_u64(fields[2], "extent physical length")?,
        logical_len: parse_u64(fields[3], "extent logical length")?,
        checksum: u64::from_str_radix(fields[4], 16).map_err(|_| "invalid extent checksum")?,
        generation: parse_u64(fields[5], "extent generation")?,
    })
}

fn decode_optional_extent(fields: &[&str]) -> std::result::Result<Option<Extent>, String> {
    if fields.iter().all(|v| *v == "-") { Ok(None) } else { decode_extent(fields).map(Some) }
}

fn decode_utf8(value: &str, field: &str) -> std::result::Result<String, String> {
    String::from_utf8(decode_hex(value)?).map_err(|_| format!("{field} is not UTF-8"))
}

