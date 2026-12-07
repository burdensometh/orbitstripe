//! Explainable read-only degradation for damaged journal tails.
//!
//! The baseline falls back to the last catalog checkpoint when journal recovery
//! fails, but it does not say *where* the log broke, *which* post-checkpoint
//! requests were hidden, or *which* checkpoint keys are still corroborated by the
//! independent device scan.  This module closes that gap:
//!
//! * [`diagnose`] / [`diagnose_open`] classify the exact truncation boundary
//!   (line + byte offset + raw fragment), enumerate every post-checkpoint request
//!   and relocation hidden by the checkpoint-only view, and list the keys that the
//!   checkpoint plus the device frames still support.
//! * Every data write, delete, checkpoint and reclamation stays rejected while the
//!   store is opened as [`OpenMode::DegradedReadOnly`](crate::OpenMode::DegradedReadOnly).
//! * [`repair_journal_tail`] removes only a tail-confined damaged fragment (keeping an
//!   evidence copy), and [`reconcile`] replays the valid prefix and verifies that
//!   device frames, the catalog and commit records correspond uniquely.
//! * [`Store::open`](crate::Store::open) with [`OpenMode::ReadWrite`] runs the same
//!   gate and refuses to open unless every correspondence check passes, so a repaired
//!   log can safely return to read-write while any unresolved ambiguity keeps the
//!   store degraded.

use crate::catalog::Catalog;
use crate::device::{ScanStop, ZonedDevice};
use crate::encoding::{atomic_write, encode_hex};
use crate::error::{Error, Result};
use crate::recovery::{
    apply_journal_records, diagnose_journal, CheckpointStore, JournalDamageKind,
    JournalDiagnosis, JournalRecord, RecoveryReport,
};
use crate::types::{CommitSeq, Extent, FrameKind, ScannedFrame, ZoneId};
use crate::verify::{self, VerifyIssue};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};

const JOURNAL_NAME: &str = "journal.log";
const EVIDENCE_NAME: &str = "journal.damaged-tail";
const FRAGMENT_PREVIEW_LIMIT: usize = 200;
const FRAGMENT_HEX_LIMIT: usize = 512;

// ---------------------------------------------------------------------------
// Public report types
// ---------------------------------------------------------------------------

/// How the damaged journal region should be handled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairAction {
    /// No damage was found.
    Nothing,
    /// The damage is the final journal fragment; truncate at the boundary offset.
    TruncateTail,
    /// The damage is in the middle of the file or otherwise not safely removable
    /// by a tail truncation; an operator must repair/restore the log manually.
    ManualIntervention,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairPlan {
    pub action: RepairAction,
    pub truncate_at: Option<u64>,
    pub line: Option<usize>,
    pub remove_bytes: u64,
    pub reason: String,
}

impl RepairPlan {
    pub fn repairable(&self) -> bool { self.action == RepairAction::TruncateTail }
}

/// The precise truncation/corruption boundary in `journal.log`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TruncationBoundary {
    pub line: usize,
    pub byte_offset: u64,
    pub file_len: u64,
    pub removed_bytes: u64,
    pub kind: JournalDamageKind,
    pub reason: String,
    /// Hex of the damaged fragment (capped for display; `removed_bytes` is exact).
    pub fragment_hex: String,
    /// Lossy UTF-8 preview of the damaged fragment.
    pub fragment_preview: String,
    /// The damaged region reaches EOF, so truncation at `byte_offset` removes it.
    pub final_fragment: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CheckpointStatus {
    pub present: bool,
    pub valid: bool,
    pub seq: CommitSeq,
    pub record_count: usize,
    pub error: Option<String>,
}

/// What a post-checkpoint journal request looked like and how its evidence correlates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestKind {
    DataWrite,
    Delete,
    Relocation,
    ZoneReset,
    CheckpointMarker,
    Unknown,
}

impl RequestKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DataWrite => "put",
            Self::Delete => "delete",
            Self::Relocation => "relocation",
            Self::ZoneReset => "zone-reset",
            Self::CheckpointMarker => "checkpoint",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestVisibility {
    /// A complete prepare+commit pair after the checkpoint; its effect is replayed
    /// by reconciliation but hidden from the checkpoint-only degraded view.
    HiddenCommitted,
    /// A complete relocation transaction (begin + moves + commit) after the checkpoint.
    HiddenRelocation,
    /// A prepare record without a matching commit: an in-flight/aborted write.
    PreparedOnly,
    /// Relocate-begin/move records without relocate-commit.
    RelocationPartial,
    /// A commit record with no preceding prepare (recovery conflict).
    CommitWithoutPrepare,
    /// The unparseable damaged tail fragment itself.
    TailFragment,
    /// A journal record that is informational for the explanation.
    Informational,
}

impl RequestVisibility {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HiddenCommitted => "hidden-committed",
            Self::HiddenRelocation => "hidden-relocation",
            Self::PreparedOnly => "prepared-only",
            Self::RelocationPartial => "relocation-partial",
            Self::CommitWithoutPrepare => "commit-without-prepare",
            Self::TailFragment => "tail-fragment",
            Self::Informational => "informational",
        }
    }
}

/// Whether a journal extent can be uniquely matched to a scanned device frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Correspondence {
    /// No extent to correlate (prepare-only / fragment).
    NotApplicable,
    /// The extent identity resolves to exactly one matching device frame.
    Correlated,
    /// The extent identity is absent from the device scan.
    FrameMissing,
    /// The identity exists but key/version/checksum disagree.
    FrameMismatch,
    /// More than one scanned frame claims the same identity.
    Ambiguous,
    /// The old extent was invalidated by a later relocation/reset in the valid prefix.
    Superseded,
}

impl Correspondence {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotApplicable => "not-applicable",
            Self::Correlated => "correlated",
            Self::FrameMissing => "frame-missing",
            Self::FrameMismatch => "frame-mismatch",
            Self::Ambiguous => "ambiguous",
            Self::Superseded => "superseded-by-relocation",
        }
    }
}

/// One request or transaction after the checkpoint whose effect is not served by the
/// degraded checkpoint catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AffectedRequest {
    pub seq: CommitSeq,
    pub request_id: Option<String>,
    pub key: Option<String>,
    /// Logical keys touched by a relocation (empty for foreground writes).
    pub keys: Vec<String>,
    pub kind: RequestKind,
    pub visibility: RequestVisibility,
    pub committed: bool,
    pub extent: Option<Extent>,
    pub related_extents: Vec<Extent>,
    pub correspondence: Correspondence,
    pub detail: String,
}

/// Trust assessment of a key present in the checkpoint catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyTrust {
    /// Checkpoint record and its device frame match uniquely; no newer journal write
    /// supersedes it.
    VerifiedCurrent,
    /// Checkpoint frame verifies, but a complete post-checkpoint journal transaction
    /// (new version, delete, or relocation) hides a newer state.
    VerifiedSuperseded,
    /// The key is durably deleted in the checkpoint.
    DeletedAtCheckpoint,
    /// The checkpoint mapping cannot be corroborated by the device.
    Unverified,
}

impl KeyTrust {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::VerifiedCurrent => "verified-current",
            Self::VerifiedSuperseded => "verified-superseded",
            Self::DeletedAtCheckpoint => "deleted-at-checkpoint",
            Self::Unverified => "unverified",
        }
    }
    pub fn safe_to_serve(self) -> bool { !matches!(self, Self::Unverified) }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustedKey {
    pub key: String,
    pub version: u64,
    pub commit_seq: CommitSeq,
    pub deleted: bool,
    pub extent: Option<Extent>,
    pub trust: KeyTrust,
    /// Sequence of the post-checkpoint transaction that supersedes this checkpoint state.
    pub hidden_by_seq: Option<CommitSeq>,
    pub note: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockedKey {
    pub key: String,
    pub reason: String,
    pub extent: Option<Extent>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplaySummary {
    pub replayed_commits: usize,
    pub replayed_relocations: usize,
    pub ignored_prepares: usize,
    pub device_frames_checked: usize,
    pub orphan_frames: usize,
}

/// The explainable degraded diagnosis for one store.
#[derive(Clone, Debug)]
pub struct DegradedReport {
    pub root: PathBuf,
    /// True when a degradation condition (boundary, failed dry reconciliation, ...)
    /// was actually observed.
    pub degraded: bool,
    pub headline: String,
    pub boundary: Option<TruncationBoundary>,
    pub checkpoint: CheckpointStatus,
    pub journal_valid_records: usize,
    pub replay: ReplaySummary,
    pub affected_requests: Vec<AffectedRequest>,
    pub trusted_keys: Vec<TrustedKey>,
    pub untrusted_keys: Vec<BlockedKey>,
    /// Conditions that still block a return to read-write *after* the proposed repair.
    pub blockers: Vec<String>,
    pub repair_plan: RepairPlan,
    /// True when truncating the classified tail and replaying the valid prefix yields
    /// a unique three-way correspondence and a clean strict recovery.
    pub ready_after_repair: bool,
}

impl DegradedReport {
    /// Keys the degraded checkpoint view can safely serve (verified or deleted).
    pub fn safe_keys(&self) -> Vec<&str> {
        self.trusted_keys.iter().filter(|k| k.trust.safe_to_serve()).map(|k| k.key.as_str()).collect()
    }

    /// Request IDs of post-checkpoint requests hidden by the checkpoint fallback.
    pub fn affected_request_ids(&self) -> Vec<&str> {
        self.affected_requests.iter().filter_map(|r| r.request_id.as_deref()).collect()
    }

    pub fn boundary_summary(&self) -> String {
        match &self.boundary {
            Some(b) => format!(
                "{} at line {} byte_offset={} (file_len={}, {} damaged byte(s), final_fragment={}): {}",
                b.kind.as_str(), b.line, b.byte_offset, b.file_len, b.removed_bytes, b.final_fragment, b.reason
            ),
            None => "no journal boundary damage".to_string(),
        }
    }

    /// Human-readable, grep-friendly report used by the `degraded` CLI command.
    pub fn render_text(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("OrbitStripe degraded diagnosis for {}\n", self.root.display()));
        out.push_str(&format!("degraded={} ready_after_repair={} repair={}\n", self.degraded, self.ready_after_repair, self.repair_plan.action.as_str()));
        out.push_str(&format!("headline: {}\n", self.headline));
        out.push_str("== truncation boundary ==\n");
        match &self.boundary {
            Some(b) => {
                out.push_str(&format!("code=JOURNAL_BOUNDARY kind={} line={} byte_offset={} file_len={} removed_bytes={} final_fragment={}\n",
                    b.kind.as_str(), b.line, b.byte_offset, b.file_len, b.removed_bytes, b.final_fragment));
                out.push_str(&format!("reason: {}\n", b.reason));
                if !b.fragment_preview.is_empty() {
                    out.push_str(&format!("fragment_preview: {:?}\n", b.fragment_preview));
                }
                out.push_str(&format!("fragment_hex: {}\n", b.fragment_hex));
            }
            None => out.push_str("code=JOURNAL_HEALTHY no damaged boundary\n"),
        }
        out.push_str("== checkpoint ==\n");
        out.push_str(&format!("present={} valid={} seq={} records={}\n", self.checkpoint.present, self.checkpoint.valid, self.checkpoint.seq, self.checkpoint.record_count));
        if let Some(err) = &self.checkpoint.error { out.push_str(&format!("checkpoint_error: {err}\n")); }
        out.push_str(&format!("journal_valid_records={} replayed_commits={} replayed_relocations={} ignored_prepares={} frames_checked={} orphans={}\n",
            self.journal_valid_records, self.replay.replayed_commits, self.replay.replayed_relocations,
            self.replay.ignored_prepares, self.replay.device_frames_checked, self.replay.orphan_frames));
        out.push_str("== affected requests hidden after checkpoint ==\n");
        if self.affected_requests.is_empty() {
            out.push_str("(none)\n");
        } else {
            for req in &self.affected_requests {
                let mut line = format!(
                    "seq={} kind={} visibility={} committed={} correspondence={} request_id={} key={}",
                    req.seq, req.kind.as_str(), req.visibility.as_str(), req.committed, req.correspondence.as_str(),
                    req.request_id.as_deref().unwrap_or("-"), req.key.as_deref().unwrap_or("-"),
                );
                if !req.keys.is_empty() { line.push_str(&format!(" keys=[{}]", req.keys.join(","))); }
                if let Some(e) = &req.extent { line.push_str(&format!(" extent=zone{}:off{}:len{}:gen{}", e.zone, e.offset, e.physical_len, e.generation)); }
                out.push_str(&format!("  - {line}\n    {}\n", req.detail));
            }
        }
        out.push_str("== still-trustworthy keys (checkpoint view) ==\n");
        if self.trusted_keys.is_empty() {
            out.push_str("(none)\n");
        } else {
            for key in &self.trusted_keys {
                let extent = key.extent.as_ref().map(|e| format!("zone{}:off{}:gen{}", e.zone, e.offset, e.generation)).unwrap_or_else(|| "-".into());
                out.push_str(&format!(
                    "  - {} v{} commit={} trust={} extent={} hidden_by_seq={} | {}\n",
                    key.key, key.version, key.commit_seq, key.trust.as_str(), extent,
                    key.hidden_by_seq.map(|s| s.to_string()).unwrap_or_else(|| "-".into()), key.note
                ));
            }
        }
        out.push_str("== untrusted/blocked keys ==\n");
        if self.untrusted_keys.is_empty() {
            out.push_str("(none)\n");
        } else {
            for key in &self.untrusted_keys {
                out.push_str(&format!("  - {}: {}\n", key.key, key.reason));
            }
        }
        out.push_str("== blockers to read-write ==\n");
        if self.blockers.is_empty() {
            out.push_str("(none); reconciliation unique correspondence holds for the repairable prefix\n");
        } else {
            for blocker in &self.blockers { out.push_str(&format!("  - {blocker}\n")); }
        }
        out.push_str("== repair plan ==\n");
        out.push_str(&format!("action={} reason={}\n", self.repair_plan.action.as_str(), self.repair_plan.reason));
        if let Some(offset) = self.repair_plan.truncate_at {
            out.push_str(&format!("repair: orbitstripe repair-journal {} (truncate journal.log at byte {offset}, evidence saved as {EVIDENCE_NAME})\n", self.root.display()));
        }
        out
    }

    /// Minimal hand-rolled JSON rendering (the crate has no third-party dependencies).
    pub fn render_json(&self) -> String {
        let mut j = String::new();
        j.push_str("{");
        j.push_str(&format!("\"root\":\"{}\",", json_escape(&self.root.display().to_string())));
        j.push_str(&format!("\"degraded\":{},", self.degraded));
        j.push_str(&format!("\"ready_after_repair\":{},", self.ready_after_repair));
        j.push_str(&format!("\"headline\":\"{}\",", json_escape(&self.headline)));
        match &self.boundary {
            Some(b) => j.push_str(&format!(
                "\"boundary\":{{\"line\":{},\"byte_offset\":{},\"file_len\":{},\"removed_bytes\":{},\"kind\":\"{}\",\"reason\":\"{}\",\"fragment_hex\":\"{}\",\"final_fragment\":{}}}," ,
                b.line, b.byte_offset, b.file_len, b.removed_bytes, b.kind.as_str(), json_escape(&b.reason), b.fragment_hex, b.final_fragment
            )),
            None => j.push_str("\"boundary\":null,"),
        }
        j.push_str(&format!("\"checkpoint\":{{\"present\":{},\"valid\":{},\"seq\":{},\"record_count\":{}}},",
            self.checkpoint.present, self.checkpoint.valid, self.checkpoint.seq, self.checkpoint.record_count));
        j.push_str(&format!("\"journal_valid_records\":{},", self.journal_valid_records));
        j.push_str("\"affected_requests\":[");
        for (i, req) in self.affected_requests.iter().enumerate() {
            if i > 0 { j.push(','); }
            j.push_str(&format!(
                "{{\"seq\":{},\"request_id\":{},\"key\":{},\"kind\":\"{}\",\"visibility\":\"{}\",\"committed\":{},\"correspondence\":\"{}\",\"detail\":\"{}\"}}",
                req.seq,
                req.request_id.as_ref().map(|v| format!("\"{}\"", json_escape(v))).unwrap_or_else(|| "null".into()),
                req.key.as_ref().map(|v| format!("\"{}\"", json_escape(v))).unwrap_or_else(|| "null".into()),
                req.kind.as_str(), req.visibility.as_str(), req.committed, req.correspondence.as_str(), json_escape(&req.detail)
            ));
        }
        j.push_str("],\"trusted_keys\":[");
        for (i, key) in self.trusted_keys.iter().enumerate() {
            if i > 0 { j.push(','); }
            j.push_str(&format!(
                "{{\"key\":\"{}\",\"version\":{},\"commit_seq\":{},\"deleted\":{},\"trust\":\"{}\",\"hidden_by_seq\":{},\"note\":\"{}\"}}",
                json_escape(&key.key), key.version, key.commit_seq, key.deleted, key.trust.as_str(),
                key.hidden_by_seq.map(|s| s.to_string()).unwrap_or_else(|| "null".into()), json_escape(&key.note)
            ));
        }
        j.push_str("],\"untrusted_keys\":[");
        for (i, key) in self.untrusted_keys.iter().enumerate() {
            if i > 0 { j.push(','); }
            j.push_str(&format!("{{\"key\":\"{}\",\"reason\":\"{}\"}}", json_escape(&key.key), json_escape(&key.reason)));
        }
        j.push_str("],\"blockers\":[");
        for (i, b) in self.blockers.iter().enumerate() {
            if i > 0 { j.push(','); }
            j.push_str(&format!("\"{}\"", json_escape(b)));
        }
        j.push_str(&format!("],\"repair_plan\":{{\"action\":\"{}\",\"truncate_at\":{},\"line\":{}}}",
            self.repair_plan.action.as_str(),
            self.repair_plan.truncate_at.map(|v| v.to_string()).unwrap_or_else(|| "null".into()),
            self.repair_plan.line.map(|v| v.to_string()).unwrap_or_else(|| "null".into())
        ));
        j.push_str("}");
        j
    }
}

impl RepairAction {
    pub fn as_str(self) -> &'static str {
        match self { Self::Nothing => "nothing", Self::TruncateTail => "truncate-tail", Self::ManualIntervention => "manual-intervention" }
    }
}

fn json_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Outcome of an explicit journal-tail repair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairOutcome {
    pub applied: bool,
    pub truncated_at: u64,
    pub removed_bytes: u64,
    pub boundary_line: usize,
    pub evidence_path: PathBuf,
}

/// Result of a strict post-repair (or read-only) reconciliation.
#[derive(Clone, Debug)]
pub struct ReconciliationReport {
    pub root: PathBuf,
    pub repair: Option<RepairOutcome>,
    pub boundary: Option<TruncationBoundary>,
    pub checkpoint_seq: CommitSeq,
    pub replay: ReplaySummary,
    pub frames_scanned: usize,
    pub orphan_frames: usize,
    /// Full independent verifier output issues (diagnostic; accounting warnings from
    /// legitimate aborted orphans do not by themselves block the gate).
    pub verify_issues: Vec<VerifyIssue>,
    /// The authoritative three-way correspondence blockers. Empty ⇒ ReadWrite is safe.
    pub blockers: Vec<String>,
    pub ready_for_read_write: bool,
}

impl ReconciliationReport {
    pub fn render_text(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("OrbitStripe reconciliation for {}\n", self.root.display()));
        if let Some(repair) = &self.repair {
            if repair.applied {
                out.push_str(&format!("repair applied: truncated journal.log at byte {} (line {}, removed {} bytes); evidence at {}\n",
                    repair.truncated_at, repair.boundary_line, repair.removed_bytes, repair.evidence_path.display()));
            } else {
                out.push_str("repair: no tail truncation was needed\n");
            }
        }
        match &self.boundary {
            Some(b) => out.push_str(&format!("boundary still present: {} line {} offset {}: {}\n", b.kind.as_str(), b.line, b.byte_offset, b.reason)),
            None => out.push_str("journal boundary: clean\n"),
        }
        out.push_str(&format!("checkpoint_seq={} replayed_commits={} replayed_relocations={} ignored_prepares={} frames_scanned={} orphans={}\n",
            self.checkpoint_seq, self.replay.replayed_commits, self.replay.replayed_relocations,
            self.replay.ignored_prepares, self.frames_scanned, self.orphan_frames));
        out.push_str(&format!("verify issues: {} (errors={}, warnings={})\n", self.verify_issues.len(),
            self.verify_issues.iter().filter(|i| i.severity == crate::verify::IssueSeverity::Error).count(),
            self.verify_issues.iter().filter(|i| i.severity == crate::verify::IssueSeverity::Warning).count()));
        for issue in &self.verify_issues {
            out.push_str(&format!("  verify {:?} {} zone={:?} key={:?}: {}\n", issue.severity, issue.code, issue.zone, issue.key, issue.message));
        }
        if self.blockers.is_empty() {
            out.push_str("correspondence: device frames <-> catalog <-> commit records are uniquely consistent\n");
            out.push_str("RESULT=READY_FOR_READ_WRITE\n");
        } else {
            out.push_str("correspondence blockers (store must stay degraded):\n");
            for blocker in &self.blockers { out.push_str(&format!("  - {blocker}\n")); }
            out.push_str("RESULT=STAY_DEGRADED\n");
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

/// Run the explainable diagnosis for a store without opening a serving `Store`.
pub fn diagnose(root: &Path) -> Result<DegradedReport> {
    Ok(diagnose_open(root)?.0)
}

/// Build the diagnosis together with the checkpoint-backed catalog used by a
/// [`crate::Store` opened in [`OpenMode::DegradedReadOnly`](crate::OpenMode::DegradedReadOnly).
pub(crate) fn diagnose_open(root: &Path) -> Result<(DegradedReport, Catalog)> {
    let mut device = ZonedDevice::open(root, true)?;
    let geometry = device.geometry();

    let checkpoint_store = CheckpointStore::new(root);
    let mut checkpoint_status = CheckpointStatus::default();
    let checkpoint_catalog = match checkpoint_store.load(geometry) {
        Ok(Some(snapshot)) => {
            checkpoint_status.present = true;
            checkpoint_status.valid = true;
            checkpoint_status.seq = snapshot.last_commit_seq;
            checkpoint_status.record_count = snapshot.records.len();
            Catalog::from_snapshot(snapshot, geometry.zone_count)?
        }
        Ok(None) => {
            checkpoint_status.present = false;
            checkpoint_status.valid = true;
            Catalog::new(geometry.zone_count)
        }
        Err(error) => {
            checkpoint_status.present = checkpoint_store.exists();
            checkpoint_status.valid = false;
            checkpoint_status.error = Some(error.to_string());
            Catalog::new(geometry.zone_count)
        }
    };
    let checkpoint_seq = checkpoint_status.seq;

    let diagnosis = diagnose_journal(&root.join(JOURNAL_NAME))?;

    // Independent device scan: identity index plus torn-frontier observations.
    let scans = device.scan_all(true)?;
    let mut frame_index: HashMap<(ZoneId, u64, u64), ScannedFrame> = HashMap::new();
    let mut duplicate_identities: BTreeSet<(ZoneId, u64, u64)> = BTreeSet::new();
    let mut torn_zones: Vec<(ZoneId, u64, String)> = Vec::new();
    for scan in &scans {
        if let ScanStop::TornTail { offset, reason } = &scan.stop {
            torn_zones.push((scan.zone, *offset, reason.clone()));
        }
        for scanned in &scan.frames {
            let identity = (scanned.extent.zone, scanned.extent.offset, scanned.extent.generation);
            if frame_index.insert(identity, scanned.clone()).is_some() {
                duplicate_identities.insert(identity);
            }
        }
    }

    // Dry-run reconciliation of the valid prefix on top of the checkpoint catalog.
    // This is exactly the state a repaired journal would replay into ReadWrite.
    let mut dry_catalog = checkpoint_catalog.clone();
    let mut dry_report = RecoveryReport::default();
    dry_report.checkpoint_loaded = checkpoint_status.present;
    dry_report.checkpoint_seq = checkpoint_seq;
    let dry_replay = apply_journal_records(
        &mut dry_catalog, &mut device, &diagnosis.records, checkpoint_seq, &mut dry_report,
    );
    let mut dry_blockers = match &dry_replay {
        Ok(()) => correspondence_blockers(&mut device, &dry_catalog, Some(&diagnosis), checkpoint_seq),
        Err(error) => vec![format!("replaying the valid journal prefix failed: {error}")],
    };
    for identity in &duplicate_identities {
        dry_blockers.push(format!(
            "device frames share identity zone={} offset={} generation={} (ambiguous correspondence)",
            identity.0, identity.1, identity.2
        ));
    }
    for (zone, offset, reason) in &torn_zones {
        dry_blockers.push(format!("zone {zone} device frame stream has a torn boundary at offset {offset}: {reason}"));
    }

    let boundary = diagnosis.boundary.as_ref().map(|boundary| TruncationBoundary {
        line: boundary.line,
        byte_offset: boundary.byte_offset,
        file_len: diagnosis.file_len,
        removed_bytes: diagnosis.file_len.saturating_sub(boundary.byte_offset),
        kind: boundary.kind,
        reason: boundary.reason.clone(),
        fragment_hex: encode_hex(&diagnosis.tail_bytes.iter().take(FRAGMENT_HEX_LIMIT).copied().collect::<Vec<_>>()),
        fragment_preview: String::from_utf8_lossy(
            &diagnosis.tail_bytes.iter().take(FRAGMENT_PREVIEW_LIMIT).copied().collect::<Vec<_>>(),
        )
        .replace('\r', "\\r").replace('\n', "\\n"),
        final_fragment: boundary.reaches_eof,
    });

    let repair_plan = match &diagnosis.boundary {
        Some(boundary) if boundary.reaches_eof => RepairPlan {
            action: RepairAction::TruncateTail,
            truncate_at: Some(boundary.byte_offset),
            line: Some(boundary.line),
            remove_bytes: diagnosis.file_len.saturating_sub(boundary.byte_offset),
            reason: "damage is confined to the final journal fragment; truncating at the boundary removes exactly the damaged bytes while preserving every valid record".into(),
        },
        Some(boundary) => RepairPlan {
            action: RepairAction::ManualIntervention,
            truncate_at: Some(boundary.byte_offset),
            line: Some(boundary.line),
            remove_bytes: diagnosis.file_len.saturating_sub(boundary.byte_offset),
            reason: "damage is not at end-of-file; tail truncation would also discard valid records that follow, so the journal must be restored or repaired manually".into(),
        },
        None => RepairPlan {
            action: RepairAction::Nothing,
            truncate_at: None,
            line: None,
            remove_bytes: 0,
            reason: "the journal parses completely with valid checksums".into(),
        },
    };

    let relocation_groups = collect_relocations(&diagnosis.records);
    let affected_requests = build_affected_requests(
        &diagnosis, checkpoint_seq, &frame_index, &relocation_groups,
    );
    let (trusted_keys, untrusted_keys) = build_key_trust(
        &checkpoint_catalog, &dry_catalog, &frame_index, &device, checkpoint_seq,
    );

    let mut blockers = dry_blockers.clone();
    if !checkpoint_status.valid {
        blockers.push(format!(
            "catalog checkpoint is unreadable ({}); the checkpoint-only view is empty and ReadWrite open will refuse until catalog.chk is restored",
            checkpoint_status.error.clone().unwrap_or_else(|| "unknown error".into())
        ));
    }
    if repair_plan.action == RepairAction::ManualIntervention {
        blockers.push(repair_plan.reason.clone());
    }
    let ready_after_repair = blockers.is_empty() && repair_plan.action != RepairAction::ManualIntervention;

    let degraded = boundary.is_some() || !blockers.is_empty() || !checkpoint_status.valid;
    let headline = match (&boundary, ready_after_repair) {
        (Some(b), true) => format!(
            "journal tail damaged at line {} ({} bytes hidden after the checkpoint at seq {}); {} post-checkpoint request(s) hidden; tail repair + reconcile restores ReadWrite",
            b.line, diagnosis.file_len.saturating_sub(b.byte_offset), checkpoint_seq,
            affected_requests.iter().filter(|r| r.visibility != RequestVisibility::TailFragment).count()
        ),
        (Some(b), false) => format!(
            "journal tail damaged at line {} and correspondence is not uniquely recoverable; store must remain degraded until the listed blockers are resolved ({})",
            b.line, blockers.join("; ")
        ),
        (None, true) => "journal and authorities are consistent; store may be opened ReadWrite".into(),
        (None, false) => format!("authority correspondence has blockers: {}", blockers.join("; ")),
    };

    let report = DegradedReport {
        root: root.to_path_buf(),
        degraded,
        headline,
        boundary,
        checkpoint: checkpoint_status,
        journal_valid_records: diagnosis.records.len(),
        replay: ReplaySummary {
            replayed_commits: dry_report.replayed_commits,
            replayed_relocations: dry_report.replayed_relocations,
            ignored_prepares: dry_report.ignored_prepares,
            device_frames_checked: dry_report.device_frames_checked,
            orphan_frames: dry_report.orphan_frames,
        },
        affected_requests,
        trusted_keys,
        untrusted_keys,
        blockers,
        repair_plan,
        ready_after_repair,
    };
    Ok((report, checkpoint_catalog))
}

/// Remove a tail-confined damaged journal fragment.  The removed bytes are saved to
/// `journal.damaged-tail` as evidence before the file is truncated.
pub fn repair_journal_tail(root: &Path) -> Result<RepairOutcome> {
    let report = diagnose(root)?;
    match report.repair_plan.action {
        RepairAction::Nothing => Ok(RepairOutcome {
            applied: false, truncated_at: 0, removed_bytes: 0, boundary_line: 0,
            evidence_path: root.join(EVIDENCE_NAME),
        }),
        RepairAction::ManualIntervention => Err(Error::RecoveryConflict(format!(
            "refusing automatic journal repair: {}", report.repair_plan.reason
        ))),
        RepairAction::TruncateTail => {
            let offset = report.repair_plan.truncate_at.unwrap_or(0);
            let line = report.repair_plan.line.unwrap_or(0);
            let journal_path = root.join(JOURNAL_NAME);
            let bytes = fs::read(&journal_path)?;
            if offset > bytes.len() as u64 {
                return Err(Error::InvalidState(format!(
                    "boundary offset {offset} is beyond journal length {}", bytes.len()
                )));
            }
            let fragment = bytes[offset as usize..].to_vec();
            let evidence_path = root.join(EVIDENCE_NAME);
            atomic_write(&evidence_path, &fragment)?;
            let file = OpenOptions::new().write(true).open(&journal_path)?;
            file.set_len(offset)?;
            file.sync_all()?;
            if let Ok(directory) = OpenOptions::new().read(true).open(root) {
                let _ = directory.sync_all();
            }
            Ok(RepairOutcome {
                applied: true,
                truncated_at: offset,
                removed_bytes: fragment.len() as u64,
                boundary_line: line,
                evidence_path,
            })
        }
    }
}

/// Reconcile the three authorities.  When `apply_repair` is true a tail-confined
/// boundary is truncated first.  The returned report states unambiguously whether a
/// ReadWrite open is safe.
pub fn reconcile(root: &Path, apply_repair: bool) -> Result<ReconciliationReport> {
    let repair = if apply_repair { Some(repair_journal_tail(root)?) } else { None };
    let mut device = ZonedDevice::open(root, true)?;
    let geometry = device.geometry();

    let mut checkpoint_seq = 0u64;
    let mut checkpoint_valid = true;
    let mut checkpoint_error = None;
    let checkpoint_catalog = match CheckpointStore::new(root).load(geometry) {
        Ok(Some(snapshot)) => {
            checkpoint_seq = snapshot.last_commit_seq;
            Catalog::from_snapshot(snapshot, geometry.zone_count)?
        }
        Ok(None) => Catalog::new(geometry.zone_count),
        Err(error) => {
            checkpoint_valid = false;
            checkpoint_error = Some(error.to_string());
            Catalog::new(geometry.zone_count)
        }
    };

    let diagnosis = diagnose_journal(&root.join(JOURNAL_NAME))?;
    let mut catalog = checkpoint_catalog;
    let mut replay_report = RecoveryReport::default();
    replay_report.checkpoint_seq = checkpoint_seq;
    let replay = apply_journal_records(&mut catalog, &mut device, &diagnosis.records, checkpoint_seq, &mut replay_report);

    let mut blockers = Vec::new();
    if !checkpoint_valid {
        blockers.push(format!(
            "catalog.chk failed its checksum/format validation ({}); restore a valid checkpoint before ReadWrite",
            checkpoint_error.unwrap_or_else(|| "unknown error".into())
        ));
    }
    if let Some(boundary) = &diagnosis.boundary {
        blockers.push(format!(
            "journal boundary at line {} byte offset {} ({}): {}",
            boundary.line, boundary.byte_offset, boundary.kind.as_str(), boundary.reason
        ));
    }
    if let Err(error) = replay {
        blockers.push(format!("journal replay/validation failed: {error}"));
    } else {
        blockers.extend(correspondence_blockers(&mut device, &catalog, Some(&diagnosis), checkpoint_seq));
    }

    let verify_report = verify::verify(&mut device, &catalog).ok();
    let issues = verify_report.as_ref().map(|r| r.issues.clone()).unwrap_or_default();
    let frames_scanned = verify_report.as_ref().map(|r| r.frames_scanned).unwrap_or(replay_report.device_frames_checked as usize);
    let orphan_frames = verify_report.as_ref().map(|r| r.orphan_frames).unwrap_or(replay_report.orphan_frames as usize);

    let boundary = diagnosis.boundary.as_ref().map(|b| TruncationBoundary {
        line: b.line,
        byte_offset: b.byte_offset,
        file_len: diagnosis.file_len,
        removed_bytes: diagnosis.file_len.saturating_sub(b.byte_offset),
        kind: b.kind,
        reason: b.reason.clone(),
        fragment_hex: encode_hex(&diagnosis.tail_bytes.iter().take(FRAGMENT_HEX_LIMIT).copied().collect::<Vec<_>>()),
        fragment_preview: String::from_utf8_lossy(&diagnosis.tail_bytes.iter().take(FRAGMENT_PREVIEW_LIMIT).copied().collect::<Vec<_>>()).to_string(),
        final_fragment: b.reaches_eof,
    });

    Ok(ReconciliationReport {
        root: root.to_path_buf(),
        repair,
        boundary,
        checkpoint_seq,
        replay: ReplaySummary {
            replayed_commits: replay_report.replayed_commits,
            replayed_relocations: replay_report.replayed_relocations,
            ignored_prepares: replay_report.ignored_prepares,
            device_frames_checked: replay_report.device_frames_checked,
            orphan_frames: replay_report.orphan_frames,
        },
        frames_scanned,
        orphan_frames,
        verify_issues: issues,
        blockers: blockers.clone(),
        ready_for_read_write: blockers.is_empty(),
    })
}

// ---------------------------------------------------------------------------
// Three-way correspondence gate
// ---------------------------------------------------------------------------

/// Verify that every committed catalog mapping is backed by exactly one readable
/// device frame and that every replayed catalog sequence has a terminal journal
/// commit.  Unreferenced frames (orphans from aborted attempts or old versions) are
/// allowed; ambiguity or a broken link is not.
pub(crate) fn correspondence_blockers(
    device: &mut ZonedDevice,
    catalog: &Catalog,
    diagnosis: Option<&JournalDiagnosis>,
    checkpoint_seq: CommitSeq,
) -> Vec<String> {
    let mut blockers = Vec::new();
    if let Err(error) = catalog.validate() {
        blockers.push(format!("catalog self-validation failed: {error}"));
    }

    // Independent scan gives the unique identity index and detects torn frame streams.
    let scans = match device.scan_all(true) {
        Ok(scans) => scans,
        Err(error) => {
            blockers.push(format!("device scan failed: {error}"));
            return blockers;
        }
    };
    let mut identity_index: HashMap<(ZoneId, u64, u64), &ScannedFrame> = HashMap::new();
    for scan in &scans {
        if let ScanStop::TornTail { offset, reason } = &scan.stop {
            blockers.push(format!("zone {} frame stream is torn at offset {offset}: {reason}", scan.zone));
        }
        for scanned in &scan.frames {
            let identity = (scanned.extent.zone, scanned.extent.offset, scanned.extent.generation);
            if identity_index.insert(identity, scanned).is_some() {
                blockers.push(format!("duplicate device frame identity zone={} offset={} generation={}", identity.0, identity.1, identity.2));
            }
        }
    }

    // Every live catalog extent must be directly readable and match identity bytes.
    for record in catalog.records() {
        let Some(extent) = &record.extent else { continue; };
        if let Err(error) = extent.validate(&device.geometry()) {
            blockers.push(format!("key {:?} extent {}:{}:{} invalid: {error}", record.key, extent.zone, extent.offset, extent.generation));
            continue;
        }
        match device.report(extent.zone) {
            Ok(report) if report.state.may_read() => {}
            Ok(report) => blockers.push(format!("key {:?} references zone {} in state {}", record.key, extent.zone, report.state.as_str())),
            Err(error) => blockers.push(format!("key {:?} references unknown zone {}: {error}", record.key, extent.zone)),
        }
        match device.read_frame(extent) {
            Ok(frame) => {
                if frame.key != record.key {
                    blockers.push(format!(
                        "key {:?} catalog points at zone {}:{}:{} whose frame key is {:?}",
                        record.key, extent.zone, extent.offset, extent.generation, frame.key
                    ));
                }
                if frame.version != record.version {
                    blockers.push(format!(
                        "key {:?} catalog version {} does not match frame version {} at zone {}:{}",
                        record.key, record.version, frame.version, extent.zone, extent.offset
                    ));
                }
            }
            Err(error) => blockers.push(format!(
                "key {:?} live extent zone {}:{}:{} is not uniquely readable: {error}",
                record.key, extent.zone, extent.offset, extent.generation
            )),
        }
        if let Some(scanned) = identity_index.get(&(extent.zone, extent.offset, extent.generation)) {
            if scanned.frame.key != record.key || scanned.frame.version != record.version {
                blockers.push(format!(
                    "key {:?} has an ambiguous device-frame correspondence at zone {}:{}:{}",
                    record.key, extent.zone, extent.offset, extent.generation
                ));
            }
        } else {
            blockers.push(format!(
                "key {:?} catalog extent zone {}:{}:{} missing from independent device scan",
                record.key, extent.zone, extent.offset, extent.generation
            ));
        }
    }

    // Commit-record uniqueness and catalog-sequence coverage.
    if let Some(diagnosis) = diagnosis {
        let mut commit_extents: BTreeMap<CommitSeq, Vec<Extent>> = BTreeMap::new();
        let mut relocate_commits: BTreeSet<CommitSeq> = BTreeSet::new();
        for record in &diagnosis.records {
            match record {
                JournalRecord::Commit { seq, extent } => commit_extents.entry(*seq).or_default().push(extent.clone()),
                JournalRecord::RelocateCommit { seq } => { relocate_commits.insert(*seq); }
                _ => {}
            }
        }
        for (seq, extents) in &commit_extents {
            if extents.len() > 1 && extents.iter().any(|e| e != &extents[0]) {
                blockers.push(format!("journal has {n} conflicting commit records for sequence {seq}", n = extents.len()));
            }
        }
        for record in catalog.records() {
            if record.commit_seq <= checkpoint_seq { continue; }
            let terminal = commit_extents.contains_key(&record.commit_seq) || relocate_commits.contains(&record.commit_seq);
            if !terminal {
                blockers.push(format!(
                    "key {:?} catalog sequence {} has no terminal journal commit/relocate-commit record",
                    record.key, record.commit_seq
                ));
            }
        }
    }
    blockers.sort();
    blockers.dedup();
    blockers
}

/// Gate used by [`crate::Store::open`] for `OpenMode::ReadWrite`.
pub(crate) fn read_write_gate(
    root: &Path,
    device: &mut ZonedDevice,
    catalog: &Catalog,
    recovery: &RecoveryReport,
) -> Result<Vec<String>> {
    let diagnosis = diagnose_journal(&root.join(JOURNAL_NAME))?;
    if let Some(boundary) = &diagnosis.boundary {
        return Ok(vec![format!(
            "journal tail is damaged at line {} byte offset {} ({}): {}",
            boundary.line, boundary.byte_offset, boundary.kind.as_str(), boundary.reason
        )]);
    }
    Ok(correspondence_blockers(device, catalog, Some(&diagnosis), recovery.checkpoint_seq))
}

// ---------------------------------------------------------------------------
// Affected-request and key-trust analysis
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct PrepareParts {
    kind: FrameKind,
    key: String,
    version: u64,
    request_id: String,
}

#[derive(Default)]
struct ForegroundAcc {
    prepares: Vec<PrepareParts>,
    commits: Vec<Extent>,
}

#[derive(Default)]
struct RelocationGroup {
    victim: Option<ZoneId>,
    moves: Vec<(String, Extent, Extent)>,
    committed: bool,
    reset: Option<(ZoneId, u64)>,
}

fn collect_relocations(records: &[JournalRecord]) -> BTreeMap<CommitSeq, RelocationGroup> {
    let mut groups: BTreeMap<CommitSeq, RelocationGroup> = BTreeMap::new();
    for record in records {
        match record {
            JournalRecord::RelocateBegin { seq, victim } => groups.entry(*seq).or_default().victim = Some(*victim),
            JournalRecord::RelocateMove { seq, key, old_extent, new_extent } => {
                groups.entry(*seq).or_default().moves.push((key.clone(), old_extent.clone(), new_extent.clone()));
            }
            JournalRecord::RelocateCommit { seq } => groups.entry(*seq).or_default().committed = true,
            JournalRecord::ZoneReset { seq, zone, generation } => {
                groups.entry(*seq).or_default().reset = Some((*zone, *generation));
            }
            _ => {}
        }
    }
    groups
}

fn correlate_extent(
    extent: &Extent,
    frame_index: &HashMap<(ZoneId, u64, u64), ScannedFrame>,
    relocation_groups: &BTreeMap<CommitSeq, RelocationGroup>,
    expected_checksum: Option<u64>,
    expected_key: Option<&str>,
) -> Correspondence {
    let identity = (extent.zone, extent.offset, extent.generation);
    if let Some(scanned) = frame_index.get(&identity) {
        if let Some(expected) = expected_checksum {
            if scanned.extent.checksum != expected { return Correspondence::FrameMismatch; }
        }
        if let Some(key) = expected_key {
            if scanned.frame.key != key { return Correspondence::FrameMismatch; }
        }
        return Correspondence::Correlated;
    }
    let superseded = relocation_groups.values().any(|group| {
        group.moves.iter().any(|(_, old, _)| old == extent)
            || group.reset.map(|(zone, _)| zone == extent.zone && extent.generation == 1).unwrap_or(false)
    });
    if superseded { Correspondence::Superseded } else { Correspondence::FrameMissing }
}

fn best_effort_tail_fields(bytes: &[u8]) -> (Option<CommitSeq>, Option<String>, Option<String>, RequestKind) {
    let text = String::from_utf8_lossy(bytes);
    let head = text.lines().next().unwrap_or("");
    let fields: Vec<&str> = head.split('|').collect();
    let op = fields.first().copied().unwrap_or("");
    let seq = fields.get(1).and_then(|value| value.parse::<CommitSeq>().ok());
    match op {
        "prepare" => {
            let kind = fields.get(2).and_then(|v| v.parse::<u8>().ok()).and_then(FrameKind::from_byte);
            let key = fields.get(4).and_then(|hex| decode_hex_lenient(hex)).and_then(|b| String::from_utf8(b).ok());
            let request = fields.get(5).and_then(|hex| decode_hex_lenient(hex)).and_then(|b| String::from_utf8(b).ok());
            let kind = match kind {
                Some(FrameKind::Tombstone) => RequestKind::Delete,
                Some(_) => RequestKind::DataWrite,
                None => RequestKind::Unknown,
            };
            (seq, key, request, kind)
        }
        "commit" => (seq, None, None, RequestKind::DataWrite),
        "relocate-begin" => (seq, None, None, RequestKind::Relocation),
        "relocate-move" | "relocate-commit" => (seq, None, None, RequestKind::Relocation),
        "zone-reset" => (seq, None, None, RequestKind::ZoneReset),
        "checkpoint" => (seq, None, None, RequestKind::CheckpointMarker),
        _ => (seq, None, None, RequestKind::Unknown),
    }
}

fn decode_hex_lenient(value: &str) -> Option<Vec<u8>> {
    if value.len() % 2 != 0 { return None; }
    let mut out = Vec::with_capacity(value.len() / 2);
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let hi = hex_nibble(bytes[index])?;
        let lo = hex_nibble(bytes[index + 1])?;
        out.push((hi << 4) | lo);
        index += 2;
    }
    Some(out)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_affected_requests(
    diagnosis: &JournalDiagnosis,
    checkpoint_seq: CommitSeq,
    frame_index: &HashMap<(ZoneId, u64, u64), ScannedFrame>,
    relocation_groups: &BTreeMap<CommitSeq, RelocationGroup>,
) -> Vec<AffectedRequest> {
    let mut requests = Vec::new();

    // 1. The damaged tail fragment itself.
    if let Some(boundary) = &diagnosis.boundary {
        let (seq, key, request_id, kind) = best_effort_tail_fields(&diagnosis.tail_bytes);
        requests.push(AffectedRequest {
            seq: seq.unwrap_or(boundary.line as u64),
            request_id,
            key,
            keys: Vec::new(),
            kind,
            visibility: RequestVisibility::TailFragment,
            committed: false,
            extent: None,
            related_extents: Vec::new(),
            correspondence: Correspondence::NotApplicable,
            detail: format!(
                "damaged journal region at line {} byte offset {}: {}; the fragment is {} byte(s) and is excluded from replay: {}",
                boundary.line, boundary.byte_offset, boundary.kind.as_str(),
                diagnosis.file_len.saturating_sub(boundary.byte_offset), boundary.reason
            ),
        });
    }

    // 2. Foreground prepare/commit pairs, paired per caller request.
    let mut foreground: BTreeMap<CommitSeq, ForegroundAcc> = BTreeMap::new();
    for record in &diagnosis.records {
        match record {
            JournalRecord::Prepare { seq, kind, key, version, request_id } => {
                foreground.entry(*seq).or_default().prepares.push(PrepareParts {
                    kind: *kind, key: key.clone(), version: *version, request_id: request_id.clone(),
                });
            }
            JournalRecord::Commit { seq, extent } => {
                foreground.entry(*seq).or_default().commits.push(extent.clone());
            }
            _ => {}
        }
    }

    let mut consumed_commits: BTreeSet<(CommitSeq, usize)> = BTreeSet::new();
    for (seq, acc) in &foreground {
        if *seq <= checkpoint_seq { continue; }
        // Pair each prepare (each caller request) with a commit, preferring the commit
        // whose on-disk frame carries the same request id (retry sequences reuse a seq).
        for prepare in &acc.prepares {
            let mut paired: Option<(usize, Extent)> = None;
            for (index, extent) in acc.commits.iter().enumerate() {
                if consumed_commits.contains(&(*seq, index)) { continue; }
                let identity = (extent.zone, extent.offset, extent.generation);
                let frame_request = frame_index.get(&identity).map(|f| f.frame.request_id.as_str());
                if frame_request == Some(prepare.request_id.as_str()) || acc.commits.len() == 1 {
                    paired = Some((index, extent.clone()));
                    break;
                }
            }
            match paired {
                Some((index, extent)) => {
                    consumed_commits.insert((*seq, index));
                    let identity = (extent.zone, extent.offset, extent.generation);
                    let scanned = frame_index.get(&identity);
                    let correspondence = correlate_extent(
                        &extent, frame_index, relocation_groups, Some(extent.checksum), Some(&prepare.key),
                    );
                    let (request_id, key) = match scanned {
                        Some(sf) => (Some(sf.frame.request_id.clone()), Some(sf.frame.key.clone())),
                        None => (Some(prepare.request_id.clone()), Some(prepare.key.clone())),
                    };
                    let kind = match prepare.kind {
                        FrameKind::Tombstone => RequestKind::Delete,
                        _ => RequestKind::DataWrite,
                    };
                    requests.push(AffectedRequest {
                        seq: *seq,
                        request_id,
                        key,
                        keys: Vec::new(),
                        kind,
                        visibility: RequestVisibility::HiddenCommitted,
                        committed: true,
                        extent: Some(extent.clone()),
                        related_extents: Vec::new(),
                        correspondence,
                        detail: format!(
                            "request {:?} (key {:?} v{}) has a durable prepare+commit at seq {seq} and is newer than checkpoint seq {checkpoint_seq}; the checkpoint-only degraded catalog hides it. Commit extent zone {}:{} physical {} gen {}",
                            prepare.request_id, prepare.key, prepare.version, extent.zone, extent.offset, extent.physical_len, extent.generation
                        ),
                    });
                }
                None => {
                    // Prepare without a paired commit: look for a complete device frame
                    // carrying this exact request (crash after device sync, before commit).
                    let orphan = frame_index.values().find(|sf| {
                        sf.frame.commit_seq == *seq && sf.frame.request_id == prepare.request_id
                    });
                    let correspondence = orphan.map(|_| Correspondence::Correlated).unwrap_or(Correspondence::NotApplicable);
                    requests.push(AffectedRequest {
                        seq: *seq,
                        request_id: Some(prepare.request_id.clone()),
                        key: Some(prepare.key.clone()),
                        keys: Vec::new(),
                        kind: match prepare.kind { FrameKind::Tombstone => RequestKind::Delete, _ => RequestKind::DataWrite },
                        visibility: RequestVisibility::PreparedOnly,
                        committed: false,
                        extent: orphan.map(|sf| sf.extent.clone()),
                        related_extents: Vec::new(),
                        correspondence,
                        detail: if orphan.is_some() {
                            format!("request {:?} prepared at seq {seq} and its device frame is present, but no journal commit was durable; per the commit contract it is not readable and replay ignores it", prepare.request_id)
                        } else {
                            format!("request {:?} has only a journal prepare at seq {seq}; no commit and no matching device frame; the write never became visible", prepare.request_id)
                        },
                    });
                }
            }
        }
        // Commits never paired with any prepare.
        for (index, extent) in acc.commits.iter().enumerate() {
            if consumed_commits.contains(&(*seq, index)) { continue; }
            consumed_commits.insert((*seq, index));
            let correspondence = correlate_extent(&extent, frame_index, relocation_groups, Some(extent.checksum), None);
            let scanned = frame_index.get(&(extent.zone, extent.offset, extent.generation));
            requests.push(AffectedRequest {
                seq: *seq,
                request_id: scanned.map(|sf| sf.frame.request_id.clone()),
                key: scanned.map(|sf| sf.frame.key.clone()),
                keys: Vec::new(),
                kind: RequestKind::DataWrite,
                visibility: RequestVisibility::CommitWithoutPrepare,
                committed: true,
                extent: Some(extent.clone()),
                related_extents: Vec::new(),
                correspondence,
                detail: format!("journal commit at seq {seq} (zone {}:{}) has no prepare record; strict replay rejects this", extent.zone, extent.offset),
            });
        }
    }

    // 3. Relocation transactions.
    for (seq, group) in relocation_groups {
        if *seq <= checkpoint_seq { continue; }
        let mut new_extents = Vec::new();
        let mut keys = Vec::new();
        let mut statuses = Vec::new();
        for (key, _old, new) in &group.moves {
            keys.push(key.clone());
            new_extents.push(new.clone());
            statuses.push(correlate_extent(new, frame_index, relocation_groups, Some(new.checksum), Some(key)));
        }
        let correspondence = if statuses.is_empty() {
            Correspondence::NotApplicable
        } else if statuses.iter().any(|s| matches!(s, Correspondence::FrameMissing | Correspondence::FrameMismatch | Correspondence::Ambiguous)) {
            statuses.into_iter().find(|s| !matches!(s, Correspondence::Correlated | Correspondence::Superseded)).unwrap_or(Correspondence::FrameMissing)
        } else {
            Correspondence::Correlated
        };
        let visibility = if group.committed { RequestVisibility::HiddenRelocation } else { RequestVisibility::RelocationPartial };
        let victim = group.victim.map(|v| format!("zone {v}")).unwrap_or_else(|| "unknown zone".into());
        let reset_note = group.reset.map(|(z, g)| format!("; victim zone {z} reset to generation {g}")).unwrap_or_default();
        requests.push(AffectedRequest {
            seq: *seq,
            request_id: Some(format!("relocate:{seq}")),
            key: None,
            keys,
            kind: RequestKind::Relocation,
            visibility,
            committed: group.committed,
            extent: None,
            related_extents: new_extents,
            correspondence,
            detail: format!(
                "relocation transaction seq {seq} on victim {victim}: {} move(s), commit={}, reset={}{}; the checkpoint catalog still references the pre-relocation extents",
                group.moves.len(), group.committed, group.reset.is_some(), reset_note
            ),
        });
    }

    requests.sort_by_key(|r| (r.seq, match r.visibility {
        RequestVisibility::TailFragment => 0,
        RequestVisibility::PreparedOnly | RequestVisibility::RelocationPartial => 1,
        RequestVisibility::HiddenCommitted | RequestVisibility::HiddenRelocation => 2,
        RequestVisibility::CommitWithoutPrepare => 3,
        RequestVisibility::Informational => 4,
    }));
    requests
}

fn build_key_trust(
    checkpoint_catalog: &Catalog,
    dry_catalog: &Catalog,
    frame_index: &HashMap<(ZoneId, u64, u64), ScannedFrame>,
    device: &ZonedDevice,
    checkpoint_seq: CommitSeq,
) -> (Vec<TrustedKey>, Vec<BlockedKey>) {
    let mut trusted = Vec::new();
    let mut untrusted = Vec::new();
    for record in checkpoint_catalog.records() {
        let key = record.key.clone();
        if record.is_deleted() {
            let superseded = dry_catalog.lookup_any(&key);
            let hidden_by_seq = superseded.filter(|r| !r.is_deleted() && r.commit_seq > record.commit_seq).map(|r| r.commit_seq);
            trusted.push(TrustedKey {
                key, version: record.version, commit_seq: record.commit_seq, deleted: true, extent: None,
                trust: KeyTrust::DeletedAtCheckpoint, hidden_by_seq,
                note: if hidden_by_seq.is_some() {
                    "checkpoint records this key as deleted; a post-checkpoint journal write recreates it (hidden)".into()
                } else {
                    "durable tombstone in the checksummed checkpoint".into()
                },
            });
            continue;
        }
        let extent = record.extent.clone().unwrap();
        let identity = (extent.zone, extent.offset, extent.generation);
        let zone_state: Option<crate::types::ZoneState> = device.report(extent.zone).ok().map(|report| report.state);
        let scanned = frame_index.get(&identity);
        let frame_ok = scanned
            .filter(|sf| sf.frame.key == record.key && sf.frame.version == record.version && sf.extent.checksum == extent.checksum)
            .is_some();
        let zone_readable = zone_state.map(|state| state.may_read()).unwrap_or(false);
        if !frame_ok || !zone_readable {
            let reason = if !zone_readable {
                format!("checkpoint extent zone {}:{}:{} is in zone state {:?} and cannot be read", extent.zone, extent.offset, extent.generation, zone_state)
            } else {
                format!("checkpoint extent zone {}:{}:{} (key {key} v{}) has no matching verified device frame; it may have been invalidated by a hidden reset/relocation or corrupted", extent.zone, extent.offset, extent.generation, record.version)
            };
            untrusted.push(BlockedKey { key, reason, extent: Some(extent) });
            continue;
        }
        let dry = dry_catalog.lookup_any(&key);
        let superseded = dry.map(|r| {
            r.version != record.version || r.extent != record.extent || r.is_deleted() != record.is_deleted()
                || r.commit_seq > checkpoint_seq
        }).unwrap_or(false);
        let hidden_by_seq = dry.filter(|_| superseded).map(|r| r.commit_seq);
        let (trust, note) = if superseded {
            let why = match dry {
                Some(r) if r.is_deleted() => format!("a hidden delete at seq {} supersedes checkpoint v{}", r.commit_seq, record.version),
                Some(r) if r.extent != record.extent && r.version == record.version =>
                    format!("a hidden relocation at seq {} moved the extent (version preserved)", r.commit_seq),
                Some(r) => format!("a hidden committed write at seq {} produced v{}", r.commit_seq, r.version),
                None => "the reconciled prefix no longer contains this key".into(),
            };
            (KeyTrust::VerifiedSuperseded, why)
        } else {
            (KeyTrust::VerifiedCurrent, "checkpoint record and device frame match uniquely".into())
        };
        trusted.push(TrustedKey {
            key, version: record.version, commit_seq: record.commit_seq, deleted: false, extent: Some(extent),
            trust, hidden_by_seq, note,
        });
    }
    trusted.sort_by(|a, b| a.key.cmp(&b.key));
    untrusted.sort_by(|a, b| a.key.cmp(&b.key));
    (trusted, untrusted)
}
