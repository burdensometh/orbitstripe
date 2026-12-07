use std::fmt::{self, Display, Formatter};
use std::io;
use std::path::PathBuf;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    InvalidGeometry(String),
    InvalidArgument(String),
    InvalidState(String),
    ZoneNotFound(u32),
    ZoneNotWritable {
        zone: u32,
        state: String,
    },
    ZoneFull {
        zone: u32,
        needed: u64,
        remaining: u64,
    },
    OpenZoneLimit {
        limit: u32,
    },
    SequentialWrite {
        zone: u32,
        expected: u64,
        actual: u64,
    },
    SegmentNotFound(String),
    DeletedSegment(String),
    CorruptFrame {
        zone: u32,
        offset: u64,
        reason: String,
    },
    CorruptMetadata {
        path: PathBuf,
        line: usize,
        reason: String,
    },
    UnsupportedFormat {
        kind: String,
        version: u32,
    },
    ChecksumMismatch {
        object: String,
        expected: u64,
        actual: u64,
    },
    RecoveryConflict(String),
    ReclaimUnavailable(String),
    CapacityReserved {
        seq: u64,
        reserved_bytes: u64,
        available_bytes: u64,
    },
    ReservationConflict(String),
    FaultInjected(String),
    ReadOnly(String),
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::InvalidGeometry(msg) => write!(f, "invalid geometry: {msg}"),
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::InvalidState(msg) => write!(f, "invalid state: {msg}"),
            Self::ZoneNotFound(zone) => write!(f, "zone {zone} does not exist"),
            Self::ZoneNotWritable { zone, state } => write!(f, "zone {zone} is not writable in state {state}"),
            Self::ZoneFull { zone, needed, remaining } => write!(f, "zone {zone} is full: need {needed} bytes, have {remaining}"),
            Self::OpenZoneLimit { limit } => write!(f, "maximum open-zone limit {limit} reached"),
            Self::SequentialWrite { zone, expected, actual } => write!(f, "zone {zone} requires append at {expected}, got {actual}"),
            Self::SegmentNotFound(key) => write!(f, "segment {key:?} was not found"),
            Self::DeletedSegment(key) => write!(f, "segment {key:?} is deleted"),
            Self::CorruptFrame { zone, offset, reason } => write!(f, "corrupt frame in zone {zone} at {offset}: {reason}"),
            Self::CorruptMetadata { path, line, reason } => write!(f, "corrupt metadata {} line {line}: {reason}", path.display()),
            Self::UnsupportedFormat { kind, version } => write!(f, "unsupported {kind} format version {version}"),
            Self::ChecksumMismatch { object, expected, actual } => write!(f, "checksum mismatch for {object}: expected {expected:016x}, got {actual:016x}"),
            Self::RecoveryConflict(msg) => write!(f, "recovery conflict: {msg}"),
            Self::ReclaimUnavailable(msg) => write!(f, "no reclaim candidate: {msg}"),
            Self::CapacityReserved { seq, reserved_bytes, available_bytes } => write!(f, "foreground write would consume capacity {reserved_bytes} bytes promised to reclaim transaction {seq}; only {available_bytes} bytes outside the reservation are available"),
            Self::ReservationConflict(msg) => write!(f, "reclaim reservation conflict: {msg}"),
            Self::FaultInjected(name) => write!(f, "fault injected at {name}"),
            Self::ReadOnly(msg) => write!(f, "store is read-only: {msg}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}
