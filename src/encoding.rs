use crate::error::{Error, Result};
use std::path::Path;

pub fn checksum64(bytes: &[u8]) -> u64 {
    // FNV-1a is intentionally used as an integrity checksum rather than a
    // cryptographic identity.  Keeping it here makes all persisted formats use
    // the same byte definition and keeps offline builds dependency-free.
    let mut hash = 0xcbf29ce484222325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

pub fn checksum_parts(parts: &[&[u8]]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for part in parts {
        for byte in *part {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
    }
    hash
}

pub fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

pub fn decode_hex(value: &str) -> std::result::Result<Vec<u8>, String> {
    if value.len() % 2 != 0 { return Err("hex string has odd length".into()); }
    let mut out = Vec::with_capacity(value.len() / 2);
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let hi = hex_nibble(bytes[index]).ok_or_else(|| format!("invalid hex at byte {index}"))?;
        let lo = hex_nibble(bytes[index + 1]).ok_or_else(|| format!("invalid hex at byte {}", index + 1))?;
        out.push((hi << 4) | lo);
        index += 2;
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

pub fn parse_u32(value: &str, field: &str) -> std::result::Result<u32, String> {
    value.parse::<u32>().map_err(|_| format!("invalid {field}: {value:?}"))
}

pub fn parse_u64(value: &str, field: &str) -> std::result::Result<u64, String> {
    value.parse::<u64>().map_err(|_| format!("invalid {field}: {value:?}"))
}

pub fn metadata_error(path: &Path, line: usize, reason: impl Into<String>) -> Error {
    Error::CorruptMetadata { path: path.to_path_buf(), line, reason: reason.into() }
}

pub fn split_exact<'a>(line: &'a str, delimiter: char, count: usize) -> std::result::Result<Vec<&'a str>, String> {
    let values: Vec<_> = line.split(delimiter).collect();
    if values.len() != count {
        return Err(format!("expected {count} fields, found {}", values.len()));
    }
    Ok(values)
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    let parent = path.parent().ok_or_else(|| Error::InvalidArgument(format!("{} has no parent", path.display())))?;
    fs::create_dir_all(parent)?;
    let file_name = path.file_name().and_then(|v| v.to_str()).unwrap_or("metadata");
    let temporary = parent.join(format!(".{file_name}.new"));
    {
        let mut file = OpenOptions::new().create(true).truncate(true).write(true).open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&temporary, path)?;
    if let Ok(directory) = OpenOptions::new().read(true).open(parent) { let _ = directory.sync_all(); }
    Ok(())
}

