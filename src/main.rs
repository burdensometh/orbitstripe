use orbitstripe::{DeviceGeometry, OpenMode, Store, StoreConfig};
use orbitstripe::types::FaultPoint;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    match run() { Ok(()) => ExitCode::SUCCESS, Err(err) => { eprintln!("orbitstripe: {err}"); ExitCode::from(1) } }
}

fn run() -> orbitstripe::Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() { print_help(); return Ok(()); }
    let command = &args[0];
    match command.as_str() {
        "init" => {
            let root = path_arg(&args, 1)?;
            let mut config = StoreConfig::default();
            if args.len() > 2 {
                config.geometry = DeviceGeometry {
                    zone_count: parse(&args, 2, "zone count")?, zone_capacity: parse(&args, 3, "zone capacity")?,
                    block_size: parse(&args, 4, "block size")?, max_open_zones: parse(&args, 5, "max open zones")?,
                };
            }
            let store = Store::create(&root, config)?;
            println!("initialized {} with {} zones", root.display(), store.status().zones.len());
        }
        "put" => {
            let root = path_arg(&args, 1)?; let key = string_arg(&args, 2, "key")?; let value = string_arg(&args, 3, "value")?; let request = string_arg(&args, 4, "request id")?;
            let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let receipt = store.put(key, value.as_bytes(), request)?;
            println!("key={} version={} commit={} duplicate={} extent={:?}", receipt.key, receipt.version, receipt.commit_seq, receipt.duplicate, receipt.extent);
        }
        "get" => {
            let root = path_arg(&args, 1)?; let key = string_arg(&args, 2, "key")?;
            let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadOnly)?;
            let value = store.get(key)?; println!("{}", String::from_utf8_lossy(&value));
        }
        "delete" => {
            let root = path_arg(&args, 1)?; let key = string_arg(&args, 2, "key")?; let request = string_arg(&args, 3, "request id")?;
            let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let receipt = store.delete(key, request)?; println!("deleted {} version={} commit={}", receipt.key, receipt.version, receipt.commit_seq);
        }
        "status" => {
            let root = path_arg(&args, 1)?; let store = Store::open(&root, StoreConfig::default(), OpenMode::ReadOnly)?; let status = store.status();
            println!("mode={:?} commit={} live={} deleted={} logical={} physical={} dead={}", status.mode, status.last_commit_seq, status.live_segments, status.deleted_segments, status.logical_bytes, status.physical_bytes, status.dead_bytes);
            for zone in status.zones { println!("zone={} state={} wp={} generation={} resets={}", zone.id, zone.state, zone.write_pointer, zone.generation, zone.reset_count); }
        }
        "checkpoint" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; println!("checkpoint={:016x}", store.checkpoint(FaultPoint::None)?); }
        "verify" => {
            let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadOnly)?; let report = store.verify()?;
            println!("ok={} zones={} frames={} live={} orphans={} torn={} frozen={} quarantined={} repaired={} errors={} warnings={}", report.ok(), report.zones_scanned, report.frames_scanned, report.live_records_checked, report.orphan_frames, report.torn_tails, report.frozen_keys, report.quarantined_extents, report.repaired_extents, report.error_count(), report.warning_count());
            for issue in &report.issues { println!("{:?} {} zone={:?} key={:?}: {}", issue.severity, issue.code, issue.zone, issue.key, issue.message); }
            if !report.ok() { return Err(orbitstripe::Error::InvalidState("verification reported errors".into())); }
        }
        "diagnose" => {
            let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadOnly)?;
            let report = store.diagnose()?;
            for finding in &report.findings {
                let repairable = report.candidates.get(&finding.key).map(|v| !v.is_empty()).unwrap_or(false);
                println!("finding key={} version={} scope={:?} zone={} extent={}:{} repairable={}: {}", finding.key, finding.version, finding.scope, finding.zone, finding.bad_extent.zone, finding.bad_extent.offset, repairable, finding.reason);
            }
            for (zone, reason) in &report.zone_failures { println!("zone-failure zone={zone}: {reason}"); }
            for finding in &report.orphan_corruption { println!("orphan-corruption zone={} offset={}: {}", finding.zone, finding.offset, finding.reason); }
            for key in &report.already_frozen { println!("already-frozen key={key}"); }
            for (key, candidates) in &report.candidates {
                for candidate in candidates { println!("replica key={} version={} extent={}:{} logical={:016x}", key, candidate.version, candidate.replica.zone, candidate.replica.offset, candidate.logical_checksum); }
            }
            if !report.has_live_corruption() { println!("no live corruption"); }
        }
        "quarantine" => {
            let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let report = store.quarantine_corruption()?;
            println!("seq={} frozen={} quarantined_extents={} zones_offline={}", report.seq, report.frozen_keys.join(","), report.quarantined_extents.len(), report.zones_taken_offline.len());
            store.checkpoint(FaultPoint::None)?;
        }
        "repair" => {
            let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let (repaired, unrepaired) = if let Some(key) = args.get(2) {
                let report = store.repair_frozen_key(key)?;
                println!("repaired key={} version={} seq={} old={}:{} new={}:{}", report.key, report.version, report.seq, report.old_extent.zone, report.old_extent.offset, report.replica.zone, report.replica.offset);
                (vec![report], Vec::new())
            } else {
                let (repaired, unrepaired) = store.repair_all_proven()?;
                for report in &repaired { println!("repaired key={} version={} seq={} old={}:{} new={}:{}", report.key, report.version, report.seq, report.old_extent.zone, report.old_extent.offset, report.replica.zone, report.replica.offset); }
                (repaired, unrepaired)
            };
            if !unrepaired.is_empty() { println!("unrepaired (no proven same-version replica): {}", unrepaired.join(",")); }
            if repaired.is_empty() && unrepaired.is_empty() { println!("no frozen keys to repair"); }
            store.checkpoint(FaultPoint::None)?;
        }
        "redundant-copy" => {
            let root = path_arg(&args, 1)?; let key = string_arg(&args, 2, "key")?; let request = string_arg(&args, 3, "request id")?;
            let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let extent = store.append_redundant_copy(key, request)?;
            println!("redundant-copy key={} extent={:?}", key, extent);
        }
        "reclaim" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; let r = store.reclaim()?; println!("victim={} moved={} logical={} physical={} amp_millis={} generation={}", r.victim, r.segments_moved, r.logical_bytes_moved, r.physical_bytes_written, r.write_amplification_millis, r.reset_generation); }
        "workload" => { let root = path_arg(&args, 1)?; let file = path_arg(&args, 2)?; let input = fs::read_to_string(file)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; let r = store.run_workload(&input)?; println!("operations={} puts={} gets={} deletes={} reclaims={} bytes={} elapsed_us={} commit={}", r.operations, r.puts, r.gets, r.deletes, r.reclaims, r.bytes_written, r.elapsed.as_micros(), r.final_commit_seq); }
        "fault-put" => { let root = path_arg(&args, 1)?; let key = string_arg(&args, 2, "key")?; let value = string_arg(&args, 3, "value")?; let request = string_arg(&args, 4, "request id")?; let fault = FaultPoint::parse(string_arg(&args, 5, "fault")?).ok_or_else(|| orbitstripe::Error::InvalidArgument("unknown fault".into()))?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; store.put_with_fault(key, value.as_bytes(), request, fault)?; }
        "help" | "--help" | "-h" => print_help(),
        other => return Err(orbitstripe::Error::InvalidArgument(format!("unknown command {other}"))),
    }
    Ok(())
}

fn path_arg(args: &[String], index: usize) -> orbitstripe::Result<PathBuf> { Ok(PathBuf::from(string_arg(args, index, "path")?)) }
fn string_arg<'a>(args: &'a [String], index: usize, name: &str) -> orbitstripe::Result<&'a str> { args.get(index).map(String::as_str).ok_or_else(|| orbitstripe::Error::InvalidArgument(format!("missing {name}"))) }
fn parse<T: std::str::FromStr>(args: &[String], index: usize, name: &str) -> orbitstripe::Result<T> { string_arg(args, index, name)?.parse().map_err(|_| orbitstripe::Error::InvalidArgument(format!("invalid {name}"))) }
fn print_help() { println!("OrbitStripe zoned storage simulator\n\n  init ROOT [ZONES CAPACITY BLOCK MAX_OPEN]\n  put ROOT KEY VALUE REQUEST_ID\n  get ROOT KEY\n  delete ROOT KEY REQUEST_ID\n  status ROOT\n  checkpoint ROOT\n  verify ROOT\n  diagnose ROOT\n  quarantine ROOT\n  repair ROOT [KEY]\n  redundant-copy ROOT KEY REQUEST_ID\n  reclaim ROOT\n  workload ROOT FILE\n  fault-put ROOT KEY VALUE REQUEST_ID FAULT"); }

