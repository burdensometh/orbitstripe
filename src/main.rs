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
            println!("mode={:?} commit={} live={} deleted={} damaged={} logical={} physical={} dead={}", status.mode, status.last_commit_seq, status.live_segments, status.deleted_segments, status.damaged_segments, status.logical_bytes, status.physical_bytes, status.dead_bytes);
            for zone in status.zones { println!("zone={} state={} wp={} generation={} resets={}", zone.id, zone.state, zone.write_pointer, zone.generation, zone.reset_count); }
            for damaged in &status.damaged_keys {
                println!("damaged key={} version={} zone={} offset={} reason={}", damaged.key, damaged.version, damaged.zone, damaged.offset, damaged.reason);
            }
        }
        "checkpoint" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; println!("checkpoint={:016x}", store.checkpoint(FaultPoint::None)?); }
        "verify" => {
            let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadOnly)?; let report = store.verify()?;
            println!("ok={} zones={} frames={} live={} damaged_records={} damaged_frames={} orphans={} torn={} errors={} warnings={}", report.ok(), report.zones_scanned, report.frames_scanned, report.live_records_checked, report.damaged_records, report.damaged_frames, report.orphan_frames, report.torn_tails, report.error_count(), report.warning_count());
            for key in &report.damaged_keys { println!("damaged_key={}", key); }
            for issue in &report.issues { println!("{:?} {} zone={:?} key={:?}: {}", issue.severity, issue.code, issue.zone, issue.key, issue.message); }
            if !report.ok() { return Err(orbitstripe::Error::InvalidState("verification reported errors".into())); }
        }
        "reclaim" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; let r = store.reclaim()?; println!("victim={} moved={} logical={} physical={} amp_millis={} generation={}", r.victim, r.segments_moved, r.logical_bytes_moved, r.physical_bytes_written, r.write_amplification_millis, r.reset_generation); }
        "mark-offline" => {
            let root = path_arg(&args, 1)?; let zone: u32 = parse(&args, 2, "zone")?;
            let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            store.mark_zone_offline(zone)?;
            println!("zone={} marked offline; new writes into it are now blocked", zone);
        }
        "takeover" => {
            let root = path_arg(&args, 1)?; let zone: u32 = parse(&args, 2, "zone")?;
            let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let report = store.take_over_offline_zone(zone)?;
            println!("zone={} moved={} damaged={} logical={} physical={} commit={}", report.zone, report.segments_moved, report.segments_damaged, report.logical_bytes_moved, report.physical_bytes_written, report.commit_seq);
            for key in &report.moved_keys { println!("moved key={}", key); }
            for key in &report.damaged_keys { println!("damaged key={}", key); }
            println!("affected={}", report.affected_keys().join(","));
        }
        "quarantine" => {
            let root = path_arg(&args, 1)?; let zone: u32 = parse(&args, 2, "zone")?;
            let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let report = store.quarantine_zone(zone)?;
            println!("zone={} quarantined; moved={} damaged={} commit={}", report.zone, report.segments_moved, report.segments_damaged, report.commit_seq);
            for key in report.affected_keys() { println!("affected key={}", key); }
        }
        "locate" => {
            let root = path_arg(&args, 1)?; let key = string_arg(&args, 2, "key")?;
            let store = Store::open(&root, StoreConfig::default(), OpenMode::ReadOnly)?;
            let extent = store.locate(key)?;
            println!("key={} zone={} offset={} physical_len={} logical_len={} checksum={:016x} generation={}", key, extent.zone, extent.offset, extent.physical_len, extent.logical_len, extent.checksum, extent.generation);
        }
        "damage" => {
            let root = path_arg(&args, 1)?; let key = string_arg(&args, 2, "key")?;
            let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let extent = store.damage_current_frame(key)?;
            println!("damaged key={} frame at zone={} offset={}", key, extent.zone, extent.offset);
        }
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
fn print_help() { println!("OrbitStripe zoned storage simulator\n\n  init ROOT [ZONES CAPACITY BLOCK MAX_OPEN]\n  put ROOT KEY VALUE REQUEST_ID\n  get ROOT KEY\n  delete ROOT KEY REQUEST_ID\n  status ROOT\n  checkpoint ROOT\n  verify ROOT\n  reclaim ROOT\n  workload ROOT FILE\n  fault-put ROOT KEY VALUE REQUEST_ID FAULT\n  mark-offline ROOT ZONE\n  takeover ROOT ZONE\n  quarantine ROOT ZONE\n  locate ROOT KEY\n  damage ROOT KEY"); }

