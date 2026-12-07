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
            if let Some(reclaim) = &status.reclaim { println!("reclaim seq={} victim={} state={} moves={} orphan_frames={} orphan_bytes={}", reclaim.seq, reclaim.victim, reclaim.state.as_str(), reclaim.moves_recorded, reclaim.orphan_frames, reclaim.orphan_bytes); }
            for zone in status.zones { println!("zone={} state={} wp={} generation={} resets={}", zone.id, zone.state, zone.write_pointer, zone.generation, zone.reset_count); }
        }
        "checkpoint" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; println!("checkpoint={:016x}", store.checkpoint(FaultPoint::None)?); }
        "verify" => {
            let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadOnly)?; let report = store.verify()?;
            println!("ok={} zones={} frames={} live={} orphans={} reclaim_orphans={} torn={} errors={} warnings={}", report.ok(), report.zones_scanned, report.frames_scanned, report.live_records_checked, report.orphan_frames, report.reclaim_orphan_frames, report.torn_tails, report.error_count(), report.warning_count());
            for issue in &report.issues { println!("{:?} {} zone={:?} key={:?}: {}", issue.severity, issue.code, issue.zone, issue.key, issue.message); }
            if !report.ok() { return Err(orbitstripe::Error::InvalidState("verification reported errors".into())); }
        }
        "reclaim" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; let r = store.reclaim()?; println!("victim={} moved={} logical={} physical={} amp_millis={} generation={}", r.victim, r.segments_moved, r.logical_bytes_moved, r.physical_bytes_written, r.write_amplification_millis, r.reset_generation); }
        "reclaim-begin" => {
            let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?;
            let status = match args.get(2) {
                Some(zone) => { let victim = zone.parse().map_err(|_| orbitstripe::Error::InvalidArgument("invalid victim zone".into()))?; store.reclaim_begin_zone(victim)? }
                None => store.reclaim_begin()?,
            };
            print_reclaim_status(&status);
        }
        "reclaim-continue" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; let status = store.reclaim_continue(FaultPoint::None)?; print_reclaim_status(&status); }
        "reclaim-commit" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; let status = store.reclaim_commit(FaultPoint::None)?; print_reclaim_status(&status); }
        "reclaim-reset" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; let r = store.reclaim_finish_reset(FaultPoint::None)?; println!("victim={} seq={} moved={} generation={}", r.victim, r.seq, r.segments_moved, r.reset_generation); }
        "reclaim-abort" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; let r = store.reclaim_abort()?; println!("aborted seq={} victim={} orphan_frames={} orphan_bytes={}", r.seq, r.victim, r.orphan_frames, r.orphan_bytes); }
        "reclaim-forget" => { let root = path_arg(&args, 1)?; let mut store = Store::open(&root, StoreConfig::default(), OpenMode::ReadWrite)?; store.reclaim_forget()?; println!("reclaim transaction forgotten"); }
        "reclaim-status" => {
            let root = path_arg(&args, 1)?; let store = Store::open(&root, StoreConfig::default(), OpenMode::ReadOnly)?;
            match store.reclaim_transaction() {
                Some(status) => print_reclaim_status(&status),
                None => println!("no reclaim transaction"),
            }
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
fn print_reclaim_status(status: &orbitstripe::ReclaimTxnStatus) {
    println!("reclaim seq={} victim={} state={} moves={} orphan_frames={} orphan_bytes={}",
        status.seq, status.victim, status.state.as_str(), status.moves_recorded, status.orphan_frames, status.orphan_bytes);
}
fn print_help() { println!("OrbitStripe zoned storage simulator\n\n  init ROOT [ZONES CAPACITY BLOCK MAX_OPEN]\n  put ROOT KEY VALUE REQUEST_ID\n  get ROOT KEY\n  delete ROOT KEY REQUEST_ID\n  status ROOT\n  checkpoint ROOT\n  verify ROOT\n  reclaim ROOT\n  reclaim-begin ROOT [VICTIM]\n  reclaim-continue ROOT\n  reclaim-commit ROOT\n  reclaim-reset ROOT\n  reclaim-abort ROOT\n  reclaim-forget ROOT\n  reclaim-status ROOT\n  workload ROOT FILE\n  fault-put ROOT KEY VALUE REQUEST_ID FAULT"); }

