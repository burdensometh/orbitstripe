# OrbitStripe

OrbitStripe is a dependency-free Rust storage engine that models the rules a host must obey when it writes to a zoned sequential-write device. A store consists of a fixed-size `device.bin`, durable zone reports, a write-ahead journal, and a checksummed catalog checkpoint. Logical keys are stable while their physical extents move across zones during overwrite and reclamation.

The baseline supports four end-to-end flows:

- append and read logical segments, including idempotent request replay and durable tombstones;
- enforce a maximum number of open zones and roll writes at the physical frontier;
- relocate the live extents of a garbage-heavy zone, publish the new map, and reset the victim;
- reopen from checkpoint plus journal, scan the device independently, and compare both authorities.

Reclamation carries a verifiable space guarantee. Before a reclaim writes anything it plans the full move set and simulates destination placement under the open-zone limit; the resulting per-zone capacity holdout is persisted as a `reclaim-reserve` journal record and enforced by the foreground allocator, so ordinary writes cannot consume capacity promised to the current reclaim. The reservation is released exactly once — on commit, on failure (partial copies are reconciled as orphan garbage), or via an explicit cancel — and reopen recovers unfinished reservations and restores the sequence high-water mark. The library exposes the lease flow directly:

```rust
let lease = store.begin_reclaim_zone(victim)?;   // plan + durable reserve
// foreground puts here may use other capacity but never the held bytes
store.put("other", b"value", "req-1")?;
let report = store.complete_reclaim(lease)?;     // move, commit, reset
// or: store.cancel_reclaim(lease)?;             // safely return the holdout
```

`StoreStatus.reserved_bytes` and `Store::active_reservation()` expose the outstanding promise; `RecoveryReport.unfinished_reservations` and `aborted_reclaim_seqs` expose recovery state. `tests/space_guarantee.rs` verifies holdout blocking, cancel return, lease/foreground interleaving, fault-and-reopen cleanliness, the open-zone quota, up-front planning failure, and a near-full overwrite loop that keeps advancing without losing current values.

It writes only inside the store directory supplied by the caller. Tests create disposable stores under the operating system's temporary directory. There is no networking, external device discovery, unsafe code, or dependency download.

## Build and test

```sh
cargo build --offline
cargo test --offline
```

The project has no third-party crates. `cargo test --offline` exercises product entry points, crash boundaries, write-pointer behavior, reclamation, reopening, and the independent scanner.

## Quick start

```sh
cargo run --offline -- init /tmp/orbit-demo 8 1048576 512 2
cargo run --offline -- put /tmp/orbit-demo tenant/a hello request-1
cargo run --offline -- get /tmp/orbit-demo tenant/a
cargo run --offline -- status /tmp/orbit-demo
cargo run --offline -- verify /tmp/orbit-demo
```

`put` and `delete` require a caller-supplied request ID. Repeating an already committed request returns the original extent without consuming more device space. Reusing it for a different operation is rejected.

## Persistent files

See [FORMAT.md](FORMAT.md) for byte and commit contracts. In short:

- `device.bin` is divided into fixed zones; each frame is block aligned and carries its logical identity, version, commit sequence, request ID, and checksum.
- `zones.meta` records device-reported state and write pointers. A reset increments the zone generation, invalidating stale extents.
- `journal.log` records prepare/commit and relocation boundaries as checksummed lines. A final truncated line can be classified during recovery.
- `catalog.chk` is an atomically replaced snapshot of logical mappings, request outcomes, and per-zone accounting.

## Fault controls

The library exposes named `FaultPoint` values and the binary exposes `fault-put`. They model controlled interruption after a journal prepare, after a partial frame header, after device sync, around journal commit, during checkpoint, and across relocation/reset boundaries. A fault returns an error immediately; it never hides a partial outcome. These hooks are normal diagnostic controls, not author-only probes.

## Workloads

`workload ROOT FILE` accepts deterministic lines:

```text
put alpha first req-1
get alpha
put alpha second req-2
delete alpha req-3
checkpoint
```

The command reports operation counts, input bytes, elapsed microseconds, and the final commit sequence. Correctness remains independently checkable with `verify` and direct reads; timing alone is never treated as success.

