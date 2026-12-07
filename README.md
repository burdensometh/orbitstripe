# OrbitStripe

OrbitStripe is a dependency-free Rust storage engine that models the rules a host must obey when it writes to a zoned sequential-write device. A store consists of a fixed-size `device.bin`, durable zone reports, a write-ahead journal, and a checksummed catalog checkpoint. Logical keys are stable while their physical extents move across zones during overwrite and reclamation.

The baseline supports four end-to-end flows:

- append and read logical segments, including idempotent request replay and durable tombstones;
- enforce a maximum number of open zones and roll writes at the physical frontier;
- relocate the live extents of a garbage-heavy zone, publish the new map, and reset the victim;
- reopen from checkpoint plus journal, scan the device independently, and compare both authorities.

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

## Explainable degraded recovery

A damaged journal tail (a torn final line or a bad record checksum) used to fall back to the checkpoint with only a vague error. OrbitStripe now provides an explicit, explainable read-only degradation:

```sh
# Diagnose without modifying anything. Exit 0 with the report; add --json for tools.
# `--check` exits non-zero while a boundary or correspondence blocker keeps ReadWrite closed.
cargo run --offline -- degraded /tmp/orbit-demo [--json] [--check]

# Remove only the classified tail fragment (an evidence copy is kept as
# journal.damaged-tail), then replay the valid prefix and check the three authorities.
cargo run --offline -- repair-journal /tmp/orbit-demo

# Read-only re-reconciliation (add --repair to truncate a tail boundary first).
cargo run --offline -- reconcile /tmp/orbit-demo [--repair]
```

The `degraded` report lists:

- **the truncation boundary** — journal line, byte offset, file length, damaged byte count, damage kind (`truncated-line`, `checksum-mismatch`, `malformed-record`, …), the raw fragment hex/preview, and whether it is a tail-confined fragment that a truncation can remove;
- **affected requests** — every post-checkpoint prepare/commit, caller request, and relocation transaction hidden by the checkpoint-only view, with its sequence, request id, key, commit state, extent, and whether its extent correlates with an independent device frame (`correlated`, `frame-missing`, `frame-mismatch`, `superseded-by-relocation`, …);
- **still-trustworthy keys** — each checkpoint key with its trust level (`verified-current`, `verified-superseded` when a hidden newer write/relocation exists, `deleted-at-checkpoint`), plus keys whose checkpoint extent cannot be corroborated and why.

While a store is opened as `OpenMode::DegradedReadOnly` every `put`, `delete`, `checkpoint`, `reclaim`, `reclaim_zone`, and zone-offline operation is rejected with `Error::ReadOnly`; reads are served from the verified checkpoint snapshot only. A `Store::open(..., OpenMode::ReadWrite)` runs strict journal recovery plus the same three-way correspondence gate and refuses to open whenever the journal has a boundary or device frames, the catalog, and commit records cannot be matched uniquely (missing/ambiguous frame, checksum/version mismatch, torn device frontier, commit without prepare, conflicting duplicate commits, or an unreadable checkpoint). Mid-file journal damage is never auto-truncated (it would discard valid records after the boundary) and stays `manual-intervention`.

After `repair-journal` + `reconcile` report `RESULT=READY_FOR_READ_WRITE`, reopening with `OpenMode::ReadWrite` replays the preserved valid prefix — including post-checkpoint commits — and write service resumes. Library entry points: `orbitstripe::degraded::diagnose`, `repair_journal_tail`, and `reconcile`; `Store::degraded_report()` returns the report for a `DegradedReadOnly` store.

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

