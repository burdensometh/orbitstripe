# OrbitStripe

OrbitStripe is a dependency-free Rust storage engine that models the rules a host must obey when it writes to a zoned sequential-write device. A store consists of a fixed-size `device.bin`, durable zone reports, a write-ahead journal, and a checksummed catalog checkpoint. Logical keys are stable while their physical extents move across zones during overwrite and reclamation.

The baseline supports four end-to-end flows:

- append and read logical segments, including idempotent request replay and durable tombstones;
- enforce a maximum number of open zones and roll writes at the physical frontier;
- run reclamation as a queryable, recoverable transaction: relocate the live extents while every key still reads its old extent, switch the whole directory to the new extents in one epoch, and reset the victim only at zero references;
- reopen from checkpoint plus journal, scan the device independently, and compare both authorities.

### Reclaim transactions

Reclamation is no longer a single opaque call. `reclaim-begin` opens a durable transaction (`moving`), `reclaim-continue` copies the remaining live victim frames and is safe to repeat after a crash or reopen, `reclaim-commit` publishes the all-or-nothing mapping switch (`committed`), and `reclaim-reset` erases the victim once zero live records reference it. The state is queryable at any time through `reclaim-status` and the store status, including from a read-only open.

- While `moving` or `committed`, foreground puts and deletes are rejected and every `get` keeps returning the old extent; no partial new mapping is ever visible.
- `reclaim-abort` cancels a moving transaction. Its new frames become explainable, reclaimable orphans; `reclaim-forget` retires the retained record while the frames stay classified from journal history until the zone is reset.
- An aborted transaction's commit sequence is permanently consumed and never reused. Reopening reconstructs the transaction from `catalog.chk` plus a journal pre-pass, so it can be resumed or aborted; `verify` reports its orphan frames as warnings rather than anonymous errors.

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

The phased reclaim commands are `reclaim-begin [VICTIM]`, `reclaim-continue`, `reclaim-commit`, `reclaim-reset`, `reclaim-abort`, `reclaim-forget`, and `reclaim-status`. The one-shot `reclaim` command still runs the whole begin → move → commit → reset sequence over the same transaction machinery.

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

