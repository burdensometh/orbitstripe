# OrbitStripe

OrbitStripe is a dependency-free Rust storage engine that models the rules a host must obey when it writes to a zoned sequential-write device. A store consists of a fixed-size `device.bin`, durable zone reports, a write-ahead journal, and a checksummed catalog checkpoint. Logical keys are stable while their physical extents move across zones during overwrite and reclamation.

The baseline supports five end-to-end flows:

- append and read logical segments, including idempotent request replay and durable tombstones;
- enforce a maximum number of open zones and roll writes at the physical frontier;
- relocate the live extents of a garbage-heavy zone, publish the new map, and reset the victim;
- reopen from checkpoint plus journal, scan the device independently, and compare both authorities;
- quarantine damaged extents, freeze the affected keys while retaining their version facts, and repair only from a replica that proves the same version's exact bytes.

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

## Quarantine and repair

Checksum failures never silently fall back to older bytes. The workflow separates diagnosis, isolation, and proof-gated repair:

- `diagnose ROOT` scans every zone and classifies damage as an isolated bad extent (`scope=key`) or a zone-wide failure (`scope=zone`), and lists any replicas that prove the same key, version, and value bytes via the logical checksum. It never mutates state.
- `quarantine ROOT` freezes each affected key (writes, deletes, and replays are refused) while retaining its version and logical checksum, records the bad extent as durable quarantine evidence, and takes zone-scope failures offline.
- `repair ROOT [KEY]` succeeds only when a healthy frame proves the frozen version's exact bytes; otherwise the key stays frozen and an old version can never take over. The catalog swap and quarantine update commit atomically through `repair-begin`/`repair-commit`, and reopening replays the same outcome.
- `verify ROOT` reports frozen keys, quarantined and repaired extents with stable issue codes, and emits the identical report on reopen for the same on-disk bytes.

`redundant-copy ROOT KEY REQUEST_ID` appends an additional relocation copy of a currently published version without changing the catalog; it models redundant same-version history used as repair evidence.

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

