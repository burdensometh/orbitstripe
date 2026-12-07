# OrbitStripe

OrbitStripe is a dependency-free Rust storage engine that models the rules a host must obey when it writes to a zoned sequential-write device. A store consists of a fixed-size `device.bin`, durable zone reports, a write-ahead journal, and a checksummed catalog checkpoint. Logical keys are stable while their physical extents move across zones during overwrite and reclamation.

The baseline supports four end-to-end flows:

- append and read logical segments, including idempotent request replay and durable tombstones;
- enforce a maximum number of open zones and roll writes at the physical frontier;
- relocate the live extents of a garbage-heavy zone, publish the new map, and reset the victim;
- reopen from checkpoint plus journal, scan the device independently, and compare both authorities;
- grow an existing store by appending zones at the tail while keeping old keys, generations, and write pointers readable.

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

## Capacity growth

`grow ROOT ZONES` appends zones to the device tail. Existing zones keep their base offsets, generations, write pointers, and live extents; the appended zones are reportable as `empty`. The same contract applies when a writable `Store::open` is given a wider geometry, so "grow the file, reopen" brings the old data online in place. Only appending zones is accepted: shrinking the zone count, changing `zone_capacity`, or changing `block_size` is rejected. Checkpoints and journal records written under the old numbering remain valid; see [FORMAT.md](FORMAT.md) for the crash-safe staging and the interrupted-growth rule.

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

