# OrbitStripe

OrbitStripe is a dependency-free Rust storage engine that models the rules a host must obey when it writes to a zoned sequential-write device. A store consists of a fixed-size `device.bin`, durable zone reports, a write-ahead journal, and a checksummed catalog checkpoint. Logical keys are stable while their physical extents move across zones during overwrite and reclamation.

The baseline supports five end-to-end flows:

- append and read logical segments, including idempotent request replay and durable tombstones;
- enforce a maximum number of open zones and roll writes at the physical frontier;
- relocate the live extents of a garbage-heavy zone, publish the new map, and reset the victim;
- reopen from checkpoint plus journal, scan the device independently, and compare both authorities;
- take over an offline zone: block all new writes into it, relocate every still-readable current segment, and quarantine every unreadable segment by key so no stale frame can serve as its current value.

It writes only inside the store directory supplied by the caller. Tests create disposable stores under the operating system's temporary directory. There is no networking, external device discovery, unsafe code, or dependency download.

## Offline zone takeover

When the device reports a zone offline, the zone is frozen: it cannot be opened again and no write can enter it, while its surviving frames remain readable. The takeover flow then runs as one journaled transaction:

1. readable current segments are relocated outside the failed zone with their logical versions and bytes preserved;
2. unreadable current segments are reclassified as **damaged**, keyed by name, with the failed extent kept only as forensics. A damaged key has no readable extent, so an older frame on the media can never impersonate its current value — reads return an explicit damaged-segment error;
3. on `takeover-commit` the catalog swaps all outcomes atomically. A crash before that boundary publishes nothing and the takeover can be retried.

Afterward the catalog (`status`), the zone report, and the independent `verify` scan enumerate the same affected keys with the same conclusion: relocated keys are live at their new extents, damaged keys carry one `DAMAGED_SEGMENT` error each plus a scanner-observed warning on the same frame. A fresh write to a damaged key heals it with a new version. The failed zone is never reset by takeover, so its media stays available for forensics.

```sh
orbitstripe damage ROOT KEY          # diagnostic: corrupt one value byte of KEY's current frame
orbitstripe mark-offline ROOT ZONE   # device reports ZONE offline; writes into it are blocked
orbitstripe takeover ROOT ZONE       # relocate readable, quarantine unreadable, one transaction
orbitstripe quarantine ROOT ZONE     # mark-offline followed immediately by takeover
orbitstripe locate ROOT KEY          # show KEY's current extent
```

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
- `zones.meta` records device-reported state and write pointers. A reset increments the zone generation, invalidating stale extents. An offline zone keeps its pointer and generation so surviving frames stay scannable.
- `journal.log` records prepare/commit, relocation, and offline-takeover boundaries as checksummed lines. A final truncated line can be classified during recovery.
- `catalog.chk` is an atomically replaced snapshot (format version 3) of logical mappings with explicit live/deleted/damaged state, request outcomes, and per-zone accounting.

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

