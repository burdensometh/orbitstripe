# OrbitStripe

OrbitStripe is a dependency-free Rust storage engine that models the rules a host must obey when it writes to a zoned sequential-write device. A store consists of a fixed-size `device.bin`, durable zone reports, a write-ahead journal, and a checksummed catalog checkpoint. Logical keys are stable while their physical extents move across zones during overwrite and reclamation.

The baseline supports four end-to-end flows:

- append and read logical segments, including idempotent request replay and durable tombstones;
- enforce a maximum number of open zones and roll writes at the physical frontier;
- relocate the live extents of a garbage-heavy zone, publish the new map, and reset the victim;
- reopen from checkpoint plus journal, scan the device independently, and compare both authorities.

It writes only inside the store directory supplied by the caller. Tests create disposable stores under the operating system's temporary directory. There is no networking, external device discovery, unsafe code, or dependency download.

## Write leases

A zone's append right can be handed to exactly one holder at a time through an independently managed, renewable write lease. Leases live in their own `leases.meta` file rather than in the zone report, so maintenance can suspend new write permission for a zone (see below) without disturbing the device's durable report.

- `acquire_lease(zone, holder, duration_ms)` issues a token that pins the zone's **generation** and an absolute **deadline**. A zone has at most one current holder: a second acquire on a live lease is a `LeaseConflict`.
- `renew_lease(zone, token, extend_ms)` pushes the deadline out while keeping the same token, holder, and generation.
- `transfer_lease(zone, token, new_holder)` hands the same reservation to a new holder. It keeps the original generation and deadline, issues a fresh token, and the previous holder's late append is rejected with `LeaseTokenMismatch`.
- `cancel_lease(zone, token)` drops the reservation. If the lease itself opened the zone and no frame was consumed, the open-zone slot is released again (the zone is closed); otherwise the slot stays with the already-consumed data.
- `suspend_zone` / `resume_zone` temporarily stop issuing any new write permission during maintenance. An already-issued, unexpired lease keeps its reserved appends; unleased writes are routed away from the suspended zone, and a generation reset makes every old reservation stale.

Expiry is a write-side event only: once a deadline passes, new appends and renewals fail with `LeaseExpired`, while every frame already committed remains readable through the ordinary catalog. Because a lease pins the generation as well as the deadline, a reservation can never "leak" into the next generation after a reset or reclaim — the reserved append is rejected at the device boundary. Restart and transfer reload the exact generation and deadline pair, so a late append from a previous holder is refused rather than silently applied.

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
- `leases.meta` records each zone's current write lease (holder, token, pinned generation, deadline, consumed frames) and the maintenance-suspended set, protected by the same FNV-1a checksum as the other metadata.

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

