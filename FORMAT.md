# OrbitStripe persistence format

All integers in `device.bin` are little-endian. Text metadata is UTF-8, newline terminated, and protected by FNV-1a checksums. The checksums detect corruption; they are not cryptographic identities.

## Device frame v2

Every frame begins at the zone's current write pointer and occupies a multiple of the configured block size. The 64-byte header is:

| Offset | Size | Meaning |
| ---: | ---: | --- |
| 0 | 8 | `ORBITF2\0` |
| 8 | 2 | format version `2` |
| 10 | 1 | kind: data `1`, tombstone `2`, relocation `3` |
| 11 | 1 | reserved |
| 12 | 4 | header length `64` |
| 16 | 8 | aligned physical length |
| 24 | 8 | commit sequence |
| 32 | 8 | logical segment version |
| 40 | 4 | key length |
| 44 | 4 | value length |
| 48 | 4 | request ID length |
| 52 | 8 | payload identity checksum |
| 60 | 4 | checksum of header bytes 0–59 |

Key, value, and request ID follow, then zero padding. A relocation preserves the segment version and bytes but uses the relocation transaction's commit sequence. Recovery chooses versions by `(version, commit sequence)`, not by physical location, so moving an old logical value later on disk cannot make it newer.

## Commit ordering

A foreground write executes:

1. append and sync `prepare` in `journal.log`;
2. append and sync the complete device frame at the reported write pointer;
3. persist the advanced zone report;
4. append and sync `commit` with the exact extent;
5. publish the new catalog record in memory;
6. eventually replace `catalog.chk` and append a checkpoint marker.

A prepare without commit is not readable. A commit after the last checkpoint is replayable. The physical scanner records complete unreferenced frames as orphans and classifies an incomplete final frame separately.

## Relocation ordering

Relocation writes `relocate-begin`, appends copies outside the victim, writes one `relocate-move` per copy, and then writes `relocate-commit`. Only after that durable boundary does the catalog swap all referenced extents as one operation. The victim is reset after no live record references it; `zone-reset` records the new generation. A stale extent can therefore never become valid merely because its byte offset is reused.

## Offline takeover ordering

When the device reports a zone `offline`, the zone can no longer be opened or appended to, so no new write can enter it, but its surviving frames stay readable. Takeover is a separate journaled transaction that never resets the failed zone:

1. `takeover-begin` names the failed zone and a new commit sequence.
2. Each still-readable current frame is copied outside the failed zone as a relocated frame and paired with a `takeover-move`.
3. Each current frame that cannot be read produces a `takeover-damage` record carrying the key, its logical version, the failed extent, and the concrete read failure. The key is reclassified as `damaged` rather than silently dropped.
4. `takeover-commit` is the single durable publish boundary. Only then does the catalog atomically swap relocated extents and mark damaged keys.

A damaged key retains the failed extent only as forensics. The catalog holds no readable extent for it, so an older frame still present on the media can never masquerade as its current value: readers receive an explicit damaged-segment error and the independent scanner lists the same key. A crash before `takeover-commit` leaves the old mapping authoritative; recovery discards the uncommitted transaction and takeover can be retried idempotently. Takeover is journal-only (the zone is never reset), so reopening from checkpoint plus journal reconstructs the identical damaged and relocated key sets.

## Zone metadata

`zones.meta` begins `ORBIT-ZONES|2`, then geometry, one ordered record per zone, and a file checksum. States are `empty`, `open`, `closed`, `full`, and `offline`. An offline zone rejects every append and can never return to `open`; its write pointer and generation are frozen so the surviving frames remain independently scannable. `write_pointer` is zone-relative. `generation` starts at one and increases on reset; `reset_count` is diagnostic history.

## Catalog checkpoint

`catalog.chk` begins `ORBIT-CHECKPOINT|3`. It includes geometry, the last committed sequence, mutation epoch, zone accounting, current segment records, and idempotency outcomes. Hex encoding protects arbitrary UTF-8 delimiters without changing identity. The final checksum covers every previous line including newlines.

Each `segment` line carries an explicit state token: `v` (live, followed by its six-field extent), `d` (deleted, no extent), or `x` (damaged, no extent plus the forensic zone, offset, and hex-encoded failure reason). Each `request` line carries the same state token, so a replayed idempotency outcome cannot turn a damaged or deleted key back into a live one. Version 2 checkpoints have no state or forensics fields; version 3 is the first format that can persist offline-takeover results.

