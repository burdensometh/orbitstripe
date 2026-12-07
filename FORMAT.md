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

Reclamation runs as a durable, queryable transaction rather than an all-or-nothing function call. The journal records the lifecycle:

1. `relocate-begin|seq|victim` opens the transaction; the catalog stores a `moving` record but changes no key mapping.
2. Each copied frame is followed by `relocate-move|seq|key|old_extent|new_extent`. During the whole moving phase every reader keeps resolving keys through their old extent, so a partial directory can never be observed.
3. `relocate-commit|seq` is the single durable boundary. Only after it is synced does the catalog validate every old extent and switch the complete key directory to the new extents inside one mutation epoch; the transaction state becomes `committed`.
4. The victim is reset only after no live record references it. `zone-reset` records the new generation and retires the transaction.

A moving transaction may be cancelled with `relocate-abort|seq`. No mapping changes; the already-written relocation frames are classified as reclaimable orphans and wait for their zone to be reset. `relocate-forget|seq` drops the retained aborted transaction while leaving that journal-based classification in place. An aborted sequence is recorded as used (`reclaim-used-seq` in the checkpoint) and is never reallocated, so journal history stays unambiguous across reopen. Reopening reconstructs the transaction from the checkpoint plus a journal pre-pass; a caller can then resume (`relocate-move` records are idempotent per key) or abort, but can never observe a partial new mapping.

## Reclaim checkpoint records

`catalog.chk` may contain:

- `reclaim-txn|seq|victim|state` where state is `moving`, `committed`, or `aborted`;
- one `reclaim-move|key_hex|old_extent|new_extent|seq` per recorded relocation;
- `reclaim-used-seq|seq` for every sequence consumed by an aborted transaction.

Independent verification treats relocation frames of non-committed transactions as `RECLAIMABLE_ORPHAN` warnings: they are not mapping authority and are excluded from zone accounting until their generation is invalidated by a reset.

## Zone metadata

`zones.meta` begins `ORBIT-ZONES|2`, then geometry, one ordered record per zone, and a file checksum. States are `empty`, `open`, `closed`, `full`, and `offline`. `write_pointer` is zone-relative. `generation` starts at one and increases on reset; `reset_count` is diagnostic history.

## Catalog checkpoint

`catalog.chk` begins `ORBIT-CHECKPOINT|2`. It includes geometry, the last committed sequence, mutation epoch, zone accounting, current segment records, idempotency outcomes, and any in-flight or retained reclaim transaction and its consumed sequences. Hex encoding protects arbitrary UTF-8 delimiters without changing identity. The final checksum covers every previous line including newlines.

