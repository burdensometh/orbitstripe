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

### Unresolved-write takeover

A fault between the durable device frame (step 2–3) and the journal commit (step 4) leaves a `prepare` line, a complete checksum-valid frame at the zone's write frontier, and no catalog outcome. A retry carrying the same request id must not append another frame: the coordinator locates the unresolved prepare and its frame and adopts it only when the request id, operation kind, key, value digest (FNV-1a of the value bytes), and target `(version, commit sequence)` all match the persisted frame exactly. On a match it appends the single missing `commit` record with the frame's original extent and publishes the catalog outcome once; the retry receipt reports the original extent with `duplicate=true`. Any mismatched coordinate is rejected with an `InvalidState` conflict, and the stranded frame is neither committed nor published under the retry's parameters. A prepare with no readable frame (for example a fault immediately after the prepare) falls back to a normal fresh append at the unchanged write pointer. Because takeover writes no new frame and no duplicate prepare, checkpoint snapshots, journal replay, per-zone accounting, and reclamation each count the adopted frame exactly once.

## Relocation ordering

Relocation writes `relocate-begin`, appends copies outside the victim, writes one `relocate-move` per copy, and then writes `relocate-commit`. Only after that durable boundary does the catalog swap all referenced extents as one operation. The victim is reset after no live record references it; `zone-reset` records the new generation. A stale extent can therefore never become valid merely because its byte offset is reused.

## Zone metadata

`zones.meta` begins `ORBIT-ZONES|2`, then geometry, one ordered record per zone, and a file checksum. States are `empty`, `open`, `closed`, `full`, and `offline`. `write_pointer` is zone-relative. `generation` starts at one and increases on reset; `reset_count` is diagnostic history.

## Catalog checkpoint

`catalog.chk` begins `ORBIT-CHECKPOINT|2`. It includes geometry, the last committed sequence, mutation epoch, zone accounting, current segment records, and idempotency outcomes. Hex encoding protects arbitrary UTF-8 delimiters without changing identity. The final checksum covers every previous line including newlines.

