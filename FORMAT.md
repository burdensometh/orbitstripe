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

## Zone metadata

`zones.meta` begins `ORBIT-ZONES|2`, then geometry, one ordered record per zone, and a file checksum. States are `empty`, `open`, `closed`, `full`, and `offline`. `write_pointer` is zone-relative. `generation` starts at one and increases on reset; `reset_count` is diagnostic history.

## Geometry growth

A device may only grow by appending zones at the tail; every existing zone keeps its physical base, generation, and write pointer, and the new zones enter `empty` at generation one. Shrinking the zone count, changing `zone_capacity`, or changing `block_size` is rejected, because each would move or misalign already-written frames.

Growth is crash safe across four durable steps:

1. write and sync `geometry.pending` (`ORBIT-GROWTH|1`, target geometry plus checksum);
2. extend `device.bin` to the new total capacity and sync it;
3. replace `zones.meta` with the new geometry and the preserved existing records plus the appended empty records;
4. remove `geometry.pending`, then checkpoint the catalog at the new geometry.

If the process stops after step 1 or 2, the on-disk zone report still describes the old geometry, so a read-only open serves the old store unchanged (a longer device file is tolerated while the intent exists). Any writable open sees `geometry.pending` and rolls the growth forward before comparing geometries, producing the complete new geometry. If it stops after step 3, the report already carries the new geometry; the leftover intent file is ignored and removed on the next writable open. A checkpoint written before the growth names the smaller geometry; recovery accepts it when the device has only appended zones, and treats shrinking, capacity, or block-size differences as recovery conflicts.

## Catalog checkpoint

`catalog.chk` begins `ORBIT-CHECKPOINT|2`. It includes geometry, the last committed sequence, mutation epoch, zone accounting, current segment records, and idempotency outcomes. Hex encoding protects arbitrary UTF-8 delimiters without changing identity. The final checksum covers every previous line including newlines. A checkpoint whose geometry is smaller than the device is valid when the device grew by appending zones: the checkpoint's segments and usage apply to the existing zones, and appended zones default to empty usage.

