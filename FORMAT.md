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

## Catalog checkpoint

`catalog.chk` begins `ORBIT-CHECKPOINT|2`. It includes geometry, the last committed sequence, mutation epoch, zone accounting, current segment records, idempotency outcomes, frozen keys, the extent quarantine registry, and zone quarantines. Hex encoding protects arbitrary UTF-8 delimiters without changing identity. The final checksum covers every previous line including newlines.

Segment lines carry a logical checksum (`logical_checksum`) over `(version, key, value bytes)` that is independent of frame kind, commit sequence, and physical placement. It is the sole proof accepted when a repair claims a replica holds the same version's bytes.

## Extent quarantine and repair

A scan distinguishes an isolated bad extent (trusted header, failed payload checksum) from a zone-wide failure (the header itself cannot be trusted, so the zone scan stops at a torn tail). The durable isolation workflow is:

1. `freeze-key` journal record, then the catalog freezes the key while retaining its version facts (version, logical checksum, original commit sequence) and records the bad extent in the quarantine registry. Frozen keys reject every foreground write, including deletes and idempotent replays.
2. Zone-scope failures additionally write `quarantine-zone` and take the zone offline; the zone is excluded from target selection until resolved.
3. Repair writes `repair-begin` naming the exact replica, re-reads it from the device, and only then writes `repair-commit`. The catalog swap and the quarantine `repaired` marking commit as one operation. A begin without a commit changes nothing and is ignored on reopen, like a prepare without a commit.

A replica is accepted only when a healthy frame proves the same key, the exact same version, and equal logical bytes via the logical checksum. An older version can therefore never silently take over a frozen key, and a quarantined extent or zone can never supply proof. The old extent stays in the quarantine registry as durable evidence after the repair. `commit` journal lines also carry the logical checksum so recovery can reconstruct version facts without re-reading frames whose zone generation has moved on.

