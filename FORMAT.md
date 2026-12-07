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

## Tombstones are durable facts

A deleted key is not "the absence of a record": older value frames remain on the device, and a scan that only selects the largest version would expose them again. A tombstone at logical version `v` therefore deletes every value whose version is `<= v`, and that verdict is persisted three ways:

- the tombstone frame itself (kind `2`) carries the version, commit sequence, key, and request ID;
- the catalog record for the key keeps the tombstone's extent (`tombstone`) instead of dropping it, and counts it as live bytes so relocation and verification know it must survive;
- the independent rebuild orders `(version, kind)`: a tombstone wins over any value of the same or lower version even when the value sits in a later zone generation, and a value wins only at a strictly higher version.

Consequences:

- reclamation treats a tombstone as part of the live set of its zone. It is relocated before the victim is reset and keeps its tombstone identity; later compaction may fold it away only once no older version for the key exists on the device.
- a zone reset may only be followed by `forget_zone_after_reset` when no value extent *and* no tombstone extent references that zone, so resetting a zone cannot erase a deletion proof.
- recovery replays a relocated tombstone as a deletion and refuses a catalog whose deletion proof points at a non-tombstone frame.
- a new write of a previously deleted key continues at the deletion's version + 1, so it supersedes the tombstone while the older value versions stay deleted.

## Zone metadata

`zones.meta` begins `ORBIT-ZONES|2`, then geometry, one ordered record per zone, and a file checksum. States are `empty`, `open`, `closed`, `full`, and `offline`. `write_pointer` is zone-relative. `generation` starts at one and increases on reset; `reset_count` is diagnostic history.

## Catalog checkpoint

`catalog.chk` begins `ORBIT-CHECKPOINT|2`. It includes geometry, the last committed sequence, mutation epoch, zone accounting, current segment records, and idempotency outcomes. Hex encoding protects arbitrary UTF-8 delimiters without changing identity. The final checksum covers every previous line including newlines.

A `segment` line is `segment|key|version|commit_seq|request_id|value_extent|tombstone_extent|flag`, where each extent is `zone|offset|physical_len|logical_len|checksum|generation` or six `-` fields when absent, and `flag` is `v` (value) or `d` (deleted). A deleted record must carry the tombstone extent so reopen can still relocate or verify its deletion proof; loading a checkpoint whose deleted record lacks one is a conflict rather than a silent loss.

