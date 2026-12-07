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

`catalog.chk` begins `ORBIT-CHECKPOINT|2`. It includes geometry, the last committed sequence, mutation epoch, zone accounting, current segment records, and idempotency outcomes. Hex encoding protects arbitrary UTF-8 delimiters without changing identity. The final checksum covers every previous line including newlines.

## Journal tail boundary and degraded reconciliation

Journal lines are newline terminated and each carries its own FNV-1a checksum as the final `|<16 hex>` field. A recovery diagnosis walks the file once and records the **first** damaged region precisely: 1-based line number, byte offset where the region starts (equal to the length of the fully valid prefix), total file length, damage kind (`truncated-line` for a final fragment without newline, `checksum-mismatch`, `malformed-record`, `bad-magic`, `not-utf8`), and the raw bytes from that offset to EOF.

- Damage that reaches EOF is a **tail boundary**. `repair-journal` writes the removed fragment to `journal.damaged-tail` as evidence and truncates `journal.log` at the boundary offset, leaving a file that ends after the last valid line's newline. It never rewrites or reorders valid records.
- Damage before EOF is **not** auto-repairable: truncating at the first bad line would also discard valid records that follow. The diagnosis reports `manual-intervention` and ReadWrite open remains refused.
- After repair (or when the journal is already clean), reconciliation replays the valid records newer than the checkpoint and enforces unique three-way correspondence: every catalog live extent is directly readable and matches the scanned frame's key, version and payload checksum at `(zone, offset, generation)`; no identity has two frames; no zone scan stops at a torn frame; every catalog sequence above the checkpoint has a terminal `commit` or `relocate-commit`; and terminal commit sequences do not conflict. Unreferenced frames (orphans from aborted prepares or superseded versions) are allowed and counted, not treated as ambiguity.
- A store opened `DegradedReadOnly` serves the checksummed checkpoint catalog only and carries the full diagnosis; all mutating entry points are rejected. `Store::open(ReadWrite)` performs strict (non-tolerant) journal recovery and the correspondence gate, so write service returns only when the three authorities correspond uniquely. A corrupted final *commit* line removed by repair leaves its `prepare` as an ignored in-flight record: that request is not resurrected and may be retried with a new request id.

