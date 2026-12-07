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

## Conditional version commits

`put_if_version` / `delete_if_version` (and the `put_conditional`, `put_cas`, `compare_and_put`, `put_with_expected_version`, `delete_conditional`, `delete_cas` aliases) implement compare-and-version submission for races where two calls to the same key start from the same observed version.

- The caller supplies `expected_version`: the logical version it based the write on. `expected_version = 0` means the key has no record at all. A tombstone still occupies its version, so a key deleted at version `N` reports current version `N` and a conditional write based on the pre-delete version loses.
- The condition is evaluated against the catalog's current version before any journal prepare or device frame is appended. On mismatch the call returns `Error::VersionConflict { key, expected, actual }` and leaves no prepare, frame, commit, request outcome, catalog record, or checkpoint entry for the loser.
- A winning conditional commit assigns exactly `expected_version + 1` (equivalently `catalog.next_version(key)`), so per-key versions stay contiguous across puts and deletes; a stale delete can win its race but can never skip a version.
- Request-id idempotency is checked before the version condition. Repeating the request id of a committed winner returns the original `AppendReceipt` with `duplicate = true`, even if the retry carries a stale `expected_version`. Reusing a request id for a different key or operation is rejected.
- All conditional commits use the unchanged frame v2 and the normal prepare/frame/commit/publish ordering, so a winner is recovered exactly like any other committed transaction.

### Race recovery ordering

Two contenders may leave same-version artifacts on disk (for example an optimistic prepare/frame for a transaction that later loses arbitration). Recovery is driven by the commit log, not by byte offsets or scan order:

1. A prepare without a matching commit is ignored and its complete frame, if any, is an orphan.
2. Journal `Commit` records are replayed in log (arbitration) order. The first durable commit for a given `(key, version)` publishes that logical version.
3. A later commit targeting the same `(key, version)` is classified as a lost same-version contender: it is skipped, its request outcome is not registered, and `RecoveryReport.ignored_race_commits` is incremented. The restored value is therefore the journal-arbitration winner even when the loser's frame sits at the lower physical offset or the scan visits frames in the opposite order.
4. The independent scanner and `verify::rebuild_records` still select candidates by `(version, commit sequence)`; this order-independent rule is what makes a frame relocated or appended out of physical order incapable of changing logical authority.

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

