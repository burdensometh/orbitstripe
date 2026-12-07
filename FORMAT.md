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

Relocation first plans the move set: every live frame of the victim is read, each relocated frame is sized, and target placement is simulated under the same open-zone rules as foreground writes. A feasible plan is required before any relocation record or copy is written, so a victim with no reachable destination fails cleanly instead of leaving a half-started transaction.

The transaction then writes `reclaim-reserve|seq|victim|required_bytes|holdout` (the holdout is a comma-separated `zone:bytes` list, `-` when empty), followed by `relocate-begin`, appends copies outside the victim, writes one `relocate-move` per copy, and then writes `relocate-commit`. The reserve is the durable capacity promise: the in-memory reservation ledger exposes its per-zone holdout to the foreground allocator, and ordinary writes may only use a zone's free space above the holdout. Relocation itself owns the reservation and all target opens still pass through the maximum-open-zone check. `reclaim-release|seq|victim|hex(reason)` records an explicit cancel and returns the holdout.

Only after the durable `relocate-commit` boundary does the catalog swap all referenced extents as one operation. The victim is reset after no live record references it; `zone-reset` records the new generation. A stale extent can therefore never become valid merely because its byte offset is reused.

## Reservation recovery

On reopen, `recover_catalog` replays records newer than the checkpoint and reconstructs every reservation:

- a reservation whose sequence has a `relocate-commit` is a completed reclaim (the later `zone-reset` is applied as usual);
- a reservation with a `reclaim-release` is a clean cancel;
- any other reservation is unfinished: its sequence is reported in `RecoveryReport.unfinished_reservations` and `aborted_reclaim_seqs`. The committed catalog never swapped, so the victim stays authoritative; the partial relocation copies are unreferenced garbage. A reset-aware device scan reconciles catalog physical/dead accounting for every frame not owned by the catalog (including aborted copies and frames synced without a commit), and the verifier excludes `Relocated` frames of aborted sequences from the independent `(version, commit sequence)` rebuild authority. The sequence allocator high-water mark is restored to the largest sequence seen in the journal, so a reopened process never reuses a sequence already present in the log.

Reservation sequences are allocated monotonically by the catalog allocator. A lease reserves its sequence at `begin_reclaim`; foreground writes interleaved before `complete_reclaim` allocate strictly larger sequences and may commit first, so the reserved relocation is allowed to commit at its allocated (possibly lower) sequence as long as every planned old extent still matches the catalog.

## Zone metadata

`zones.meta` begins `ORBIT-ZONES|2`, then geometry, one ordered record per zone, and a file checksum. States are `empty`, `open`, `closed`, `full`, and `offline`. `write_pointer` is zone-relative. `generation` starts at one and increases on reset; `reset_count` is diagnostic history.

## Catalog checkpoint

`catalog.chk` begins `ORBIT-CHECKPOINT|2`. It includes geometry, the last committed sequence, mutation epoch, zone accounting, current segment records, and idempotency outcomes. Hex encoding protects arbitrary UTF-8 delimiters without changing identity. The final checksum covers every previous line including newlines.

