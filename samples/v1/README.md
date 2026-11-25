# v1 compatibility material

`catalog.v1` is a deterministic legacy catalog fixture produced by the retired `orbitstripe-v1-writer` layout described below. It is intentionally not accepted by the v2 baseline: migration candidates must preserve its keys and bytes while reconciling them with the v2 device report.

The v1 line format is `key_hex|version|zone|offset|length|checksum_hex`; it has no request outcome table, zone generation, or transaction commit sequence. `device.v1.img` is omitted until the ECS generator can run; `catalog.v1` remains author evidence only and is not advertised as a verified migration sample.

