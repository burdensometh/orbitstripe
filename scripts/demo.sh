#!/bin/sh
set -eu
root="${1:-/tmp/orbitstripe-demo}"
rm -rf -- "$root"
cargo run --offline -- init "$root" 8 65536 512 2
cargo run --offline -- put "$root" alpha first demo-1
cargo run --offline -- put "$root" beta second demo-2
cargo run --offline -- put "$root" alpha newest demo-3
cargo run --offline -- get "$root" alpha
cargo run --offline -- status "$root"
cargo run --offline -- checkpoint "$root"
cargo run --offline -- verify "$root"

