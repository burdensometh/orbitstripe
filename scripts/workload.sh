#!/bin/sh
set -eu
root="${1:-/tmp/orbitstripe-workload}"
trace="${2:-config/churn.trace}"
if [ ! -f "$root/device.bin" ]; then
  rm -rf -- "$root"
  cargo run --offline -- init "$root" 16 262144 512 3
fi
cargo run --release --offline -- workload "$root" "$trace"
cargo run --release --offline -- verify "$root"

