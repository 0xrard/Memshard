#!/usr/bin/env bash
# Build the guest and control plane. Does not contact a cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release -p memshard-guest -p memshard -p memshard-killtest
echo "guest:   $(pwd)/target/release/memshard-guest"
echo "cli:     $(pwd)/target/release/memshard"
echo "harness: $(pwd)/target/release/memshard-killtest"
