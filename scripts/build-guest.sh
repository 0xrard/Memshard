#!/usr/bin/env bash
# Build the in-guest binary. Does not contact a virtax cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release -p memshard-guest
echo "guest binary: $(pwd)/target/release/memshard-guest"
