#!/usr/bin/env bash
# Build MemShard and run a command. This script provisions nothing:
# it does not install virtax, Docker, packages, or a cluster.
set -euo pipefail
cd "$(dirname "$0")/.."

mode="${1:-dry-run}"
shift || true

cargo build --release -p memshard-guest -p memshard

guest="./target/release/memshard-guest"
bin="./target/release/memshard"

if [[ "$mode" == "dry-run" ]]; then
  exec "$bin" --dry-run --guest-bin "$guest" "${@:-status}"
fi

if [[ "$mode" != "live" ]]; then
  echo "usage: $0 dry-run|live [memshard args...]" >&2
  echo "dry-run creates nothing. live requires VIRTAX_API and credentials already set." >&2
  exit 2
fi

if [[ -z "${VIRTAX_API:-}" ]]; then
  echo "live mode needs VIRTAX_API already set; this script will not invent a cluster." >&2
  exit 2
fi

exec "$bin" --guest-bin "$guest" "$@"
