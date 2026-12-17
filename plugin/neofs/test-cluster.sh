#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec python3 "$dir/tests/integration/cluster.py" "${1:-$dir/../../build-release-libcxx-ut}" "${2:-$dir/build}" "${@:3}"
