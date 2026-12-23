#!/usr/bin/env bash
# Run the extended two-shard fault matrix in a disposable local cluster.
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
core="$dir/../../build-release-libcxx-ut"
if [[ $# -gt 0 && $1 != --* ]]; then
    core=$1
    shift
fi
exec python3 "$dir/tests/chaos/soak.py" --core "$core" --build "$dir/build" \
  --limited --mixed --seconds 1200 --interval 32 --seed 8646 --jitter-ms 1500 \
  --per-mille 200 --cache-pages 8 --segment-bytes 4194304 --disk-mib 2048 \
  --faults disk,kill,pause,ms,restart,both,kill,co_partition,co_reply "$@"
