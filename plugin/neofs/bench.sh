#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
out="$dir/../../output"
sdk=${KYTESTORE_SDK_ROOT:-$out/release/sdk}
prefix=${NEOFS_ROOT:-$out/neofs}
if [[ -z ${CXX:-} ]]; then
    if command -v clang++-16 >/dev/null; then export CXX=clang++-16; else export CXX=clang++; fi
fi
cmake -S "$dir/bench" -B "$dir/build-bench" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    "-DCMAKE_PREFIX_PATH=$(realpath "$prefix");$(realpath "$sdk")" -UNeoFS_DIR -UKyteStoreClient_DIR >&2
cmake --build "$dir/build-bench" >&2
exec python3 "$dir/bench/run.py" --server "$prefix/bin/neofs_metaserver" "$@"
