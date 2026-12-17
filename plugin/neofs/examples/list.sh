#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
out="$dir/../../../output"
sdk=${KYTESTORE_SDK_ROOT:-$out/release/sdk}
prefix=${NEOFS_ROOT:-$out/neofs}
build="$dir/../build-example"
if [[ $# != 6 && $# != 5 ]]; then
    echo "Usage: $0 COORDINATOR LOCAL_IPV4 NAMESPACE_ID CPUS MEMORY_MIB [SHARD_COUNT]" >&2
    exit 2
fi
if [[ -z ${CXX:-} ]]; then
    if command -v clang++-16 >/dev/null; then export CXX=clang++-16; else export CXX=clang++; fi
fi
cmake -S "$dir" -B "$build" -G Ninja "-DCMAKE_PREFIX_PATH=$(realpath "$prefix");$(realpath "$sdk")" \
    -UNeoFS_DIR -UKyteStoreClient_DIR >&2
cmake --build "$build" >&2
exec "$build/neofs_list" "$@"
