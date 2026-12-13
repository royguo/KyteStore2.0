#!/usr/bin/env bash
set -euo pipefail
if (( $# != 2 )); then
    echo "Usage: $0 COORDINATOR_HOST:PORT NAMESPACE_ID" >&2
    exit 2
fi
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)
sdk="${KYTESTORE_SDK_ROOT:-$root/output/release/sdk}"
if [[ -z ${KYTESTORE_SDK_ROOT:-} && ! -d $sdk ]]; then sdk="$root/output/debug/sdk"; fi
install="${KITECACHE_ROOT:-$root/output/kitecache}"
if [[ ! -f "$sdk/include/kytestore/c/peer.h" || ! -f "$install/include/kytestore/kitecache/kitecache.h" ]]; then
    echo "Build the SDK with ./build.sh and run ./build.sh --plugin kitecache first." >&2
    exit 2
fi
if [[ -z ${CXX:-} ]]; then
    for compiler in clang++-16 clang++ c++; do
        if command -v "$compiler" >/dev/null; then export CXX="$compiler"; break; fi
    done
fi
build="$here/../build/example"
cmake -S "$here" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -UKyteStoreClient_DIR -UKiteCache_DIR "-DCMAKE_PREFIX_PATH=$install;$sdk"
cmake --build "$build" --target kitecache_example
exec "$build/kitecache_example" "$@"
