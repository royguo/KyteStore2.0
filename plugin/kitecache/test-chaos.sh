#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$dir/../.." && pwd)
core="$root/build-release-libcxx-ut"
build="$dir/build"
if (( $# >= 2 )) && [[ $1 != --* ]]; then
    core=$1
    build=$2
    shift 2
fi
if [[ ${1:-} != --training ]] &&
   { (( $# > 1 )) || [[ -n ${1:-} && ! $1 =~ ^--(large-files|forwarding|recovery|house-cleaner|follower)$ ]]; }; then
    echo "Usage: $0 [CORE_BUILD_DIR KITECACHE_BUILD_DIR] [--large-files|--forwarding|--recovery|--house-cleaner|--follower]" >&2
    echo "       $0 [CORE_BUILD_DIR KITECACHE_BUILD_DIR] --training [--followers N] [--samples N] [--seconds N] [--seed N] [--report FILE]" >&2
    exit 2
fi
probe="$build/kitecache_chaos_client"
if [[ ! -x "$probe" ]]; then probe="$build/plugin/kitecache/kitecache_chaos_client"; fi
if [[ ! -x "$probe" || ! -x "$core/kytestore_chunkserver" ]]; then
    echo "Build ./build.sh and ./build.sh --plugin kitecache first, or specify both build directories." >&2
    exit 2
fi
if [[ -z ${1:-} || $1 == --recovery ]]; then
    cmake --build "$core" --target cluster_binding_probe --parallel "${CMAKE_BUILD_PARALLEL_LEVEL:-4}"
fi
runner=(python3 "$dir/tests/chaos/chaos.py" --core "$core" --probe "$probe")
# Training owns its PostgreSQL fixture so its disk budget includes the database and WAL.
if [[ ${1:-} == --training ]]; then exec "${runner[@]}" "$@"; fi
exec python3 "$root/tests/ut/with_postgres.py" "${runner[@]}" "$@"
