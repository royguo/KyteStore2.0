#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
sdk=${KYTESTORE_SDK_ROOT:-$dir/../../output/release/sdk}
build=${NEOFS_NM_BUILD_DIR:-$dir/build-nm-bench}
if [[ ! -f "$sdk/include/kytestore/cpp/runtime.h" ]]; then
    echo "A current KyteStore SDK is required. Set KYTESTORE_SDK_ROOT to its installation prefix." >&2
    exit 2
fi
if [[ -z ${CXX:-} ]]; then
    if command -v clang++-16 >/dev/null; then export CXX=clang++-16; else export CXX=clang++; fi
fi
if [[ ! -f "$dir/third_party/folly/folly/container/F14Map.h" ]]; then
    git -C "$dir" submodule update --init --depth 1 -- third_party/folly
fi
cmake -S "$dir" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON \
    "-DKYTESTORE_SDK_ROOT=$(realpath "$sdk")" >&2
cmake --build "$build" --target nm_bench --parallel "${CMAKE_BUILD_PARALLEL_LEVEL:-4}" >&2
binary="$build/bench/nm/nm_bench"
if [[ ${1:-} == --local-blob ]]; then
    shift
    exec python3 "$dir/bench/nm/local.py" "$binary" "${KYTESTORE_CORE_BUILD:-$dir/../../build-release-libcxx-ut}" "$@"
fi
exec "$binary" "$@"
