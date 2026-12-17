#!/usr/bin/env bash
# Standalone C++20 checks. No SDK, service or storage backend is needed.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p build/components
flags=(-pthread -std=c++20 -O3 -Wall -Wextra -Wpedantic -Isrc)
compiler=${CXX:-clang++-16}
if [[ "$compiler" == *clang* ]]; then flags+=(-stdlib=libc++); fi
"$compiler" "${flags[@]}" tests/components.cc src/components/fanout.cc -o build/components/ut
build/components/ut
if [[ ${1:-} == --bench ]]; then
    "$compiler" "${flags[@]}" bench/components.cc -o build/components/bench
    build/components/bench
fi
