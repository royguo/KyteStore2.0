#!/usr/bin/env bash
# Exercise the storage and service state machines without external services or a linked SDK.
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$dir"
sdk=${KYTESTORE_SDK_ROOT:-"$dir/../../output/release/sdk"}
test -f "$sdk/include/kytestore/cpp/peer.h" || { echo "Build the KyteStore SDK first" >&2; exit 2; }
build="$dir/build-sanitized"
sanitizers=address,undefined
if [[ ${1:-} == --thread ]]; then
    build="$dir/build-sanitized-thread"
    sanitizers=thread
    export TSAN_OPTIONS=${TSAN_OPTIONS:-halt_on_error=1}
fi
mkdir -p "$build"
compiler=${SANITIZER_CXX:-g++}
flags=(-std=c++20 -g -O1 "-fsanitize=$sanitizers" -fno-omit-frame-pointer -fno-pie -no-pie -pthread
       -I"$sdk/include" -Isrc -Iinclude)
"$compiler" "${flags[@]}" tests/gc_policy.cc -o "$build/gc-policy"
"$build/gc-policy"
objects=()
for source in tests/raw_index.cc src/sdk/io/local_file.cc src/format/superblock.cc src/protocol.cc src/components/fanout.cc src/index/*.cc src/gc/*.cc src/storage/{cleaner,content,data,gather,journal,stripe}.cc; do
    object="$build/${source//\//_}.o"
    "$compiler" "${flags[@]}" -c "$source" -o "$object"
    objects+=("$object")
done
export ASAN_OPTIONS=${ASAN_OPTIONS:-detect_leaks=1}
export UBSAN_OPTIONS=${UBSAN_OPTIONS:-halt_on_error=1:print_stacktrace=1}
"$compiler" "${flags[@]}" tests/components.cc "$build/src_components_fanout.cc.o" -o "$build/components"
"$build/components"
"$compiler" "${flags[@]}" tests/sdk/rename.cc "$build/src_components_fanout.cc.o" "$build/src_protocol.cc.o" -o "$build/rename"
"$build/rename"
"$compiler" "${flags[@]}" tests/service.cc src/server/service.cc src/server/transaction.cc "${objects[@]}" -o "$build/service"
timeout 60 "$build/service"
"$compiler" "${flags[@]}" tests/sdk/filesystem_contract.cc "${objects[@]}" -o "$build/hdfs_contract"
timeout 30 "$build/hdfs_contract"
if [[ $sanitizers == thread ]]; then
    exit 0
fi
for test in unit filesystem hardlink layout storage model ingest ranges stream_model extent_index extent_model; do
    "$compiler" "${flags[@]}" "tests/$test.cc" "${objects[@]}" -o "$build/$test"
done
"$build/unit"
"$build/filesystem"
"$build/hardlink"
"$build/layout"
"$build/storage"
"$build/ingest"
"$build/ranges"
"$build/stream_model"
"$build/extent_index"
"$build/extent_model"
"$build/model" "${1:-6}" "${2:-150}"
