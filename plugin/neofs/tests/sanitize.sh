#!/usr/bin/env bash
# Exercise storage and service state machines without external services.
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
if [[ ! -f third_party/folly/folly/container/F14Map.h ]]; then
    git submodule update --init --depth 1 -- third_party/folly
fi
mapfile -t folly_sources <third_party/folly.sources
flags+=(-isystem third_party/folly -DFOLLY_NO_CONFIG=1 -DFOLLY_HAVE_WEAK_SYMBOLS=1)
if [[ $sanitizers == *address* ]]; then flags+=(-DFOLLY_LIBRARY_SANITIZE_ADDRESS=1); fi
objects=()
sources=("${folly_sources[@]/#/third_party/folly/}" src/sdk/io/local_file.cc
         src/format/superblock.cc src/protocol.cc src/index/*.cc src/index/directory_transaction/*.cc src/transaction/*.cc src/gc/*.cc
         src/storage/tree/*.cc src/storage/{commit,content,data,data_blob_manager,journal,segment}.cc)
for source in "${sources[@]}"; do
    object="$build/${source//\//_}.o"
    extra=()
    if [[ $source == third_party/folly/* ]]; then extra=(-include cstring); fi
    "$compiler" "${flags[@]}" "${extra[@]}" -c "$source" -o "$object"
    objects+=("$object")
done
export ASAN_OPTIONS=${ASAN_OPTIONS:-detect_leaks=1}
export UBSAN_OPTIONS=${UBSAN_OPTIONS:-halt_on_error=1:print_stacktrace=1}
"$compiler" "${flags[@]}" tests/components.cc -o "$build/components"
"$build/components"
# Both the SDK and NM dispatcher borrow Photon coroutines from the Blob runtime.
sdk_lib="$sdk/lib"
if [[ -f "$sdk/libs/libkytestore_sdk.so" ]]; then sdk_lib="$sdk/libs"; fi
"$compiler" "${flags[@]}" -c src/components/fanout.cc -o "$build/sdk_fanout.o"
sdk_dispatch=("$build/sdk_fanout.o" -L"$sdk_lib" "-Wl,-rpath,$sdk_lib" -lkyte_tree -lkytestore_sdk)
"$compiler" "${flags[@]}" tests/sdk/rename.cc "$build/src_protocol.cc.o" "${sdk_dispatch[@]}" -o "$build/rename"
"$build/rename"
"$compiler" "${flags[@]}" tests/service.cc src/server/service.cc src/server/wal.cc "${objects[@]}" \
    "${sdk_dispatch[@]}" -o "$build/service"
timeout 60 "$build/service"
"$compiler" "${flags[@]}" tests/directory_transaction.cc src/server/service.cc src/server/wal.cc \
    "${objects[@]}" "${sdk_dispatch[@]}" -o "$build/directory-transaction"
timeout 60 "$build/directory-transaction"
for part in manager participant; do
    "$compiler" "${flags[@]}" "tests/transaction/$part.cc" "${objects[@]}" "${sdk_dispatch[@]}" \
        -o "$build/transaction-$part"
    timeout 60 "$build/transaction-$part"
done
"$compiler" "${flags[@]}" tests/transaction_recovery.cc src/server/service.cc src/server/wal.cc \
    "${objects[@]}" "${sdk_dispatch[@]}" -o "$build/transaction-recovery"
timeout 60 "$build/transaction-recovery"
timeout 60 "$build/transaction-recovery" --visibility
"$compiler" "${flags[@]}" tests/sdk/filesystem_contract.cc src/sdk/lease/token_renewal.cc \
    "${objects[@]}" "${sdk_dispatch[@]}" -o "$build/hdfs_contract"
timeout 30 "$build/hdfs_contract"
if [[ $sanitizers == thread ]]; then
    exit 0
fi
"$compiler" "${flags[@]}" tests/ranges.cc src/sdk/rpc/read_rpc.cc "${objects[@]}" \
    "${sdk_dispatch[@]}" -o "$build/ranges"
# Keep the cache, reader and metadata implementation under the same container instrumentation.
"$compiler" "${flags[@]}" tests/sdk/tokens.cc src/sdk/io/extent_cache.cc src/sdk/lease/token_renewal.cc \
    "${objects[@]}" "${sdk_dispatch[@]}" -o "$build/tokens"
"$compiler" "${flags[@]}" tests/sdk/data_reader.cc src/sdk/io/data_reader.cc src/sdk/rpc/read_rpc.cc \
    "${objects[@]}" "${sdk_dispatch[@]}" -o "$build/data-reader"
"$build/tokens"
"$build/data-reader"
"$compiler" "${flags[@]}" tests/ingest.cc "${objects[@]}" "${sdk_dispatch[@]}" -o "$build/ingest"
for test in unit filesystem hardlink space layout storage model stream_model extent_index extent_leaf extent_model; do
    "$compiler" "${flags[@]}" "tests/$test.cc" "${objects[@]}" "${sdk_dispatch[@]}" -o "$build/$test"
done
"$build/unit"
"$build/filesystem"
"$build/hardlink"
"$build/space"
"$build/layout"
"$build/storage"
"$build/ingest"
"$build/ranges"
"$build/stream_model"
"$build/extent_index"
"$build/extent_leaf"
"$build/extent_model"
"$build/model" "${1:-6}" "${2:-150}"
