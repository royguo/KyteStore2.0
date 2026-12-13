#!/usr/bin/env bash
# Use the same compiler and dependency prefixes for the test and release builds.
set -euo pipefail
mode=${1:?Usage: build-linux.sh tests|coverage|install|bundle DEPENDENCY_DIR BUILD_DIR [OUTPUT_DIR]}
deps=${2:?Specify the compiled dependency directory}
build=${3:?Specify the build directory}
recorded=$(cat -- "$deps/cxx-stdlib")
stdlib=${KYTE_CXX_STDLIB:-$recorded}
if [[ $stdlib != "$recorded" || ! $stdlib =~ ^(libcxx|libstdcxx)$ ]]; then
    echo "Requested $stdlib but the dependency prefix was built for $recorded: $deps" >&2
    exit 2
fi
prefix="$deps/prefix"
multiarch=$(gcc -print-multiarch)
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-$(nproc)}
bindings=${KYTE_CI_BINDINGS:-}
export PKG_CONFIG_PATH="$deps/spdk/dpdk/build/lib/pkgconfig"
options=(-G Ninja "-DCMAKE_TOOLCHAIN_FILE=$PWD/cmake/ClangLibcxx.cmake" -DKYTE_CLANGXX=/usr/bin/clang++-16
    "-DKYTE_CXX_STDLIB=$stdlib" "-DKYTE_JEMALLOC_LIBRARY=$prefix/lib/libjemalloc.so"
    -DKYTE_ENABLE_POSTGRES=ON -DKYTE_ENABLE_MYSQL=OFF -DKYTE_ENABLE_PHOTON=ON "-DPHOTON_ROOT=$deps/photon"
    -DKYTE_ENABLE_SPDK=ON "-DSPDK_ROOT=$deps/spdk"
    "-DKYTE_URING_INCLUDE=$prefix/include" "-DKYTE_URING_LIBRARY=$prefix/lib/liburing.so"
    "-DLIBAIO_LIBRARY=/usr/lib/$multiarch/libaio.so" "-DCURL_LIBRARY_RELEASE=/usr/lib/$multiarch/libcurl.so"
    "-DProtobuf_INCLUDE_DIR=$prefix/include" "-DProtobuf_LIBRARY=$prefix/lib/libprotobuf.a"
    "-DProtobuf_LITE_LIBRARY=$prefix/lib/libprotobuf-lite.a" -DProtobuf_PROTOC_EXECUTABLE=/usr/bin/protoc
    "-DSNAPPY_INCLUDE_DIR=$prefix/include" "-DSNAPPY_LIBRARY=$prefix/lib/libsnappy.a")

options+=(-DKYTE_ENABLE_FDB=ON "-DKYTE_FDB_ROOT=${KYTE_FDB_ROOT:-$deps/fdb/usr}")

case "$mode" in
    tests)
        cmake -S . -B "$build" "${options[@]}" -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF \
            -DKYTE_ENABLE_FAULT_INJECTION=ON -DKYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON -DKYTE_BUILD_BENCHMARKS=OFF
        cmake --build "$build" --parallel "$jobs" --target sdk_chaos metaserver_chaos coordinator_chaos chunkserver_chaos cluster_chaos
        # The full UT runs the Blob workload driver against local services to verify both read sizes.
        # Building the UT target pulls in this driver through its target dependency.
        cmake -S . -B "$build" -DBUILD_TESTING=ON -DKYTE_BUILD_BENCHMARKS=ON "-DKYTE_BINDINGS=${bindings//,/;}" \
            -DKYTE_TEST_BASIC_ONLY=OFF -DKYTE_TEST_MYSQL_INTEGRATION=OFF -DKYTE_TEST_POSTGRES_INTEGRATION=ON
        cmake --build "$build" --parallel "$jobs" --target kytestore_ut
        python3 tests/ut/with_postgres.py ctest --test-dir "$build" --output-on-failure --no-tests=error --output-junit ut.xml
        ;;
    coverage)
        # Exercise the native RC transport with the in-process verbs provider.
        options+=("-DKYTE_ENABLE_RDMA=${KYTE_ENABLE_RDMA:-OFF}")
        cmake -S . -B "$build" "${options[@]}" -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON \
            -DKYTE_ENABLE_COVERAGE=ON -DKYTE_TEST_BASIC_ONLY=ON -DKYTE_ENABLE_FAULT_INJECTION=ON -DKYTE_BINDINGS= \
            -DKYTE_TEST_POSTGRES_INTEGRATION=OFF -DKYTE_TEST_MYSQL_INTEGRATION=OFF -DKYTE_BUILD_BENCHMARKS=OFF
        cmake --build "$build" --parallel "$jobs" --target kytestore_ut kytestore_bundle_targets
        ;;
    install|bundle)
        output=${4:?Specify the output directory}
        args=(--stdlib "$stdlib" --build-dir "$build" --output "$output" --jobs "$jobs")
        if [[ -n $bindings ]]; then args+=(--bindings "$bindings"); fi
        if [[ $mode == install ]]; then
            args+=(--install-only)
        else
            export KYTE_LICENSE_DIR="$deps/licenses"
        fi
        exec ./build.sh "${args[@]}" -- "${options[@]}"
        ;;
    *) echo "Unknown build mode: $mode" >&2; exit 2 ;;
esac
