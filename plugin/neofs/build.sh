#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
build="$dir/build"
output="$dir/output"
sdk=
sdsl_test=OFF
java=OFF
fuse=OFF
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-4}
usage() {
    echo "Usage: $0 --sdk PREFIX [--output DIR] [--build-dir DIR] [--jobs N] [--with-sdsl-test] [--with-java] [--with-fuse]"
}
while (($#)); do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        --with-java) java=ON; shift ;;
        --with-fuse) fuse=ON; shift ;;
        --with-sdsl-test) sdsl_test=ON; shift ;;
        --sdk|--output|--build-dir|--jobs)
            [[ $# -ge 2 && -n $2 ]] || { usage >&2; exit 2; }
            case "$1" in
                --sdk) sdk=$2 ;; --output) output=$2 ;; --build-dir) build=$2 ;; --jobs) jobs=$2 ;;
            esac
            shift 2 ;;
        *) usage >&2; exit 2 ;;
    esac
done
[[ -f "$sdk/include/kytestore/cpp/peer.h" && $jobs =~ ^[1-9][0-9]*$ ]] || { usage >&2; exit 2; }
if [[ -z ${CXX:-} ]]; then
    for compiler in clang++-16 clang++ c++; do
        if command -v "$compiler" >/dev/null; then export CXX=$compiler; break; fi
    done
fi
mkdir -p -- "$build"
exec 9>"$build/.lock"
flock -x 9
if [[ ! -f "$dir/third_party/folly/folly/container/F14Map.h" ]]; then
    git -C "$dir" submodule update --init --depth 1 -- third_party/folly
fi
if [[ $sdsl_test == ON && ! -f "$dir/third_party/sdsl-lite/include/sdsl/int_vector.hpp" ]]; then
    git -C "$dir" submodule update --init --depth 1 -- third_party/sdsl-lite
fi
cmake -S "$dir" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON "-DNEOFS_TEST_SDSL=$sdsl_test" "-DNEOFS_BUILD_JAVA=$java" "-DNEOFS_BUILD_FUSE=$fuse" \
    "-DKYTESTORE_SDK_ROOT=$(realpath "$sdk")" "-DCMAKE_INSTALL_PREFIX=$(realpath -m "$output")"
cmake --build "$build" --parallel "$jobs"
ctest --test-dir "$build" --output-on-failure --no-tests=error
cmake --install "$build"
