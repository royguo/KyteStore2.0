#!/usr/bin/env bash
set -euo pipefail
dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
build="$dir/build"
output="$dir/output"
sdk=
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-4}
usage() {
    echo "Usage: $0 --sdk PREFIX [--output DIR] [--build-dir DIR] [--jobs N]"
}
while (($#)); do
    case "$1" in
        -h|--help) usage; exit 0 ;;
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
cmake -S "$dir" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON \
    "-DKYTESTORE_SDK_ROOT=$(realpath "$sdk")" "-DCMAKE_INSTALL_PREFIX=$(realpath -m "$output")"
cmake --build "$build" --parallel "$jobs"
ctest --test-dir "$build" --output-on-failure --no-tests=error
cmake --install "$build"
