#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
build="$root/build"
output="$root/output"
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-4}
sdk=
coordinator=
package=true

usage() {
    cat <<'USAGE'
Usage: ./build.sh --sdk SDK_PREFIX [--build-dir DIR] [--output DIR] [--jobs N]
                  [--coordinator TEST_CLUSTER_SEEDS] [--build-only]
The default builds, tests and packages a relocatable KyteStore SDK distribution with RocksDB.
--build-only also accepts a host-linked SDK installation. --coordinator runs the live multi-process suite.
USAGE
}
while (($#)); do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        --build-only) package=false; shift ;;
        --sdk|--build-dir|--output|--jobs|--coordinator)
            (($# >= 2)) || { usage >&2; exit 2; }
            case "$1" in
                --sdk) sdk=$2 ;;
                --build-dir) build=$2 ;;
                --output) output=$2 ;;
                --jobs) jobs=$2 ;;
                --coordinator) coordinator=$2 ;;
            esac
            shift 2 ;;
        *) usage >&2; exit 2 ;;
    esac
done
[[ -n "$sdk" && "$jobs" =~ ^[1-9][0-9]*$ ]] || { usage >&2; exit 2; }
if [[ ! -d "$sdk/include/kytestore" ]]; then
    echo "KyteStore SDK not found at '$sdk'. Run ./build.sh at the repository root or pass --sdk SDK_PREFIX." >&2
    exit 2
fi
sdk=$(realpath "$sdk")
build=$(realpath -m "$build")
output=$(realpath -m "$output")
if "$package" && [[ ! -f "$sdk/manifest.json" || ! -d "$sdk/libs" || ! -d "$sdk/share/licenses" ]]; then
    echo "Packaging requires the extracted KyteStore SDK distribution with libs, manifest.json and licenses." >&2
    exit 2
fi
mkdir -p -- "$build"
exec {build_lock}>"$build/.rocksdb-build.lock"
flock --exclusive "$build_lock"
missing=()
[[ -f "$root/third_party/rocksdb/include/rocksdb/version.h" ]] || missing+=(third_party/rocksdb)
[[ -f "$root/third_party/gflags/CMakeLists.txt" ]] || missing+=(third_party/gflags)
if ((${#missing[@]})); then
    git -C "$root" submodule update --init --depth 1 -- "${missing[@]}"
fi
if [[ -z ${CXX:-} ]]; then
    for compiler in clang++ clang++-16; do
        if command -v "$compiler" >/dev/null; then export CXX="$compiler"; break; fi
    done
fi
if [[ -z ${CC:-} && ${CXX:-} == *clang++* ]]; then export CC="${CXX/clang++/clang}"; fi
cmake -S "$root" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON "-DKYTESTORE_SDK_ROOT=$sdk"
cmake --build "$build" --parallel "$jobs"
ctest --test-dir "$build" --output-on-failure --no-tests=error
live=()
if [[ -n "$coordinator" ]]; then
    live=(--build-dir "$build" --coordinator "$coordinator")
    if ! "$package"; then python3 "$root/tests/integration.py" "${live[@]}"; fi
fi
if "$package"; then
    mkdir -p "$output"
    stage=$(mktemp -d "$output/.package.XXXXXXXX")
    trap 'rm -rf -- "$stage"' EXIT
    (
        # Package directories must be traversable by the service account after installation.
        umask 022
        cpack --config "$build/CPackConfig.cmake" -B "$stage"
    )
    archives=("$stage"/*.tar.gz)
    [[ ${#archives[@]} == 1 && -f "${archives[0]}.sha256" ]]
    name=$(basename "${archives[0]}")
    (cd "$stage" && sha256sum --check "$name.sha256")
    python3 "$root/tests/package_contract.py" "$stage/$name" "${live[@]}"
    exec {publish_lock}<"$output"
    flock --exclusive "$publish_lock"
    chmod 0644 "$stage/$name" "$stage/$name.sha256"
    mv -- "$stage/$name" "$stage/$name.sha256" "$output/"
    echo "$output/$name"
fi
