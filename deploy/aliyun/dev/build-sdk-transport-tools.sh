#!/usr/bin/env bash
# Assemble local Release executables, their private runtime and the validated eRDMA userspace for the dev pair.
set -euo pipefail
build=$(realpath "${1:?Usage: build-sdk-transport-tools.sh BUILD_DIR RDMA_TOOLS_TAR OUTPUT_TAR [BASELINE_SDK_TAR]}")
verbs=$(realpath "${2:?Missing archive from build-rdma-tools.sh}")
output=$(realpath -m "${3:?Missing output archive}")
grep -qx 'KYTE_ENABLE_RDMA:BOOL=ON' "$build/CMakeCache.txt"
baseline=
if [[ $# -ge 4 ]]; then baseline=$(realpath "$4"); fi
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
tar -xzf "$verbs" -C "$work" bin/ibv_devinfo lib
for name in kytestore_coordinator kytestore_metaserver kytestore_chunkserver blob_tool admin_tool kytestore-fio blob_fio; do
    install -m755 "$build/$name" "$work/bin/$name"
done
install -m755 "$build/fio_kytestore_blob.so" "$work/bin/"
for name in libkytestore_sdk libkytestore_client; do
    file=$(realpath "$build/$name.so")
    install -m755 "$file" "$work/lib/$(patchelf --print-soname "$file")"
done
# Keep the compiler runtime and project-selected allocator together with the servers.
for binary in "$build/kytestore_chunkserver" "$build/kytestore_metaserver"; do
    while read -r name path; do
        install -m755 "$path" "$work/lib/$name"
    done < <(ldd "$binary" | awk '$1 ~ /^(libc\+\+|libunwind|libjemalloc|libaio|liburing|libfdb_c)/ && $2 == "=>" {print $1, $3}')
done
(
    cd "$work"
    for file in bin/* lib/*; do
        if readelf -h "$file" >/dev/null 2>&1; then
            strip --strip-unneeded "$file"
            patchelf --set-rpath '$ORIGIN/../lib' "$file"
        fi
    done
    inputs=(bin lib)
    if [[ -n $baseline ]]; then
        mkdir -p baseline
        client=$(patchelf --print-soname "$build/libkytestore_client.so")
        tar -xzf "$baseline" -C baseline bin/kytestore_chunkserver "lib/$client"
        inputs+=(baseline)
    fi
    find "${inputs[@]}" -type f -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS
    tar -czf "$output" "${inputs[@]}" SHA256SUMS
)
sha256sum "$output"
