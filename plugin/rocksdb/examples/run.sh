#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo 'Usage: run.sh --stable-writes [--namespace-id ID [--namespace-name NAME]] COORDINATOR_SEEDS DEMO_DATABASE'
    echo 'Write order-42=paid with a Primary, close it, and read the value with a Secondary.'
    echo 'Use a demo database on storage where acknowledged writes survive power loss.'
}
if [[ ${1:-} == --help || ${1:-} == -h ]]; then usage; exit 0; fi
if [[ ${1:-} != --stable-writes ]]; then usage >&2; exit 2; fi
shift
namespace_args=()
while [[ ${1:-} == --namespace-id || ${1:-} == --namespace-name ]]; do
    (( $# >= 2 )) || { usage >&2; exit 2; }
    namespace_args+=("$1" "$2")
    shift 2
done
if [[ $# != 2 || -z $1 || -z $2 ]]; then usage >&2; exit 2; fi

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ -f "$here/../manifest.json" ]]; then
    example="$here/../../../bin/kyte-rocksdb-example"
else
    example="$here/../build/kyte-rocksdb-example"
fi
if [[ ! -x $example ]]; then
    echo "Example binary missing at '$example'. From the source checkout run ./build_plugins.sh --plugin rocksdb." >&2
    exit 1
fi

logs=$(mktemp -d)
trap 'rm -rf -- "$logs"' EXIT
"$example" "${namespace_args[@]}" "$1" "$2" "$logs/primary" put-stable order-42 paid
value=$("$example" "${namespace_args[@]}" "$1" "$2" "$logs/secondary" get order-42)
if [[ $value != paid ]]; then
    echo "Secondary read '$value' for order-42, expected 'paid'." >&2
    exit 1
fi
echo "Secondary read order-42 = $value"
