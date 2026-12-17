#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 6 ]]; then
    echo "Usage: $0 COORDINATOR LOCAL_IPV4 NAMESPACE_ID CPUS MEMORY_MIB PATH" >&2
    exit 2
fi
dir=$(cd -- "$(dirname -- "$0")" && pwd)
cp=${NEOFS_HADOOP_CLASSPATH:-}
if [[ -z $cp ]]; then
    if ! command -v hadoop >/dev/null; then
        echo "Set NEOFS_HADOOP_CLASSPATH or put hadoop on PATH." >&2
        exit 2
    fi
    cp=$(hadoop classpath --glob)
fi
exec java --source 17 "-Djava.library.path=$dir/../../lib" -cp "$dir/../neofs-hadoop.jar:$cp" \
    "$dir/ListNeoFS.java" "$@"
