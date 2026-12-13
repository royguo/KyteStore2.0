#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")" && pwd)
tool=$root/bin/kytestore-admin
config=$root/admin.json
state=$root/admin-data
configure_only=false
options=()
while (($#)); do
  case $1 in
    --config) config=${2:?missing config path}; shift 2 ;;
    --state) state=${2:?missing state directory}; shift 2 ;;
    # The console stays in the foreground. Keep the URI out of its argv.
    --pg|-pg) export KYTE_ADMIN_PG=${2:?missing PostgreSQL URI}; shift 2 ;;
    --pg=*|-pg=*) export KYTE_ADMIN_PG=${1#*=}; shift ;;
    --configure-only) configure_only=true; shift ;;
    --help|-h) echo 'Usage: ./deploy.sh [--config PATH] [--state DIR] [--configure-only] [configure options]'
      "$tool" configure --help; exit ;;
    *) options+=("$1"); shift ;;
  esac
done
if ((${#options[@]} == 0)); then options=(--interactive); fi
if $configure_only; then
  "$tool" configure --config "$config" "${options[@]}"
  printf 'Start the console with:\n  %q serve --config %q --state %q\n' "$tool" "$config" "$state"
  exit 0
fi
exec "$tool" configure --start --config "$config" --state "$state" "${options[@]}"
