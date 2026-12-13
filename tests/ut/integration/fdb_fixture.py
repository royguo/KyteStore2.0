"""Run the native FDB catalog contract in a disposable loopback cluster."""

from contextlib import contextmanager
from pathlib import Path
import subprocess
import sys
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "tools/bench_tool"))
from metastore_ms_compare import fdb_server


@contextmanager
def private_database(scratch, server, cli):
    """Start an isolated native backend for unmodified Coordinator and MS executables."""
    with fdb_server(scratch, server, cli) as (env, _):
        yield dict(env, KYTE_METASTORE_BACKEND="fdb", KYTE_FDB_CLUSTER_FILE=env["KYTE_BENCH_FDB_CLUSTER_FILE"])


def main(server, cli, runner):
    with fdb_server(Path.cwd(), server, cli) as (environment, _):
        environment["KYTE_BENCH_FDB_CREATE_VERSION"] = "1"
        environment["KYTE_BENCH_FDB_RUN_ID"] = uuid.uuid4().hex
        subprocess.run([runner, "--case", "fdb_catalog_driver"], env=environment, check=True, timeout=75)


if __name__ == "__main__":
    main(*sys.argv[1:])
