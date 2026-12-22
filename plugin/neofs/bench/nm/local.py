"""Run nm_bench on a disposable three-replica loopback cluster."""
from contextlib import ExitStack
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from local_trial import Cluster, TemporaryPostgres, private_database


def run(binary, core, args):
    # Validate all replay knobs with the C++ registry before starting services.
    # The placeholder address below is used only by the offline config reader.
    for name in ("kytestore_coordinator", "kytestore_metaserver", "kytestore_chunkserver"):
        if not (core / name).is_file():
            raise SystemExit(f"Missing {name} in {core}. Set KYTESTORE_CORE_BUILD to the core test build.")
    command = [binary, "--backend=blob", "--namespace=72", *args]
    config = subprocess.check_output([*command, "--coordinator=127.0.0.1:1", "--dump-config=json"], text=True)
    fields = {entry["name"]: entry["value"] for entry in json.loads(config)["settings"]}
    # The two data streams coexist through replay. Allow space for reverse
    # headers, obsolete journal pages, a replacement head and CS reservations.
    storage = 0
    if fields["workload"] in ("overwrite", "sequential", "read"):
        storage = int(fields["file-mib"])
        if fields["workload"] != "read":
            storage += (int(fields["operations"]) + 255) // 256
    image_mib = 1536 + 64 * ((storage * int(fields["writers"]) + 63) // 64)
    with tempfile.TemporaryDirectory(prefix="neofs-nm-bench-") as work, ExitStack() as stack:
        work = Path(work)
        if shutil.disk_usage(work).free < (3 * image_mib + 1024) << 20:
            raise SystemExit(f"Need at least {3 * image_mib + 1024} MiB free under TMPDIR")
        env = stack.enter_context(private_database(stack.enter_context(TemporaryPostgres()).env))
        env.update(TMPDIR=str(work))
        cluster = Cluster(core, env, work, work, disk_count=3, second_metaserver=False, default_chunks=True,
                          image_mib=image_mib, disk_options=["--metrics-interval-seconds=1", "--rtc-workers=1",
                                                           "--partition-count=4", "--memory-limit-mib=1536"])
        stack.callback(cluster.close)
        cluster.bootstrap()
        proc = subprocess.run([*command, "--coordinator=" + cluster.address], env=env, capture_output=True, text=True)
        sys.stderr.write(proc.stderr)
        proc.check_returncode()
        cluster.check_live()
        sys.stdout.write(proc.stdout)


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), sys.argv[3:])
