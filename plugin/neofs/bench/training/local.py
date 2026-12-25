"""Run a checked small-file comparison on a disposable local NeoFS cluster."""

import argparse
import json
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import nm_metrics

HERE = Path(__file__).resolve().parent
PLUGIN = HERE.parents[1]
ROOT = PLUGIN.parents[1]
sys.path[:0] = [str(ROOT / "tests/chaos"), str(ROOT / "tests/ut/integration"), str(PLUGIN / "tests/fuse")]
from cluster_chaos import Cluster
from postgres_fixture import private_database
from smoke import mounted_process
from temporary_postgres import TemporaryPostgres


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def owners(stack, address, build, work, env):
    # Two owners make cross-stripe directory attribute probes visible. Each has
    # one shard, a separate metrics listener and the standard 2 GiB per CPU.
    base = [build / "neofs_metaserver", "--coordinator=" + address, "--cpus=2", "--memory-mib=4096"]
    subprocess.run([base[0], "mkfs", *base[1:], "--shards=2"], env=env, check=True, timeout=60,
                   stdout=sys.stderr)
    processes, endpoints = [], []
    for i in range(2):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        with (work / f"nm-{i}.log").open("w") as log:
            proc = subprocess.Popen([*base, f"--shard={i}", "--takeover=off", f"--metrics-port={port}"],
                                    env=env, stdout=log, stderr=log)
        stack.callback(stop, proc)
        processes.append(proc)
        endpoints.append(f"127.0.0.1:{port}")
    deadline = time.monotonic() + 40
    while True:
        try:
            nm_metrics.snapshot(endpoints)
            return endpoints
        except ValueError:
            if any(p.poll() is not None for p in processes) or time.monotonic() >= deadline:
                raise
            time.sleep(.2)


def execute(args, flags, work):
    if shutil.disk_usage(work).free < ((4 * args.disk_mib + 256) << 20):
        raise RuntimeError("insufficient space for four AIO images and logs in the temporary directory")
    build = args.build.resolve()
    engine = "all" if args.with_fuse else args.engine
    client = [build / "neofs_training", "--cpus=2", "--memory-mib=256", f"--engine={engine}"]
    # Reject malformed options before bootstrapping or formatting anything.
    check = ["--mount-target=/mnt/neofs"] if args.with_fuse else []
    subprocess.run([*client, "--check-config", "--coordinator=127.0.0.1:1", *check, *flags], check=True,
                   stdout=subprocess.DEVNULL)
    with ExitStack() as cluster_stack:
        env = cluster_stack.enter_context(private_database(cluster_stack.enter_context(TemporaryPostgres()).env))
        cluster = Cluster(args.core.resolve(), env, work, work, default_chunks=True, disk_count=4,
                          second_metaserver=False, image_mib=args.disk_mib)
        cluster_stack.callback(cluster.close)
        cluster.bootstrap()
        address = "--coordinator=" + cluster.address
        with ExitStack() as stack:
            endpoints = owners(stack, cluster.address, build, work, env)
            if args.with_fuse:
                cache = next((opt.split("=", 1)[1] for opt in flags if opt.startswith("--cache-extents=")), None)
                mount, pid = stack.enter_context(mounted_process(
                    build / "neofs_mount", cluster.address, work, env, "training", "mnt",
                    immutable=args.immutable_dataset, cache_extents=cache, profile_dispatch=args.profile_dispatch))
                client.append(f"--mount-target={mount}")
                if args.profile_dispatch:
                    client.append(f"--mount-pid={pid}")
            cmd = [sys.executable, HERE / "run.py", f"--binary={client[0]}", *("--nm=" + x for x in endpoints),
                   address, *client[1:], *flags]
            result = subprocess.run(cmd, env=env, stdout=subprocess.PIPE, check=True)
        # Only emit measurements if the mount, owners and dataset closed cleanly.
        check = subprocess.run([build / "neofs_fsck", address, "--cpus=2", "--memory-mib=2048"],
                               env=env, stdout=subprocess.PIPE, timeout=180, check=True)
        report = json.loads(check.stdout.splitlines()[-1])
        if (report["result"] != "clean" or report["checked"] != 2 or report["files"] or
                report["names"] or report["transactions"] or report["unpublished_records"]):
            raise RuntimeError(f"unexpected offline check {report}")
        print("Offline check", report, file=sys.stderr)
        if args.profile_dispatch:
            with (work / "mount-training.log").open(errors="replace") as log:
                for line in log:
                    if line.startswith(("NeoFS dispatch ", "NeoFS mount ")):
                        sys.stderr.write(line)
        sys.stdout.buffer.write(result.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--core", type=Path, default=ROOT / "build-release-libcxx-ut")
    parser.add_argument("--build", type=Path, default=PLUGIN / "build")
    engines = parser.add_mutually_exclusive_group()
    engines.add_argument("--with-fuse", action="store_true", help="require Linux FUSE and compare a real mount")
    engines.add_argument("--engine", choices=("sdk", "sdk-pair"), default="sdk-pair",
                         help="use sdk with --stat-on-open=true --lookup=false")
    parser.add_argument("--immutable-dataset", action="store_true", help="mount the prepared dataset read-only")
    parser.add_argument("--profile-dispatch", action="store_true", help="time FUSE dispatch and sample mount CPU")
    parser.add_argument("--disk-mib", type=int, default=512, help="MiB per temporary AIO image")
    args, flags = parser.parse_known_args()
    if args.profile_dispatch and not args.with_fuse:
        parser.error("--profile-dispatch requires --with-fuse")
    if args.immutable_dataset and not args.with_fuse:
        parser.error("--immutable-dataset requires --with-fuse")
    allowed = {"--workers", "--files", "--file-bytes", "--batch-size", "--epochs", "--seed", "--lookup", "--striped",
               "--cache-extents", "--stat-on-open"}
    if args.disk_mib < 512 or any(flag.partition("=")[0] not in allowed for flag in flags):
        parser.error("use --disk-mib >= 512 and workload flags in --key=value form only")
    with tempfile.TemporaryDirectory(prefix="neofs-training-") as tmp:
        try:
            execute(args, flags, Path(tmp))
        except BaseException:
            for log in Path(tmp).glob("*.log"):
                with log.open("rb") as f:
                    f.seek(max(0, log.stat().st_size - 800))
                    print(log.name, f.read().decode(errors="replace"), file=sys.stderr)
            raise


if __name__ == "__main__":
    main()
