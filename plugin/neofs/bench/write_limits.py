"""Compare the single-file overwrite path with two volatile NM controls and bare Blob appends."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

from local_trial import Cluster, TemporaryPostgres, image_mib, private_database, stop

SERVERS = {"durable": "neofs_metaserver", "memory-log": "neofs_nm_memory_trial",
           "memory-index": "neofs_nm_index_trial"}
MODES = [*SERVERS, "blob", "packed-sync", "packed"]


def trial(args, mode, dest):
    # Every case uses a private database and fresh disks. In particular a
    # volatile owner must never try to reopen a preceding measurement.
    dest.mkdir()
    size = 32 if args.quick else 2048
    block = args.io_kib << 10
    count = (size << 19) // block
    with tempfile.TemporaryDirectory(prefix="neofs-write-") as tmp, ExitStack() as stack:
        work = Path(tmp)
        env = stack.enter_context(private_database(stack.enter_context(TemporaryPostgres()).env))
        env.update(TMPDIR=tmp, NEOFS_BENCH_SDK_CPUS="4", NEOFS_BENCH_SDK_MEMORY_MIB="2048",
                   NEOFS_BENCH_IO_BYTES=str(block), NEOFS_BENCH_NM_STATS="1", NEOFS_BENCH_ASYNC_WRITES="1",
                   NEOFS_BENCH_WRITES_PER_FILE=str(count), NEOFS_DIRECT_TRACE_EVERY="128")
        cluster = Cluster(args.core.resolve(), env, work, work, disk_count=3, second_metaserver=False,
                          default_chunks=True, image_mib=image_mib(size, False, shutil.disk_usage(work).free),
                          disk_options=["--rtc-workers=1", "--partition-count=4", "--memory-limit-mib=1536"])
        stack.callback(cluster.close)
        cluster.bootstrap()
        for role in cluster.roles:
            stack.callback(shutil.copyfile, cluster.log_path(role), dest / (role + ".log"))
        address = cluster.address
        build = args.build.resolve()

        def invoke(cmd, name):
            with (dest / (name + ".log")).open("w") as log:
                result = subprocess.run(list(map(str, cmd)), env=env, stdout=subprocess.PIPE, stderr=log,
                                        check=True, text=True, timeout=240)
            cluster.check_live()
            return json.loads(result.stdout.strip().splitlines()[-1])

        if mode in SERVERS:
            server = build / SERVERS[mode]
            flags = ["--coordinator=" + address, "--cpus=2", "--memory-mib=2048"]
            log = stack.enter_context((dest / "owner.log").open("w"))
            subprocess.run([server, "mkfs", *flags, "--shards=4"], env=env, check=True, timeout=45,
                           stdout=log, stderr=log)
            owner = subprocess.Popen([server, *flags, "--nm-id=0", "--nm-count=1", "--verify-on-open=on"],
                                     env=env, stdout=log, stderr=log)
            stack.callback(stop, owner)
            for _ in range(400):
                if owner.poll() is not None:
                    raise RuntimeError(f"{mode} exited during startup")
                if (dest / "owner.log").read_text(errors="replace").count("NeoFS ready") >= 4:
                    break
                time.sleep(.1)
            else:
                raise TimeoutError(mode)
            client = [build / "neofs_trial", address, "/trial-exp-0"]
            invoke([*client, "seed", 1, 1, size, 120, 64, 0], "seed")
            row = invoke([*client, "randwrite", 1, args.depth, size, 120, 64, 0], "randwrite")
            if row["direct_errors"] or (mode == "memory-index") != (row["nm_appends"] == 0):
                raise RuntimeError(f"unexpected publication counters for {mode}")
        else:
            # An approximate physical comparison, not replay of a specific
            # scheduler interleaving. Pack counts include the reverse headers.
            pack, depth, every = (32, 1, 7) if block == 4096 else (4, 4, 4)
            # The Blob handle admits at most 256 requests, including callbacks
            # still returning. Keep headroom for completions on that FIFO.
            if mode == "blob":
                pack, depth = 0, min(args.depth, 128)
            elif block == 4096 and args.depth == 512:
                pack, depth, every = 64, 4, 4
            if mode != "packed-sync":
                every = 0
            row = invoke([build / "neofs_blob_append_trial", address, block, count, pack, depth, every], "blob")
        if row["ops"] != count:
            raise RuntimeError(f"unexpected operation count for {mode}")
        return dict(row, mode=mode, logical_ops_s=count * 1e6 / row["elapsed_us"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core", type=Path)
    parser.add_argument("build", type=Path)
    parser.add_argument("report", type=Path)
    parser.add_argument("--depth", type=int, choices=range(1, 513), metavar="1..512", default=64)
    parser.add_argument("--io-kib", type=int, choices=(4, 64), default=4)
    parser.add_argument("--quick", action="store_true", help="32 MiB file, 16 MiB of overwrites")
    parser.add_argument("--modes", nargs="+", choices=MODES, default=MODES)
    args = parser.parse_args()
    args.report.mkdir(parents=True)
    with (args.report / "results.jsonl").open("w") as output:
        for mode in args.modes:
            row = trial(args, mode, args.report / mode)
            print(json.dumps(row), file=output, flush=True)
            print(f"{mode}  {row['logical_ops_s']:,.0f} logical operations/s", flush=True)


if __name__ == "__main__":
    main()
