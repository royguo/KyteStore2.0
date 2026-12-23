"""Validate the distributed trial client on real loopback services and disposable AIO images."""
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

from counters import Counters, cpu_group, group_delta, process_delta, process_usage
from run import stop
from trial import launch
from trial_report import summarize, validate

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "tests/chaos"), str(ROOT / "tests/ut/integration")]
from cluster_chaos import Cluster
from postgres_fixture import private_database
from temporary_postgres import TemporaryPostgres


def parallel_trial(client, address, dest, io_bytes):
    """Use the distributed launcher with two small SDKs and a shared wall clock."""
    profile = dict(shards=3, processes=2, file_mib=32, slot_seconds=20, trace_every=32,
                   sdk=dict(SDK_CPUS=2, SDK_MEMORY_MIB=1024, IO_BYTES=io_bytes))
    params = argparse.Namespace(binary=client, coordinator=address, report=dest, client=0, run="parallel",
                                ip="127.0.0.1")
    for name, depth in (("seed", 1), ("randread", 8), ("seqread", 1), ("randwrite", 4),
                        ("seqwrite", 1), ("ingest", 1)):
        phase=dict(phase=name, jobs=2, depth=depth, seconds=1, batch=128)
        launch(params, profile, phase, 0 if name=="seed" else time.time_ns() // 1_000_000 + 3000)
    rows = [json.loads(line) for path in dest.rglob("results.jsonl") for line in path.read_text().splitlines()]
    summarize(rows, 2)


def image_mib(file_mib, parallel, free_bytes):
    # The timed overwrites append new records. Old extents and metadata
    # can still be live when IngestFiles starts, especially on fast AIO.
    base = 256 if parallel else file_mib
    available = ((free_bytes >> 20) - 1024) // 3
    if available < base + 1536:
        raise RuntimeError("insufficient free space for local three-replica trial")
    return base + min(3072, (available - base) // 64 * 64)


def run(args, work):
    dest = args.report.resolve()
    dest.mkdir(parents=True, exist_ok=False)
    with ExitStack() as stack:
        env = stack.enter_context(private_database(stack.enter_context(TemporaryPostgres()).env))
        env.update(NEOFS_BENCH_SDK_CPUS="2", NEOFS_BENCH_SDK_MEMORY_MIB="1536",
                   NEOFS_BENCH_IO_BYTES=str(args.random_io_kib << 10),
                   NEOFS_DIRECT_TRACE_EVERY="64", TMPDIR=str(work))
        if args.async_write_depth:
            env["NEOFS_BENCH_ASYNC_WRITES"] = "1"
        disk = image_mib(args.file_mib, args.parallel, shutil.disk_usage(work).free)
        print(f"Preparing three {disk} MiB AIO images with {args.rtc_workers} RTC worker(s) each", flush=True)
        disk_options = ["--metrics-interval-seconds=1"]
        if args.rtc_workers > 1:
            # Automatic partition sizing gives a small AIO image just one partition.
            disk_options.extend([f"--rtc-workers={args.rtc_workers}", "--partition-count=8",
                                 "--memory-limit-mib=2048"])
        cluster = Cluster(args.core.resolve(), env, work, work, disk_count=3, second_metaserver=False,
                          default_chunks=True, image_mib=disk, disk_options=disk_options)
        stack.callback(cluster.close)
        cluster.bootstrap()
        # Preserve each service log even on a failed window.
        for role in cluster.roles:
            stack.callback(shutil.copyfile, cluster.log_path(role), dest / (role + ".log"))
        build = args.build.resolve()
        nm, client = build / "neofs_metaserver", build / "neofs_trial"
        flags = ["--coordinator=" + cluster.address, "--cpus=2", "--memory-mib=2048"]
        log = stack.enter_context((dest / "owner.log").open("w"))
        subprocess.run([nm, "mkfs", *flags, "--shards=3"], env=env, check=True, timeout=35, stdout=log, stderr=log)
        owner = subprocess.Popen([nm, *flags, "--nm-id=0", "--nm-count=1", "--verify-on-open=on"], env=env,
                                 stdout=log, stderr=log)
        stack.callback(stop, owner)
        for _ in range(300):
            if (dest / "owner.log").read_text(errors="replace").count("NeoFS ready") >= 3:
                break
            if owner.poll() is not None:
                raise RuntimeError("NM startup failed")
            time.sleep(.1)
        else:
            raise RuntimeError("NM readiness deadline")
        if args.parallel:
            parallel_trial(client, cluster.address, dest, args.random_io_kib << 10)
            cluster.check_live()
            return
        env["NEOFS_BENCH_NM_STATS"] = "1"
        counters = Counters(cluster, env)
        # Exercise the same sidecar as the multi-host run, against real CS and MS counters.
        sample = [sys.executable, Path(__file__).with_name("trial_metrics.py"), "--seconds", "1",
                  "--pid", str(owner.pid), "--ms", str(counters.ms[0]), cluster.address,
                  f"127.0.0.1:{cluster.ports['ms']}"]
        for port in counters.ports:
            sample.extend(["--cs-admin", str(port)])
        with (dest / "host.jsonl").open("w") as output:
            subprocess.run(sample, env=env, stdout=output, timeout=30, check=True)
        sample = json.loads((dest / "host.jsonl").read_text().splitlines()[0])
        if not sample["ms"] or not sample["processes"][str(owner.pid)]["rss"] or not sample["interfaces"]:
            raise RuntimeError("empty metrics collector output")
        def usage():
            return {name: process_usage(p.pid) for name, p in {**cluster.live, "nm": owner}.items()}
        phases = [("seed", 1, 1, 1), ("randread", 1, args.read_depth or 16, 6), ("seqread", 1, 1, 3),
                  ("randwrite", 1, args.async_write_depth or 8, 6), ("seqwrite", 1, 1, 3), ("ingest", 2, 1, 3)]
        for phase, jobs, depth, duration in phases:
            command = [client, cluster.address, "/trial-small" if phase == "ingest" else "/trial-large",
                       phase, str(jobs), str(depth), str(args.file_mib), str(duration), "256", "0"]
            before = counters.sample(True)
            cpu = cpu_group()
            processes = usage()
            with (dest / (phase + ".log")).open("w") as log:
                result = subprocess.run(command, env=env, stdout=subprocess.PIPE, stderr=log, timeout=240, text=True)
            result.check_returncode()
            delta = process_delta(processes, usage())
            limits = group_delta(cpu, cpu_group())
            calls = counters.sample(False) - before
            row = json.loads(next(line for line in result.stdout.splitlines() if line.startswith('{"phase":')))
            row.update(processes=delta, cgroup=limits, rpc=calls)
            validate(row)
            text = (dest / (phase + ".log")).read_text(errors="replace")
            if phase in ("seed", "randwrite", "seqwrite", "ingest"):
                if not calls["cs.append.requests"] or not calls["ms.sync"] or not calls["ms.stat"]:
                    raise RuntimeError(f"missing CS/MS counters in {phase}")
                if not all(f"sdk_write stage={stage}" in text for stage in ("append", "sync", "publish")):
                    raise RuntimeError(f"missing SDK trace in {phase}")
            elif not calls["cs.read.requests"]:
                raise RuntimeError("read payload accounting mismatch")
            if duration > 1 and f"trial_sample phase={phase}" not in text:
                raise RuntimeError(f"missing progress samples in {phase}")
            with (dest / "results.jsonl").open("a") as out:
                print(json.dumps(row), file=out)
            print(phase, round(row["ops"] * 1e6 / row["elapsed_us"], 1), "ops/s", row["direct_publishes"],
                  "publications", row["peer_rpcs"], "peer RPCs", flush=True)
        cluster.check_live()
        if "nm_write stage=publish" not in (dest / "owner.log").read_text(errors="replace"):
            raise RuntimeError("NM publication trace missing")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core", type=Path)
    parser.add_argument("build", type=Path)
    parser.add_argument("report", type=Path)
    parser.add_argument("--parallel", action="store_true", help="two SDK processes using 32 MiB files")
    parser.add_argument("--rtc-workers", type=int, choices=(1, 2), default=1,
                        help="RTC workers per local CS, with eight partitions for the two-worker run")
    parser.add_argument("--random-io-kib", type=int, choices=(4, 64), default=4,
                        help="block size for random read and write only (default 4 KiB)")
    parser.add_argument("--read-depth", type=int, choices=range(1, 4097), metavar="1..4096",
                        help="outstanding PReadAsync requests in the random read window (default 16)")
    parser.add_argument("--async-write-depth", type=int, choices=range(1, 513), metavar="1..512",
                        help="submit random writes with PWriteAsync at this queue depth instead of blocking threads")
    parser.add_argument("--file-mib", type=int, default=2048, choices=(32, 2048))
    with tempfile.TemporaryDirectory(prefix="neofs-trial-") as tmp:
        opts = parser.parse_args()
        if opts.parallel and (opts.async_write_depth or opts.read_depth):
            parser.error("--read-depth and --async-write-depth select the single-client trial")
        run(opts, Path(tmp))
