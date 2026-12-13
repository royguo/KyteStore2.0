#!/usr/bin/env python3
"""Measure a standalone MS reading immutable maps published by a previous writer."""
import argparse
import csv
from contextlib import ExitStack
import os
from pathlib import Path
import selectors
import subprocess
import tempfile
import time
from unittest.mock import patch

from metaserver_node_postgres import (TEST_CLUSTER_ID, Report, TemporaryPostgres, cpu_list, expect,
                                      host_cpu, launch_affinity, postgres_cpu, private_database, running)


def process_cpu(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def measure(command, server_pid, pg_pid, output, log):
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as driver:
        def sample():
            return (time.monotonic(), process_cpu(server_pid), postgres_cpu(pg_pid), process_cpu(driver.pid), *host_cpu())

        def write(kind, begin, end, result=("", "", "", "")):
            elapsed = end[0] - begin[0]
            output.writerow([kind, f"{elapsed:.6f}",
                             *(f"{(b-a)/elapsed:.4f}" for a, b in zip(begin[1:], end[1:])), *result])

        # Warm response capture and thread startup have completed when the driver releases its barrier.
        line = driver.stderr.readline().strip()
        if line != "begin_reads":
            raise RuntimeError(f"map verification failed before load: {line}")
        first = previous = sample()
        with selectors.DefaultSelector() as events:
            events.register(driver.stderr, selectors.EVENT_READ)
            while not events.select(1):
                current = sample()
                write("window", previous, current)
                previous = current
        line = driver.stderr.readline().strip()
        final = sample()
        stdout, stderr = driver.communicate()
        log.write(stderr)
        if driver.returncode or line != "end_reads":
            raise RuntimeError(f"map verification failed during load: {line} {stderr}")
        count, _, rate, p50, p99 = stdout.strip().split(",")
        write("total", first, final, (count, rate, p50, p99))


def run(args):
    build = args.build.resolve()
    with ExitStack() as stack:
        with launch_affinity(args.pg_cpus):
            pg = stack.enter_context(TemporaryPostgres(shared_buffers_mib=1024, max_wal_mib=2048,
                                                       max_connections=max(100, args.pool + 32)))
        env = stack.enter_context(private_database(pg.env))
        env.update(KYTE_PG_POOL_SIZE=str(args.pool), KYTE_PG_IO_TIMEOUT_SECONDS="15", KYTE_PG_POOL_WAIT_MS="12000")
        tmp = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="kyte-map-rpc-")))
        manifest = tmp / "writer.map"
        log = stack.enter_context(args.output.with_suffix(".log").open("x"))
        coordinator = build / "kytestore_coordinator"
        subprocess.run([coordinator, "schema", "apply", f"--cluster-id={TEST_CLUSTER_ID}"], env=env, stdout=log, stderr=log,
                       check=True)
        stack.enter_context(patch.dict(os.environ, env))
        coordinator_port = stack.enter_context(running(coordinator))
        seeds = f"127.0.0.1:{coordinator_port}"
        for i in range(128):
            disk = Report(f"{1 + i // 16:032x}", f"{256 + i:032x}", 23000 + i, f"{1024 + i:032x}", period=3600)
            expect(coordinator_port, disk.fields())
        # Seed full Groups through the writer protocol and wait for every physical slot receipt. The seeding
        # process exits before the measured daemon starts. The load reaches only the new process on its own port.
        seed = [build / "metaserver_node_bench", seeds, "mixed", "8", "32", "512", "128", "64", str(args.groups * 256)]
        subprocess.run(seed, env=dict(env, KYTE_BENCH_GROUPS_PER_BLOB=str(args.groups),
                                      KYTE_BENCH_MAP_MANIFEST=str(manifest), KYTE_BENCH_MS_RPC_WORKERS="16"),
                       stdout=log, stderr=log, check=True)
        command = [build / "kytestore_metaserver", "serve", "--port=0", f"--coordinator-endpoints={seeds}",
                   f"--rpc-workers={args.workers}", "--metrics-log-interval-seconds=2"]
        with launch_affinity(args.ms_cpus):
            ms = subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=log, text=True)
        try:
            with selectors.DefaultSelector() as events:
                events.register(ms.stdout, selectors.EVENT_READ)
                if not events.select(15):
                    raise RuntimeError("MS listener did not start")
            listening = ms.stdout.readline().split()
            if listening[:2] != ["listening", "127.0.0.1"]:
                raise RuntimeError(f"unexpected MS endpoint: {listening}")
            driver = [build / "metaserver_map_rpc_bench", listening[2], manifest, str(args.clients)]
            # Socket binding can precede cluster registration. Only start timing after a verified warm-up.
            until = time.monotonic() + 15
            while subprocess.run([*driver, str(args.clients * 8)], stdout=log, stderr=log).returncode:
                if ms.poll() is not None or time.monotonic() >= until:
                    raise RuntimeError("MS did not serve the writer's published maps")
                time.sleep(0.1)
            with args.output.open("x") as result:
                output = csv.writer(result)
                output.writerow(["phase", "seconds", "ms_cores", "pg_cores", "driver_cores", "host_busy_cores",
                                 "stolen_cores", "verified_reads", "reads_s", "p50_us", "p99_us"])
                pg_pid = int((pg.data / "postmaster.pid").read_text().splitlines()[0])
                measure([*driver, str(args.calls)], ms.pid, pg_pid, output, log)
        finally:
            ms.terminate()
            try:
                ms.wait(timeout=15)
            except subprocess.TimeoutExpired:
                ms.kill()
                ms.wait()
            ms.stdout.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="fresh CSV path and adjacent diagnostic log")
    parser.add_argument("--groups", type=int, default=192, help="filled 256 MiB logical Groups per published Blob")
    parser.add_argument("--clients", type=int, default=160)
    parser.add_argument("--calls", type=int, default=360000)
    parser.add_argument("--workers", type=int, default=64)
    parser.add_argument("--pool", type=int, default=64, help="MS foreground PG session limit")
    parser.add_argument("--pg-cpus", type=cpu_list, help="optional CPU IDs for the private PG instance")
    parser.add_argument("--ms-cpus", type=cpu_list, help="optional CPU IDs for the measured MS process")
    options = parser.parse_args()
    if not (1 <= options.groups <= 512 and 1 <= options.clients <= 512 and
            options.clients <= options.calls <= 10_000_000 and 1 <= options.workers <= 128 and
            1 <= options.pool <= 256):
        parser.error("invalid Group count, client concurrency, call count, or MS resource limit")
    if options.output.exists() or options.output.with_suffix(".log").exists():
        parser.error("use a fresh output path")
    run(options)
