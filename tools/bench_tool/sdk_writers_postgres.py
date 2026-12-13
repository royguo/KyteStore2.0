"""Measure a public SDK against Coordinator, MS, PostgreSQL and eight SPDK AIO or volatile ChunkServers over TCP."""
import argparse
import csv
import os
from contextlib import ExitStack
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/ut/integration"))
from aio_image import create_image
from postgres_fixture import private_database, sql
from run_coordinator import TEST_CLUSTER_ID, running, wait_placement_disks
from temporary_postgres import TemporaryPostgres


def trial(build, args, writers, size, env, tmp, trace_path=None):
    cpus = sorted(os.sched_getaffinity(0))
    with patch.dict(os.environ, env), ExitStack() as stack:
        coordinator, ms = build / "kytestore_coordinator", build / "kytestore_metaserver"
        cs = build / ("kytestore_chunkserver" if args.spdk_aio_disk_mib else "sdk_writer_mock_cs")
        subprocess.run([coordinator, "schema", "apply", f"--cluster-id={TEST_CLUSTER_ID}"], check=True, stdout=sys.stderr)
        port = stack.enter_context(running(coordinator))
        coordinator_addr = f"127.0.0.1:{port}"
        seed = f"--coordinator-endpoints={coordinator_addr}"
        subprocess.run([ms, "schema", "apply", seed], check=True, stdout=sys.stderr)
        procs = []

        def start(name, cmd, pattern, process_env=None):
            path = tmp / (name + ".log")
            log = stack.enter_context(path.open("w"))
            proc = subprocess.Popen(cmd, stdout=log, stderr=log, cwd=tmp, env=process_env)
            procs.append(proc)

            def stop():
                proc.terminate()
                try:
                    proc.wait(10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            stack.callback(stop)
            until = time.monotonic() + 45
            while time.monotonic() < until:
                if proc.poll() is not None:
                    break
                match = re.search(pattern, path.read_text(errors="replace"))
                if match:
                    return match.groups()
                time.sleep(.05)
            raise RuntimeError(f"{name} failed to start: {path.read_text(errors='replace')[-3000:]}")

        meta_port, = start("ms", [ms, "serve", "--port=0", seed], r"listening 127\.0\.0\.1 (\d+)")
        expected = set()
        for i in range(8):
            data = tmp / f"disk{i}"
            # The volatile fixture uses the file size for placement only. A production CS opens its own AIO image.
            create_image(data, args.spdk_aio_disk_mib or (1 << 20))
            owner = cpus[-1-i % len(cpus)]
            helper = cpus[(cpus.index(owner)-8) % len(cpus)]
            command = [cs, "0", f"--disk-data-dir={data}", f"--disk-meta-dir={tmp}/meta{i}",
                       f"--node-config-dir={tmp}/node{i}", "--format-spdk", seed, "--heartbeat-interval-seconds=30",
                       "--read-mib-per-second=0", "--write-mib-per-second=0", "--scrub-interval-us=0",
                       f"--cpu={owner}"]
            if owner != helper:
                command.append(f"--helper-cpus={helper}")
            disk_env = dict(env, KYTE_BENCH_RAM_WRITE_DELAY_US=str(args.slow_ram_disk_us)) if i == 0 else None
            expected.add(start(f"cs{i}", command, r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})", disk_env))

        def healthy():
            if any(p.poll() is not None for p in procs):
                raise RuntimeError("test server exited")
        wait_placement_disks(port, expected, healthy)
        count = writers * args.waves
        cmd = [build / "sdk_writer_bench", coordinator_addr, writers, count, size, args.append_kib, args.io_threads, args.lanes]
        sdk_env = dict(env, KYTE_BENCH_VERIFY_READ_RETRY_MS=str(args.verify_read_retry_ms))
        if args.max_inflight_rpcs is not None:
            sdk_env["KYTE_BENCH_MAX_INFLIGHT_RPCS"] = str(args.max_inflight_rpcs)
        if args.verify_data:
            sdk_env["KYTE_BENCH_VERIFY_DATA"] = args.verify_data
        if args.sync_before_close:
            sdk_env["KYTE_BENCH_SYNC_BEFORE_CLOSE"] = "1"
        if trace_path:
            sdk_env.update(LD_PRELOAD=str(build / "libappend_dispatch_probe.so"),
                           KYTE_BENCH_APPEND_TRACE=str(trace_path))
        with (tmp / "sdk.log").open("w") as sdk_log:
            result = subprocess.run(list(map(str, cmd)), stdout=subprocess.PIPE, stderr=sdk_log,
                                    text=True, cwd=tmp, env=sdk_env, timeout=600)
        if result.returncode:
            detail = [line for line in (tmp / "sdk.log").read_text().splitlines() if "photon:0" not in line]
            raise RuntimeError(f"SDK exited {result.returncode}: " + "\n".join(detail[-15:]))
        if trace_path and (not trace_path.is_file() or trace_path.stat().st_size < 64):
            raise RuntimeError("writer produced no dispatch events; check the SDK trace build option")
        row, = csv.DictReader(result.stdout.splitlines())
        # One 4+2 UAW Group spans four 64 MiB data units and owns two additional redo units.
        wanted = count * ((size + 255) // 256) * 8
        verification_end = time.monotonic()
        deadline = verification_end + 120
        while True:
            metrics = subprocess.check_output([ms, "metrics", seed, f"--endpoint=127.0.0.1:{meta_port}"], text=True)
            def counter(name):
                return int(re.search("^" + name + r" (\d+)$", metrics, re.M)[1])
            confirmed = counter("kytestore_metaserver_batched_seal_receipts_total")
            if confirmed > wanted:
                raise RuntimeError(f"excess Seal confirmations {confirmed}/{wanted}")
            if confirmed == wanted:
                # Check the due index independently of MS metrics, including unexpired worker leases.
                pending = sql(env, f"SELECT EXISTS (SELECT 1 FROM ms_task_chunk_lifecycle WHERE cluster_id={TEST_CLUSTER_ID} "
                                   "AND available_at_us IS NOT NULL)")
                if pending == "f":
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("MS still has outstanding work after reporting all expected Seal receipts")
            if time.monotonic() >= deadline:
                raise RuntimeError(f"missing durable confirmations {confirmed}/{wanted}")
            time.sleep(.05)
        wait_ms = round(1000 * (time.monotonic() - verification_end), 1)
        return dict(**row, worker_seals=confirmed,
                    postcheck_wait_ms=wait_ms)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--build", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--log-dir", type=Path, help="retain per-process logs for diagnosis")
    p.add_argument("--writers", default="1,2,4,8,16,32,64")
    p.add_argument("--spdk-aio-disk-mib", type=int,
                   help="use a real CS with a private disk image of this size per process")
    p.add_argument("--verify-read-retry-ms", type=int, default=0,
                   help="post-timing recovery window for each verification read, zero requires first-attempt success")
    p.add_argument("--sync-before-close", action="store_true", help="verify the explicit Sync EOF and record Sync P99")
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--waves", type=int, default=1)
    p.add_argument("--total-mib", type=int, default=2048, help="target logical MiB per trial, capped by the per-Blob maximum")
    p.add_argument("--max-blob-mib", type=int, default=4096)
    p.add_argument("--append-kib", type=int, default=512)
    p.add_argument("--io-threads", type=int, default=8)
    p.add_argument("--lanes", type=int, default=2, help="connection limit per disk")
    p.add_argument("--max-inflight-rpcs", type=int, help="shared physical RPC limit (uses the SDK default when omitted)")
    p.add_argument("--trace-dir", type=Path, help="new CSV per round/writer count; requires KYTE_TRACE_APPEND_DISPATCH")
    p.add_argument("--verify-data", choices=("ends", "all"), help="use position-specific bytes and check after Close")
    p.add_argument("--slow-ram-disk-us", type=int, default=0, help="delay each WritePages on the first volatile CS")
    args = p.parse_args()
    writers = list(map(int, args.writers.split(",")))
    if min(writers) < 1 or min(args.rounds, args.waves, args.total_mib, args.max_blob_mib) < 1:
        p.error("counts and sizes must be positive")
    if not 0 <= args.verify_read_retry_ms <= 60000:
        p.error("verification read retry window must be within 0..60000 milliseconds")
    if args.spdk_aio_disk_mib is not None and args.spdk_aio_disk_mib <= 0:
        p.error("SPDK AIO disk size must be positive")
    if args.lanes < 1 or (args.max_inflight_rpcs is not None and args.max_inflight_rpcs < 1) or args.slow_ram_disk_us < 0:
        p.error("positive lanes and permits required; delay must be nonnegative")
    if (args.slow_ram_disk_us and args.spdk_aio_disk_mib) or (args.verify_data == "all" and not args.spdk_aio_disk_mib):
        p.error("the delay is a RAM fixture option; full readback requires SPDK AIO")
    build = args.build.resolve()
    if args.trace_dir:
        if not (build / "libappend_dispatch_probe.so").is_file():
            p.error("build the append_dispatch_probe target before recording")
        args.trace_dir = args.trace_dir.resolve()
        args.trace_dir.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as out, TemporaryPostgres() as pg:
        writer = None
        for trial_id in range(1, args.rounds+1):
            for n in writers:
                size = min(args.max_blob_mib, max(1, (args.total_mib+n*args.waves-1)//(n*args.waves)))
                with private_database(pg.env) as env, tempfile.TemporaryDirectory(prefix="sdk-writers.") as tmp:
                    try:
                        trace = args.trace_dir / f"r{trial_id}-w{n}.csv" if args.trace_dir else None
                        sample = trial(build, args, n, size, env, Path(tmp), trace)
                        row = dict(round=trial_id, storage="spdk-aio" if args.spdk_aio_disk_mib else "volatile",
                                   spdk_aio_disk_mib=args.spdk_aio_disk_mib,
                                   verify_read_retry_ms=args.verify_read_retry_ms,
                                   verification=args.verify_data or "repeated ends",
                                   slow_ram_disk_us=args.slow_ram_disk_us,
                                   **sample)
                    finally:
                        if args.log_dir:
                            dest = args.log_dir / f"r{trial_id}-w{n}"
                            dest.mkdir(parents=True, exist_ok=True)
                            for log in Path(tmp).glob("*.log"):
                                shutil.copyfile(log, dest / log.name)
                if writer is None:
                    writer = csv.DictWriter(out, fieldnames=list(row), lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)
                out.flush()
                print(row, flush=True)


if __name__ == "__main__":
    main()
