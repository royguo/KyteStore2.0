#!/usr/bin/env python3
"""Common, serial benchmark trials with raw logs, hashes and machine-readable results."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile
import time

SUITES = {
    "chunkserver": "cs_bench",
    "metaserver": "metaserver_postgres_bench",
    "metastore": "metastore_bench",
    "cluster": None,
}

def main():
    if sys.argv[1:3] == ["metastore", "compare-ms"]:
        from metastore_ms_compare import main as compare_ms
        return compare_ms(sys.argv[3:])
    if sys.argv[1:2] == ["metastore"]:
        from metastore_bench import main as run_metastore
        return run_metastore(sys.argv[2:])
    p = argparse.ArgumentParser(description=__doc__, epilog="Use metastore --help for backend comparison options.")
    p.add_argument("suite", choices=SUITES)
    p.add_argument("--build-dir", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--backend", choices=("spdk-malloc", "spdk-aio"),
                   help="defaults to spdk-aio")
    p.add_argument("--data-dir", type=Path, help="scratch directory; required for AIO, otherwise defaults to output")
    p.add_argument("--mode", choices=("chunks", "shared", "scale", "repair", "scrub", "io-engines"), default="chunks")
    p.add_argument("--trials", type=int, default=3)
    p.add_argument("--warmup", type=int, help="unreported full warmup trials")
    p.add_argument("--channels", type=int, default=2)
    p.add_argument("--batch", type=int, default=64)
    p.add_argument("--threads", type=int, default=4)
    p.add_argument("--bytes", type=int, default=65536)
    p.add_argument("--iterations", type=int)
    p.add_argument("--workload", choices=("create", "create_contended", "delete", "prepare_group", "commit_group",
                                          "open_read", "open_write", "open_write_large", "close", "claim", "report",
                                          "work", "poll", "mixed", "seal_receipts", "reclaim", "reclaim_groups"),
                   default="mixed", help="MS workload. Seal receipt and reclamation workloads require one worker.")
    p.add_argument("--stage-profile", action="store_true",
                   help="write per-trial MS service timings for the selected foreground or work-queue operation")
    p.add_argument("--id-range", type=int, nargs=2, metavar=("BATCH", "LOW_WATERMARK"),
                   help="MS reservation size and refill threshold for range handoff measurements")
    p.add_argument("--sample-every", type=int, default=64)
    p.add_argument("--trace-timeout-ms", type=int, default=0, help="attach a unique slow trace to each timed RPC")
    trace = p.add_mutually_exclusive_group()
    trace.add_argument("--force-trace-one", action="store_true", help="trace one Append and one Read per trial")
    trace.add_argument("--force-trace-every", type=int, default=0, metavar="N", help="trace every Nth call of the first producer per operation; use one producer and --client-sample-every 1 for per-request Client stages")
    p.add_argument("--spdk-aio-interrupts", action="store_true", help="use completion events for the AIO data or scrub benchmark")
    p.add_argument("--scrub-pages", type=int, choices=range(1,65), metavar="1..64", help="pages per tick in the paired scrub benchmark")
    p.add_argument("--client-sample-every", type=int, default=64)
    p.add_argument("--report-interval", type=int, default=0)
    p.add_argument("--batch-pages", type=int, default=64)
    p.add_argument("--io-depth", type=int, default=32, help="maximum concurrent device IOs per disk owner")
    p.add_argument("--repair-mib", type=int, default=128)
    p.add_argument("--ec-shard-mib", type=int, default=8)
    p.add_argument("--repair-foreground", choices=("read", "append"), default="read")
    p.add_argument("--repair-window-pages", type=int, default=1024)
    p.add_argument("--repair-io-mib-per-second", type=int, default=128)
    args = p.parse_args()
    if not 0 <= args.trace_timeout_ms < 2**64:
        p.error("trace-timeout-ms must fit in an unsigned 64-bit integer")
    if not 0 <= args.force_trace_every < 2**64:
        p.error("force-trace-every must fit in an unsigned 64-bit integer")
    if args.warmup is None:
        args.warmup = 0 if args.mode == "repair" else 1
    if args.iterations is None:
        args.iterations = 1024 if args.suite == "metaserver" else 32
    if SUITES[args.suite] is None:
        p.exit(77, f"UNSUPPORTED: {args.suite} has no service data path yet; no performance result generated.\n")
    if args.trials < 1 or args.warmup < 0:
        p.error("trials >= 1 and warmup >= 0 required")
    if args.suite == "metaserver":
        if not (args.build_dir / SUITES["metaserver"]).is_file():
            p.error("build metaserver_postgres_bench with KYTE_ENABLE_POSTGRES=ON to run the MS benchmark")
        if not (1 <= args.threads <= 128 and 1 <= args.iterations <= 1000000):
            p.error("MS requires 1..128 threads and 1..1000000 logical operations")
        if args.id_range and not (0 <= args.id_range[1] < args.id_range[0] <= (1 << 64) - 1):
            p.error("expected 0 <= LOW_WATERMARK < BATCH <= UINT64_MAX")
        if args.stage_profile and args.workload in {"reclaim", "reclaim_groups", "seal_receipts"}:
            p.error("this workload writes its own aggregate measurements and does not support --stage-profile")
        from metaserver_postgres import run
        return run(args.build_dir, args.output, args.workload, args.threads, args.iterations, args.warmup, args.trials,
                   args.id_range, args.stage_profile)
    cache = (args.build_dir / "CMakeCache.txt").read_text()
    if "KYTE_ENABLE_FAULT_INJECTION:BOOL=ON" in cache or "KYTE_ENABLE_COVERAGE:BOOL=ON" in cache:
        p.error("performance runs require fault injection and coverage OFF")
    if args.backend is None:
        args.backend = "spdk-aio"
    if "KYTE_ENABLE_SPDK:BOOL=ON" not in cache:
        p.error("cs_bench requires KYTE_ENABLE_SPDK=ON")
    if args.backend == "spdk-aio" and args.data_dir is None:
        p.error("SPDK AIO requires --data-dir on the storage mount being measured")
    if args.spdk_aio_interrupts and (args.backend != "spdk-aio" or args.mode == "repair"):
        p.error("--spdk-aio-interrupts requires an AIO data or scrub benchmark")
    if args.mode == "io-engines":
        if "KYTE_ENABLE_IO_ENGINE_EXPERIMENTS:BOOL=ON" not in cache:
            p.error("io-engines requires KYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON")
        if args.backend != "spdk-aio" or args.spdk_aio_interrupts or args.warmup != 1:
            p.error("the engine comparison uses a polling AIO baseline and one warmup block")
        driver = Path(__file__).with_name("chunk_io_engines.py")
        return subprocess.run([sys.executable, str(driver), "--build", str(args.build_dir),
                               "--scratch", str(args.data_dir), "--output", str(args.output),
                               "--rounds", str(args.trials)]).returncode
    args.output.mkdir(parents=True, exist_ok=False)
    data_dir = args.data_dir.resolve(strict=True) if args.data_dir else args.output.resolve()
    if not data_dir.is_dir():
        p.error("data-dir must be an existing directory")
    if args.mode == "scrub":
        if args.backend != "spdk-aio":
            p.error("scrub benchmark requires SPDK AIO")
        from repair_scrub import run
        run(args.build_dir.resolve(),data_dir,args.output.resolve(),args.trials,args.warmup,args.scrub_pages,args.spdk_aio_interrupts)
        return 0
    if args.mode == "repair":
        if args.backend != "spdk-aio" or args.suite != "chunkserver":
            p.error("chunkserver repair requires SPDK AIO")
        driver = Path(__file__).with_name("replica_repair.py")
        command = [sys.executable, str(driver), "--build-dir", str(args.build_dir), "--data-dir", str(data_dir),
                   "--mib", str(args.repair_mib), "--ec-mib", str(args.ec_shard_mib), "--foreground", args.repair_foreground,
                   "--window-pages", str(args.repair_window_pages), "--io-mib-per-second", str(args.repair_io_mib_per_second)]
        if args.warmup:
            subprocess.run(command + ["--rounds", str(args.warmup), "--output", str(args.output / "warmup.json")], check=True)
        subprocess.run(command + ["--rounds", str(args.trials), "--output", str(args.output / "repair.json")], check=True)
        return 0
    binary = (args.build_dir / SUITES[args.suite]).resolve(strict=True)
    manifest = {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()}
    manifest.update(schema=1, kernel=platform.platform(), affinity=sorted(os.sched_getaffinity(0)),
                    timestamp=time.time(), data_verification="every read; disjoint expected append offsets",
                    lifecycle="volatile benchmark lifecycle; no durability measurement",
                    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(), commands=[])
    client = args.build_dir / "libkytestore_client.so"
    manifest["client_sha256"] = hashlib.sha256(client.read_bytes()).hexdigest()
    manifest["git_head"] = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    manifest["git_status"] = subprocess.check_output(["git", "status", "--porcelain"], text=True)
    rows = []
    try:
        for trial in range(-args.warmup, args.trials):
            with tempfile.TemporaryDirectory(prefix="bench-disk-", dir=data_dir) as disk:
                command = [str(binary), "loopback", "--directory", str(Path(disk).resolve())]
                for key in ("backend", "mode", "channels", "batch", "threads", "bytes", "iterations", "sample_every", "client_sample_every", "report_interval", "batch_pages", "io_depth", "trace_timeout_ms"):
                    command.extend(["--" + key.replace("_", "-"), str(getattr(args, key))])
                command.extend(["--metrics-output", str((args.output / f"trial-{trial}-stages.csv").resolve())])
                if args.force_trace_one:
                    command.extend(["--force-trace-one","1"])
                if args.force_trace_every:
                    command.extend(["--force-trace-every",str(args.force_trace_every)])
                if args.spdk_aio_interrupts:
                    command.extend(["--spdk-aio-interrupts","1"])
                manifest["commands"].append(command)
                result = subprocess.run(command, capture_output=True, text=True, timeout=180)
                (args.output / f"trial-{trial}.log").write_text(result.stdout + result.stderr)
                if result.returncode:
                    raise RuntimeError(f"trial {trial}: exit {result.returncode}; see raw log")
                lines = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout).splitlines()
                lines = [v for v in lines if v.startswith(("backend,", args.backend + ","))]
                samples = list(csv.DictReader(io.StringIO("\n".join(lines))))
                if len(samples) != 2:
                    raise RuntimeError("expected append and read samples")
                if trial >= 0:
                    rows.extend(dict(suite=args.suite, trial=trial + 1, **s) for s in samples)
                print(f"completed {'warmup' if trial < 0 else 'trial'} {trial + 1}", flush=True)
        with (args.output / "results.csv").open("w") as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n"); writer.writeheader(); writer.writerows(rows)
        manifest["status"] = "passed"
    finally:
        (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
