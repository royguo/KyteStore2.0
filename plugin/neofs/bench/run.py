"""Run a checked NeoFS workload in a disposable PostgreSQL + SPDK AIO cluster."""
import argparse
import json
import re
from contextlib import ExitStack
from pathlib import Path
import signal
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
from counters import Counters

INGEST_MODES = ("ingest", "ingest-local")


def reopen_pages(value):
    if value == "auto":
        return None
    pages = int(value)
    if not 0 <= pages < 2**32:
        raise argparse.ArgumentTypeError("choose auto or an unsigned 32-bit page count")
    return pages


def stop(process):
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def run(args, work):
    from cluster_chaos import Cluster
    from postgres_fixture import private_database
    from temporary_postgres import TemporaryPostgres

    with ExitStack() as stack:
        env = stack.enter_context(private_database(stack.enter_context(TemporaryPostgres()).env))
        # Keep locally generated import files inside the disposable run directory on failures.
        env["TMPDIR"] = str(work)
        env["NEOFS_BENCH_STREAM_READ_BYTES"] = str(args.stream_read_bytes)
        env["NEOFS_BENCH_RANDOM_RESCANS"] = str(args.random_rescans)
        env.pop("NEOFS_BENCH_ALL_APIS", None)
        env.pop("NEOFS_BENCH_NAMESPACE_ID", None)
        env.pop("NEOFS_BENCH_STREAM_ID", None)
        env["NEOFS_BENCH_EXTENT_CACHE"] = "1" if args.extent_cache == "on" else "0"
        env["NEOFS_BENCH_EXTENT_CACHE_MIB"] = str(args.extent_cache_mib)
        env["NEOFS_BENCH_SDK_CPUS"] = str(args.sdk_cpus)
        env["NEOFS_BENCH_SDK_MEMORY_MIB"] = str(args.sdk_memory_mib)
        budget = [f"--cpus={args.nm_cpus}", f"--memory-mib={args.nm_memory_mib}"]
        if args.all_apis:
            env["NEOFS_BENCH_ALL_APIS"] = "1"
        env.pop("NEOFS_BENCH_READ_BATCH", None)
        env.pop("NEOFS_BENCH_READ_HASH", None)
        env.pop("NEOFS_BENCH_LOOKUP_RPC_ITEMS", None)
        env.pop("NEOFS_BENCH_READ_RPC_ITEMS", None)
        if args.read_rpc_items is not None:
            env["NEOFS_BENCH_READ_RPC_ITEMS"] = str(args.read_rpc_items)
        if args.read_batch:
            env["NEOFS_BENCH_READ_BATCH"] = str(args.read_batch)
            if args.read_order == "hash":
                env["NEOFS_BENCH_READ_HASH"] = "1"
            if args.lookup_rpc_items is not None:
                env["NEOFS_BENCH_LOOKUP_RPC_ITEMS"] = str(args.lookup_rpc_items)
        env.pop("NEOFS_BENCH_RENAME_MANY", None)
        if args.rename_batch is not None:
            env["NEOFS_BENCH_RENAME_MANY"] = str(args.rename_batch)
        cluster = Cluster(args.core.resolve(), env, work, work, disk_count=4, second_metaserver=False,
                          default_chunks=True, image_mib=args.disk_mib,
                          disk_options=["--metrics-interval-seconds=1"] if args.metrics else [])
        stack.callback(cluster.close)
        cluster.bootstrap()
        geometry = [opt for opt in args.server_option
                    if opt.startswith(("--segments=", "--rpc-merge-filesize-upper-limit=",
                                       "--rpc_merge_filesize_upper_limit="))]
        subprocess.run([args.server.resolve(), "mkfs", *budget, "--coordinator=" + cluster.address,
                        f"--shards={args.shards}", f"--segment-bytes={args.segment_bytes}", *geometry],
                       env=env, check=True, timeout=45, stdout=subprocess.DEVNULL)
        out = stack.enter_context(args.report.open("x")) if args.report else sys.stdout

        def owners(label, pages, window=None):
            recording = Counters(cluster, env) if (args.scale or args.streams) and args.metrics else None
            if recording:
                before = recording.sample(True)
            active = []
            for shard in range(args.shards):
                log = work / f"neofs-{label}-{shard}.log"
                arguments = [args.server.resolve(), *budget, "--coordinator=" + cluster.address,
                             f"--shard={shard}", f"--shards={args.shards}",
                             f"--segment-bytes={args.segment_bytes}", *args.server_option]
                if pages is not None:
                    arguments.append(f"--cache-pages={pages}")
                if window is not None:
                    arguments.append(f"--read-window={window}")
                if label == "pack":
                    arguments.append("--pack-on-open=on")
                start = time.monotonic()
                with log.open("w") as f:
                    owner = subprocess.Popen(arguments, env=env, stdout=f, stderr=f)
                stack.callback(stop, owner)
                active.append(owner)
                while time.monotonic() < start + 90 and owner.poll() is None:
                    text = log.read_text(errors="replace")
                    if "NeoFS ready" in text:
                        break
                    time.sleep(0.02)
                else:
                    raise RuntimeError(f"shard {shard} failed to start")
                if args.scale or args.streams:
                    limits = {k: int(v) for k, v in re.findall(r"(cache_pages|read_window)=(\d+)", text)}
                    print(json.dumps(dict(event="ready", stage=label, shard=shard, cache=limits["cache_pages"],
                                          window=limits["read_window"],
                                          startup_ms=round(1000 * (time.monotonic()-start)))), file=out, flush=True)
            if recording:
                after = recording.sample(False)
                if any(after[key] < value for key, value in before.items()):
                    raise RuntimeError("service reset during startup measurement")
                print(json.dumps(dict(event="startup_io", stage=label, rpc=dict(after - before))), file=out, flush=True)
            return active

        def workload(command):
            if args.metrics:
                return Counters(cluster, env).measure(command, out, args.timeout, active)
            with subprocess.Popen(command, env=env, stdout=out) as client:
                try:
                    code = client.wait(timeout=args.timeout)
                    if code:
                        raise RuntimeError(f"benchmark returned {code}")
                finally:
                    stop(client)

        if args.streams:
            verify = "verify-random" if args.streams == "random" else "verify"
            for stage, pages in ((args.streams, args.cache_pages), (verify, args.reopen_cache_pages)):
                active = owners(stage, pages)
                if stage == "verify" and args.async_read:
                    jobs, depth, seconds = args.async_read
                    workload([args.client.resolve(), cluster.address, str(args.shards), str(jobs),
                              str(args.files), str(args.bytes), str(depth), str(seconds), "verify-async",
                              str(args.async_read_windows or 1), str(args.async_read_workers or 0)])
                many = stage == "verify" and args.range_batch > 1
                workload([args.client.resolve(), cluster.address, str(args.shards), str(args.threads),
                          str(args.files), str(args.bytes), str(args.range_batch if many else args.batch),
                          str(args.passes), "verify-many" if many else stage,
                          str(args.ingest_rpc_bytes or 0), str(args.ingest_rpc_files or 0)])
                for process in active:
                    stop(process)
            return
        if args.scale:
            oracle = work / "expected.ids"
            stages = [args.scale, *args.verify_windows]
            if args.pack:
                stages.extend(["pack", "reopen"])
            for stage in stages:
                first = stage == args.scale
                pages = args.cache_pages if first else args.reopen_cache_pages
                window = args.verify_windows[-1] if stage in ("pack", "reopen") else stage
                active = owners(stage, pages, None if first else window)
                workload([args.client.resolve(), cluster.address, str(args.shards), str(args.files), str(args.threads),
                          str(args.batch), args.scale if first else "verify", oracle, str(args.rounds), str(args.bytes),
                          str(args.stripes or args.shards), args.read_order])
                for shard, process in enumerate(active):
                    status = Path(f"/proc/{process.pid}/status").read_text().splitlines()
                    memory = {k: int(v.split()[0]) for k, v in (row.split(":", 1) for row in status)
                              if k in ("VmRSS", "VmHWM", "RssAnon")}
                    print(json.dumps(dict(event="process_kib", stage=stage, shard=shard, **memory)),
                          file=out, flush=True)
                    stop(process)
            return

        active = owners("workload", args.cache_pages)
        command = [args.client.resolve(), cluster.address, str(args.shards), str(args.threads), str(args.clients),
                   str(args.files), str(args.bytes), str(args.passes), str(args.rounds)]
        if args.neighbor_stride is not None:
            command.extend(["1", "1", str(args.neighbor_stride)])
            workload(command)
            return
        if args.batch > 1 or args.parallelism is not None:
            command.append(str(args.batch))
        if args.parallelism is not None:
            command.append(str(args.parallelism))
        workload(command)


def windows(value):
    result = [int(item) for item in value.split(",")]
    if any(n < 1 or n > 64 for n in result):
        raise argparse.ArgumentTypeError("read windows must be in 1..64")
    return result


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--core", type=Path, default=ROOT / "build-release-libcxx-ut",
                        help="core test binaries, defaults to build-release-libcxx-ut at the repository root")
    parser.add_argument("--server", type=Path, default=ROOT / "output/neofs/bin/neofs_metaserver")
    parser.add_argument("--client", type=Path)
    parser.add_argument("--async-read", type=int, nargs=3, metavar=("JOBS", "DEPTH", "SECONDS"),
                        help="run checked 4 KiB handle reads after reopen, before the full scan")
    parser.add_argument("--async-read-windows", type=int, help="consecutive timed windows on the same owners and SDK")
    parser.add_argument("--async-read-workers", type=int, help="SDK async read workers, limited by client resources")
    parser.add_argument("--stream-read-bytes", type=int, default=0,
                        help="also verify positioned stream reads of up to 4 MiB after ingest")
    parser.add_argument("--random-rescans", type=int, default=0,
                        help="verify 256 KiB scans after reopening randomly overwritten files (0..100)")
    parser.add_argument("--range-batch", type=int, default=1,
                        help="read 1..64 logical ranges per SDK call in --streams verification")
    parser.add_argument("--ingest-rpc-bytes", type=int, help="payload per --streams ingest RPC, 256 KiB..4 MiB")
    parser.add_argument("--ingest-rpc-files", type=int, help="file count per --streams ingest RPC, 1..256")
    parser.add_argument("--streams", choices=("append", "random", *INGEST_MODES),
                        help="append or ingest from callbacks (ingest) or local files (ingest-local), then reopen and verify")
    parser.add_argument("--scale", choices=("input", "hash", "ingest"), help="single-directory ingest and external ID verification")
    parser.add_argument("--read-order", choices=("input", "hash"), default="input",
                        help="group shuffled StatMany and whole-file PRead requests or scale verification reads")
    parser.add_argument("--read-rpc-items", type=int,
                        help="maximum items per read RPC with --streams random, --scale, --read-batch or --all-apis, 1..256")
    parser.add_argument("--lookup-rpc-items", type=int,
                        help="maximum names in one owner-local StatMany request with --read-batch, 1..256")
    parser.add_argument("--stripes", type=int, help="directory width for --scale, defaults to all formatted shards")
    parser.add_argument("--reopen-cache-pages", type=reopen_pages, default=0,
                        help="retained 8 KiB units after restart, auto for the owner default, 0 for cold verification")
    parser.add_argument("--pack", action="store_true", help="verify dense restart and normal reopen with the final read window")
    parser.add_argument("--verify-windows", type=windows, default=[1, 32], help="read windows for cold validation")
    parser.add_argument("--extent-cache", choices=("on", "off"), default="on",
                        help="reuse positioned-read mappings in the SDK (default on)")
    parser.add_argument("--extent-cache-mib", type=int, default=0,
                        help="SDK mapping cache in MiB, zero selects 1/8 of memory, ignored with --extent-cache off")
    parser.add_argument("--metrics", action="store_true", help="sample private MS and CS counters outside each timed phase")
    parser.add_argument("--report", type=Path, help="new JSON lines file, defaults to stdout")
    parser.add_argument("--shards", type=int, default=1)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--clients", type=int)
    parser.add_argument("--files", type=int, default=256)
    parser.add_argument("--parallelism", type=int, choices=range(1, 17), help="concurrent owner calls per SDK")
    parser.add_argument("--compare-commits", type=int, metavar="PAIRS",
                        help="run 64 vs 128 queued items in fresh clusters and report per-phase medians")
    rename = parser.add_mutually_exclusive_group()
    rename.add_argument("--batch-rename", action="store_true", help="use RenameMany with the regular --batch width")
    rename.add_argument("--rename-batch", type=int, help="pairs per RenameMany call, independent of --batch (1..65536)")
    parser.add_argument("--neighbor-stride", type=int,
                        help="one private directory per worker, rotate ownership for lookup/read/remove")
    parser.add_argument("--batch", type=int, help="names per create, lookup, read, overwrite and unlink call")
    parser.add_argument("--read-batch", type=int, help="add paired shuffled lookup/read phases at this width and --batch")
    parser.add_argument("--all-apis", action="store_true", help="measure each public SDK operation on a new filesystem")
    parser.add_argument("--bytes", type=int)
    parser.add_argument("--passes", type=int, default=12)
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--nm-cpus", type=int, default=4)
    parser.add_argument("--nm-memory-mib", type=int, default=1024)
    parser.add_argument("--sdk-cpus", type=int, default=4)
    parser.add_argument("--sdk-memory-mib", type=int, default=128)
    parser.add_argument("--cache-pages", type=int)
    parser.add_argument("--disk-mib", type=int, default=1024)
    parser.add_argument("--segment-bytes", type=int, default=4 << 30)
    parser.add_argument("--timeout", type=int,
                        help="wall seconds per client including metrics (default 600, per round for --all-apis --metrics)")
    parser.add_argument("--server-option", action="append", default=[], help="extra --flag=value for the owner")
    args = parser.parse_args(argv)
    # Each measured API waits for two fresh CS metric snapshots. Even a
    # fast client can spend several minutes per round outside timed work.
    if args.timeout is None:
        args.timeout = 600 * args.rounds if args.all_apis and args.metrics else 600
    if args.timeout < 1:
        parser.error("--timeout must be positive")
    for role, mib in (("nm", 512), ("sdk", 64)):
        if not 1 <= getattr(args, role + "_cpus") < 2**32:
            parser.error(f"--{role}-cpus must be a positive uint32")
        if not mib <= getattr(args, role + "_memory_mib") < 2**32:
            parser.error(f"--{role}-memory-mib requires at least {mib} MiB")
    if not 0 <= args.extent_cache_mib < 2**32:
        parser.error("--extent-cache-mib must be a nonnegative uint32")
    if args.extent_cache == "on" and args.extent_cache_mib > args.sdk_memory_mib - 56:
        parser.error("--extent-cache-mib must leave at least 56 MiB of SDK memory")
    if args.cache_pages is not None and args.cache_pages < 0:
        parser.error("--cache-pages cannot be negative")
    if args.batch_rename:
        if args.batch is None or args.batch <= 1:
            parser.error("--batch-rename requires --batch greater than 1")
        args.rename_batch = args.batch
    if args.bytes is None:
        args.bytes = 4096 if args.all_apis else 0
    if args.all_apis:
        if (args.scale or args.streams or args.compare_commits is not None or args.neighbor_stride is not None or
                args.read_batch or args.rename_batch is not None or not args.bytes or args.files > 65536):
            parser.error("--all-apis requires 1..65536 nonempty files and cannot be combined with another workload")
        if args.batch is None:
            args.batch = 16
    if args.async_read_windows is not None and (not args.async_read or not 1 <= args.async_read_windows <= 100):
        parser.error("--async-read-windows requires --async-read and 1..100 windows")
    if args.async_read_workers is not None and (not args.async_read or not 1 <= args.async_read_workers <= 32):
        parser.error("--async-read-workers requires --async-read and 1..32 workers")
    if args.async_read:
        jobs, depth, seconds = args.async_read
        if (args.streams not in (*INGEST_MODES, "append") or not 1 <= args.files <= 256 or
                args.bytes <= 0 or args.bytes % 4096 or not 1 <= jobs <= 64 or not 1 <= depth <= 64 or
                not 1 <= seconds <= 3600 or seconds * (args.async_read_windows or 1) >= args.timeout):
            parser.error("--async-read requires ingest or append, 1..256 aligned files, 1..64 jobs and depth, "
                         "and 1..3600 seconds per window with total duration below --timeout")
    if args.ingest_rpc_bytes is not None or args.ingest_rpc_files is not None:
        if args.streams not in INGEST_MODES:
            parser.error("--ingest-rpc-bytes and --ingest-rpc-files require --streams ingest or ingest-local")
        if args.ingest_rpc_bytes is not None and not (256 << 10) <= args.ingest_rpc_bytes <= (4 << 20):
            parser.error("use 262144..4194304 ingest RPC bytes")
        if args.ingest_rpc_files is not None and not 1 <= args.ingest_rpc_files <= 256:
            parser.error("use 1..256 files per ingest RPC")
    if not 0 <= args.stream_read_bytes <= (4 << 20) or (
            args.stream_read_bytes and (args.streams not in INGEST_MODES or args.files > 256)):
        parser.error("use --stream-read-bytes with --streams ingest or ingest-local, up to 4 MiB and 256 files")
    if not 0 <= args.random_rescans <= 100 or (args.random_rescans and args.streams != "random"):
        parser.error("use --random-rescans 1..100 with --streams random")
    if args.streams:
        if (args.scale or args.pack or args.stripes or args.rename_batch is not None or args.neighbor_stride is not None or
                args.parallelism is not None or args.read_batch or args.compare_commits is not None or
                args.rounds != 1 or args.clients not in (None, 1)):
            parser.error("--streams uses one SDK and a separate, fresh cluster")
        if not 1 <= args.bytes <= (2**63-1) // max(args.passes * args.files, 1):
            parser.error("use --bytes >= 1, with at most INT64_MAX total bytes across all passes")
        args.clients = 1
        if args.streams == "random" and (args.bytes % 4096 or args.bytes * args.files > 16 << 30 or
                                         args.files > 256 or args.range_batch != 1):
            parser.error("random needs aligned 4 KiB blocks, 1..256 files, at most 16 GiB and --range-batch 1")
        if args.streams == "append" and args.batch not in (None, 1):
            parser.error("append uses one file per worker task")
        if args.client is None:
            args.client = ROOT / "plugin/neofs/build-bench/neofs_streams"
    if not 1 <= args.range_batch <= 64 or (not args.streams and args.range_batch != 1):
        parser.error("use --range-batch with --streams and choose 1..64")
    if args.read_order != "input" and not (args.scale or args.read_batch):
        parser.error("--read-order requires --scale or --read-batch")
    if args.read_rpc_items is not None and (
            not (args.scale or args.read_batch or args.all_apis or args.streams == "random" or
                 args.async_read or args.stream_read_bytes) or
            not 1 <= args.read_rpc_items <= 256):
        parser.error("use --read-rpc-items with --streams random, --async-read, --stream-read-bytes, --scale, --read-batch or --all-apis "
                     "and choose 1..256")
    if args.lookup_rpc_items is not None and (not args.read_batch or not 1 <= args.lookup_rpc_items <= 256):
        parser.error("use --lookup-rpc-items with --read-batch and choose 1..256")
    if args.stripes is not None and (not args.scale or not 1 <= args.stripes <= args.shards):
        parser.error("use --stripes with --scale and 1..--shards")
    if args.client is None:
        args.client = ROOT / "plugin/neofs/build-bench" / ("neofs_scale" if args.scale else "neofs_bench")
    if args.clients is None:
        args.clients = 1 if args.scale else min(2, args.threads)
    if args.batch is None:
        args.batch = 4096 if args.scale == "ingest" else 64 if args.scale else 1
    if args.read_batch is not None and (args.scale or args.neighbor_stride or args.compare_commits or
                                        not 2 <= args.batch < args.read_batch <= 4096 or
                                        args.files % args.read_batch or args.files // args.read_batch < args.threads):
        parser.error("use regular mode, 2 <= batch < read-batch <= 4096 and an integral number of windows >= threads")
    if args.rename_batch is not None:
        if args.scale or args.neighbor_stride is not None:
            parser.error("batched rename requires the regular workload")
        if not 1 <= args.rename_batch <= 65536 or args.files % args.rename_batch:
            parser.error("use 1..65536 pairs per rename call and an integral number of calls")
    if args.neighbor_stride is not None:
        if args.scale or args.batch != 1 or args.parallelism or args.passes != 1:
            parser.error("neighbor mode uses single-file calls, --passes 1 and no scale or parallelism setting")
        if not 1 <= args.neighbor_stride < args.threads or args.shards > args.threads or args.files % args.threads:
            parser.error("use stride in [1, threads), threads >= shards and an equal file count per worker")
    if args.pack and not args.scale:
        parser.error("--pack requires --scale")
    if args.scale and (args.clients != 1 or args.parallelism is not None):
        parser.error("scale uses a single SDK with default batch parallelism")
    max_threads = 256 if args.neighbor_stride else 64
    if not 1 <= args.clients <= min(args.threads, 64) or args.threads > min(max_threads, args.clients * 16):
        parser.error(f"use 1 to {max_threads} threads, up to 64 clients and 1 to 16 threads per client")
    if not 1 <= args.shards <= 16 or (not args.streams and not 0 <= args.bytes <= 4096):
        parser.error("use 1 to 16 shards and 0 to 4096 bytes")
    limit = 4096 if args.scale == "ingest" or args.streams in INGEST_MODES else 64
    if not 1 <= args.batch <= limit:
        parser.error(f"use 1..{limit} files per batch")
    if not args.scale and not args.streams and (args.files % args.batch or args.files // args.batch < args.threads):
        parser.error("use an integral number of batches >= threads")
    if not 1 <= args.passes <= 100 or not 1 <= args.rounds <= 100000 or not 1 <= args.files <= 1000000:
        parser.error("choose 1..100 passes, 1..100000 rounds and at most a million files")
    if args.report and args.report.exists():
        parser.error("choose a new report path")
    if args.compare_commits is not None:
        if args.compare_commits < 1 or args.rounds != 1 or args.scale or args.neighbor_stride is not None:
            parser.error("commit comparison needs at least one pair, the regular workload and --rounds 1")
        if any(option.startswith("--commit-items=") for option in args.server_option):
            parser.error("commit comparison sets --commit-items for both runs")
        if args.segment_bytes < 2 << 20:
            parser.error("segments smaller than 2 MiB always use the 64-item limit")
    return args


def main():
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    args = parse_args()
    if not args.core.is_dir():
        raise SystemExit(f"Core build directory missing: {args.core}. Pass --core PATH to select a build.")
    sys.path[:0] = [str(ROOT / "tests/chaos"), str(ROOT / "tests/ut/integration")]
    if args.compare_commits is not None:
        compare_commits(args)
    else:
        run_once(args)


def run_once(args):
    with tempfile.TemporaryDirectory(prefix="neofs-bench-") as directory:
        try:
            run(args, Path(directory))
        except BaseException:
            for path in sorted(Path(directory).glob("*.log")):
                text = path.read_text(errors="replace")
                if path.name.startswith("neofs-"):
                    for line in [s for s in text.splitlines() if "NeoFS " in s or "WARN" in s or "ERROR" in s][-25:]:
                        print(line[:800], file=sys.stderr)
                print(path.name, text[-750:], file=sys.stderr)
            raise


def compare_commits(args):
    """Alternate which limit runs first, isolating every sample in a fresh cluster."""
    groups = {}
    with ExitStack() as stack:
        out = stack.enter_context(args.report.open("x")) if args.report else sys.stdout
        work = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="neofs-commit-pairs-")))
        for trial in range(1, args.compare_commits + 1):
            for limit in ((64, 128) if trial % 2 else (128, 64)):
                sample = argparse.Namespace(**vars(args))
                sample.metrics = True
                sample.report = work / f"{trial}-{limit}.jsonl"
                sample.server_option = [*args.server_option, f"--commit-items={limit}"]
                print(f"NeoFS trial {trial}/{args.compare_commits}, commit limit {limit}", file=sys.stderr)
                run_once(sample)
                rows = [json.loads(line) for line in sample.report.read_text().splitlines()]
                if len(rows) != 9 or len({row["phase"] for row in rows}) != 9:
                    raise RuntimeError("incomplete commit comparison")
                for row in rows:
                    print(json.dumps(dict(row, trial=trial, commit_items=limit)), file=out, flush=True)
                    rpc = row["rpc"]
                    groups.setdefault((row["phase"], limit), []).append((
                        row["entries_s"], row["p99_us"], row["appended"], row["read_calls"],
                        rpc.get("cs.read.requests", 0), rpc.get("ms.sync", 0)))
        fields = ("entries_s", "p99_us", "appended", "read_calls", "cs.read.requests", "ms.sync")
        for (phase, limit), samples in groups.items():
            if len(samples) != args.compare_commits:
                raise RuntimeError(f"missing {phase} sample")
            summary = dict(event="median", phase=phase, commit_items=limit, samples=len(samples))
            summary.update(zip(fields, map(statistics.median, zip(*samples))))
            print(json.dumps(summary), file=out, flush=True)


if __name__ == "__main__":
    main()
