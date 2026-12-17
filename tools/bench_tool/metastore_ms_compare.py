"""Compare native MS service transactions on private, single-host PostgreSQL and FoundationDB servers."""
import argparse
from collections import defaultdict
from contextlib import ExitStack, contextmanager, nullcontext
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import shutil
import socket
from statistics import median
import subprocess
import sys
import tempfile
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/ut/integration"))
from postgres_fixture import private_database, sql
from temporary_postgres import TemporaryPostgres


class PrivateFdbProcess:
    """Own one loopback server, including its replacement after a crash."""
    def start(self, command, log):
        self.command, self.log = command, log
        self.child = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)

    def restart(self):
        self.child.kill()
        self.child.wait(timeout=10)
        self.start(self.command, self.log)

    def close(self):
        self.child.terminate()
        try:
            self.child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait()


@contextmanager
def fdb_server(data_dir, server, cli, commit_window_us=None, *, processes=()):
    """Configure a private SSD database. Three processes use independent simulated zones on one host."""
    members = processes or [PrivateFdbProcess()]
    if len(members) not in (1, 3):
        raise ValueError("use one FDB process or three local failure zones")
    redundancy = "single" if len(members) == 1 else "double"
    with tempfile.TemporaryDirectory(prefix="kyte-fdb-", dir=data_dir) as directory, ExitStack() as resources:
        root = Path(directory)
        reservations = [resources.enter_context(socket.socket()) for _ in members]
        for sock in reservations:
            sock.bind(("127.0.0.1", 0))
        addresses = [f"127.0.0.1:{s.getsockname()[1]}" for s in reservations]
        cluster = root / "fdb.cluster"
        cluster.write_text(f"kytebench:{uuid.uuid4().hex}@{','.join(addresses)}\n")
        cli_cmd = [cli, "-C", cluster, "--timeout", "30", "--exec"]
        knobs = {}
        if commit_window_us:
            for name in ("commit_transaction_batch_interval_min", "commit_transaction_batch_interval_from_idle"):
                knobs[name] = commit_window_us / 1_000_000
        arguments = [arg for name, value in knobs.items() for arg in (f"--knob-{name}", f"{value:.6f}")]
        log = resources.enter_context((root / "startup.log").open("w+"))
        for i, member in enumerate(members):
            member_dir = root if len(members) == 1 else root / f"member-{i}"
            traces = member_dir / "logs"
            traces.mkdir(parents=True)
            reservations[i].close()
            locality = [] if len(members) == 1 else ["--locality-zoneid", f"zone-{i}", "--locality-machineid", f"host-{i}"]
            member.start([server, "-p", addresses[i], "-C", cluster, "-d", member_dir / "data", "-L", traces,
                          "-m", "3GiB", "--cache-memory", "128MiB", *locality, *arguments], log)
            resources.callback(member.close)
        try:
            subprocess.run([*cli_cmd, f"configure new {redundancy} ssd"], check=True, timeout=45)
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline and all(member.child.poll() is None for member in members):
                result = subprocess.check_output([*cli_cmd, "status json"], text=True, timeout=35)
                status = json.loads(result)
                info = status.get("cluster", {})
                if status.get("client", {}).get("database_status", {}).get("available"):
                    config = info.get("configuration", {})
                    can_lose_zone = info.get("fault_tolerance", {}).get("max_zone_failures_without_losing_availability", 0)
                    if (config.get("redundancy_mode") == redundancy and str(config.get("storage_engine")).startswith("ssd")
                            and (len(members) == 1 or can_lose_zone >= 1)):
                        break
                time.sleep(0.25)
            else:
                raise RuntimeError(f"FDB SSD storage did not reach requested {redundancy} availability")
            cmdline = next(iter(info["processes"].values())).get("command_line", "")
            if any(f"--knob-{name}" not in cmdline for name in knobs):
                raise RuntimeError("FDB status omitted a requested commit timing setting")
            yield dict(os.environ, KYTE_BENCH_FDB_CLUSTER_FILE=str(cluster)), {
                "version": subprocess.check_output([server, "--version"], text=True).splitlines()[0],
                "redundancy": config["redundancy_mode"], "storage_engine": config["storage_engine"],
                "processes": len(info["processes"]), "cache_mib": 128, "knobs": knobs}
        except BaseException:
            log.seek(0)
            print(log.read()[-3000:], file=sys.stderr)
            raise


@contextmanager
def postgres_server():
    with TemporaryPostgres(shared_buffers_mib=128) as pg:
        with private_database(pg.env) as env:
            settings = sql(env, "SELECT current_setting('server_version'),current_setting('fsync'),"
                           "current_setting('synchronous_commit'),current_setting('full_page_writes'),"
                           "current_setting('shared_buffers')").split("|")
        if settings[1:4] != ["on", "on", "on"]:
            raise RuntimeError("PostgreSQL requires durable local commits")
        yield pg.env, dict(zip(("version", "fsync", "synchronous_commit", "full_page_writes", "shared_buffers"), settings))


class LocalPostgres:
    target = "metaserver_postgres_bench"

    def server(self, model):
        return postgres_server()

    def trial(self, env):
        return private_database(env)


class LocalFdb:
    target = "metastore_fdb_bench"

    def __init__(self, args, disk):
        self.disk = disk
        self.prefix = args.fdb_root.resolve(strict=True)
        self.cli = (self.prefix / "bin/fdbcli").resolve(strict=True)
        candidates = [self.prefix / path for path in ("sbin/fdbserver", "bin/fdbserver")]
        server = args.fdb_server or next((p for p in candidates if p.is_file()), None) or shutil.which("fdbserver")
        if not server:
            raise ValueError("supply --fdb-server or install fdbserver in the FDB prefix")
        self.server_path = Path(server).resolve(strict=True)

    def server(self, model):
        return fdb_server(self.disk, self.server_path, self.cli, model.commit_window_us)

    def trial(self, env):
        return nullcontext(dict(env, KYTE_BENCH_FDB_RUN_ID=uuid.uuid4().hex))


@dataclass(frozen=True)
class StoreModel:
    engine: str                 # Backend that provisions the private server and native workload driver.
    ready: str = "ordered"      # Claim discovery index used by the FDB adapter.
    prefetch_receipt: bool = False  # Read independent receipt dependencies together.
    batch_create: bool = False  # Coalesce independent creates in a single MS instance.
    split_group: bool = False   # Store the Group donor mask and shared revision separately from its placement.

    bulk_window: bool = False  # Apply bounded advisory discovery to cursorless batches as well as single tickets.
    commit_window_us: int = 0   # Minimum and idle Commit Proxy batching intervals in microseconds. Zero uses FDB defaults.
    create_version: bool = False  # Check fresh writes against this MS's last confirmed commit version.
    create_check: str = "four"  # Fresh Create uniqueness checks: issuer boundary, ordinary points, or certified snapshot.
    live_catalog: bool = False  # Use the production FDB catalog and its own policies in the trial keyspace.

    def environment(self):
        if self.engine != "fdb":
            return {}
        if self.live_catalog:
            return dict(KYTE_BENCH_FDB_LIVE="1")
        return dict(KYTE_BENCH_FDB_LIVE="0",
                    KYTE_BENCH_FDB_READY=self.ready,
                    KYTE_BENCH_FDB_CREATE_VERSION=str(int(self.create_version)),
                    KYTE_BENCH_FDB_CREATE_CHECK=self.create_check,
                    KYTE_BENCH_FDB_PREFETCH=str(int(self.prefetch_receipt)),
                    KYTE_BENCH_FDB_BULK_WINDOW=str(int(self.bulk_window)),
                    KYTE_BENCH_FDB_SPLIT_GROUP=str(int(self.split_group)),
                    KYTE_BENCH_FDB_BATCH_CREATE=str(int(self.batch_create)))


PROVISIONERS = {"postgres": lambda args, disk: LocalPostgres(), "fdb": LocalFdb}


MODELS = {
    "postgres": StoreModel("postgres"),
    "fdb": StoreModel("fdb", create_check="issuer"),
    "fdb-live": StoreModel("fdb", "window", prefetch_receipt=True, bulk_window=True, create_check="issuer",
                           live_catalog=True),
    "fdb-two-key": StoreModel("fdb", create_check="two"),
    "fdb-window": StoreModel("fdb", "window"),
    "fdb-sharded": StoreModel("fdb", "sharded"),
    "fdb-prefetch": StoreModel("fdb", "window", True),
    "fdb-bulk": StoreModel("fdb", "window", prefetch_receipt=True, bulk_window=True),
    "fdb-commit50us": StoreModel("fdb", "window", prefetch_receipt=True, bulk_window=True, commit_window_us=50),
    "fdb-create-version": StoreModel("fdb", "window", prefetch_receipt=True, bulk_window=True, commit_window_us=50,
                                     create_version=True),
    "fdb-create-two-read": StoreModel("fdb", "window", prefetch_receipt=True, bulk_window=True, commit_window_us=50,
                                      create_version=True, create_check="two"),
    "fdb-create-certified": StoreModel("fdb", "window", prefetch_receipt=True, bulk_window=True, commit_window_us=50,
                                       create_version=True, create_check="snapshot"),
    "fdb-create-certified-batch": StoreModel("fdb", "window", prefetch_receipt=True, bulk_window=True, commit_window_us=50,
                                             batch_create=True, create_check="snapshot"),
    "fdb-group": StoreModel("fdb", "window", prefetch_receipt=True, split_group=True),
    "fdb-batched": StoreModel("fdb", "window", True, True),
}


def append_rows(file, writer, rows, **identity):
    if not rows:
        raise RuntimeError(f"missing output for {identity}")
    if writer is None:
        writer = csv.DictWriter(file, fieldnames=[*identity, *rows[0]])
        writer.writeheader()
    writer.writerows(dict(identity, **r) for r in rows)
    file.flush()
    return writer


def write_summary(directory):
    trials = defaultdict(list)
    with (directory / "results.csv").open() as result:
        for row in csv.DictReader(result):
            trials[row["workload"], int(row["threads"]), row["model"], row["round"]].append(row)
    rates = defaultdict(list)
    retries = defaultdict(list)
    percentiles = defaultdict(list)
    for (workload, callers, model, _), rows in trials.items():
        key = workload, callers, model
        elapsed = {float(row["seconds"]) for row in rows}
        if len(elapsed) != 1 or min(elapsed) <= 0:
            raise ValueError("operation rows must share one positive trial duration")
        count = sum(int(r["count"]) for r in rows)
        rates[key].append(count / elapsed.pop())
        retries[key].append(sum(int(r["retries"]) for r in rows) / count)
        if workload != "mixed":
            percentiles[key].append(int(rows[0]["p99_us"]) / 1000)
    lines = ["# MetaStore comparison", "",
             "Medians over measured rounds. Throughput counts completed logical calls. "
             "The mixed workload has separate latency distributions in the raw CSV.", "",
             "| Workload | Callers | Model | Calls/s | Relative to PG | P99 (ms) | Retries/call |",
             "| --- | ---: | --- | ---: | ---: | ---: | ---: |"]
    for key, samples in sorted(rates.items()):
        wl, callers, model = key
        baseline = rates.get((wl, callers, "postgres"))
        ratio = f"{median(samples) / median(baseline):.2f}×" if baseline else "—"
        p99 = f"{median(percentiles[key]):.2f}" if percentiles[key] else "—"
        lines.append(f"| {wl} | {callers} | {model} | {median(samples):,.0f} | {ratio} | {p99} | {median(retries[key]):.2f} |")
    (directory / "summary.md").write_text("\n".join(lines) + "\n")


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True, help="existing Release build with PostgreSQL and benchmarks")
    parser.add_argument("--data-dir", type=Path, required=True, help="existing scratch directory on the disk to measure")
    parser.add_argument("--output", type=Path, required=True, help="new results directory")
    parser.add_argument("--fdb-root", type=Path, default=Path("/usr"), help="C client prefix with include, lib and bin/fdbcli")
    parser.add_argument("--fdb-server", type=Path, help="fdbserver executable (defaults to the FDB prefix or PATH)")
    parser.add_argument("--models", nargs="+", choices=MODELS, default=["postgres", "fdb"],
                        help="database adapters and physical designs to compare, in first-round order")
    parser.add_argument("--profile", action="store_true", help="write per-stage calls and native FDB wait counters")
    modes = ("create", "open_read", "close", "work", "mixed")
    parser.add_argument("--workloads", nargs="+", default=modes,
                        choices=(*modes, "claim", "report", "poll", "work_batch", "create_contended",
                                 "open_write", "open_write_large", "delete", "prepare_group", "commit_group"))
    parser.add_argument("--fdb-open-size-page", type=int, default=0, metavar="GROUPS",
                        help="after timing, sample physical writer sizes for every geometry with a map page of 1..256 Groups")
    parser.add_argument("--callers", nargs="+", type=int, default=[1, 8])
    parser.add_argument("--operations", type=int, default=256, help="logical calls per workload and trial")
    parser.add_argument("--preload-creates", type=int, default=0,
                        help="seed N existing names and receipts before opening fresh measured Create adapters")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=1, help="unreported full rounds")
    args = parser.parse_args(argv)
    if not 0 <= args.preload_creates <= 1000000 or (args.preload_creates and
            any(w not in ("create", "create_contended") for w in args.workloads)):
        parser.error("--preload-creates accepts 0..1000000 and requires Create workloads when nonzero")
    build, disk = (p.resolve(strict=True) for p in (args.build_dir, args.data_dir))
    if not disk.is_dir() or not 1 <= min(args.callers) <= max(args.callers) <= min(128, args.operations):
        parser.error("require a scratch directory and 1 <= callers <= min(128, operations)")
    if not 1 <= args.operations <= 1000000 or args.rounds < 1 or args.warmup < 0:
        parser.error("require 1..1000000 operations, positive rounds and nonnegative warmup")
    if any(len(set(items)) != len(items) for items in (args.callers, args.workloads, args.models)):
        parser.error("duplicate model, workload or caller count")
    cache = (build / "CMakeCache.txt").read_text()
    for option in ("CMAKE_BUILD_TYPE:STRING=Release", "KYTE_ENABLE_POSTGRES:BOOL=ON", "KYTE_BUILD_BENCHMARKS:BOOL=ON"):
        if option not in cache:
            parser.error(f"build directory requires {option}")
    if any(option + ":BOOL=ON" in cache for option in ("KYTE_ENABLE_COVERAGE", "KYTE_ENABLE_FAULT_INJECTION")):
        parser.error("performance runs require fault injection and coverage OFF")
    engines = {MODELS[m].engine for m in args.models}
    if not 0 <= args.fdb_open_size_page <= 256 or (args.fdb_open_size_page and "fdb" not in engines):
        parser.error("--fdb-open-size-page requires an FDB model and a page size of 1..256")
    backends = {engine: PROVISIONERS[engine](args, disk) for engine in sorted(engines)}
    configure = ["cmake", "-S", ROOT, "-B", build]
    if "fdb" in backends:
        configure.append(f"-DKYTE_BENCH_FDB_ROOT={backends['fdb'].prefix}")
    subprocess.run(configure, check=True)
    binaries = {name: build / backend.target for name, backend in backends.items()}
    subprocess.run(["cmake", "--build", build, "--target", *(p.name for p in binaries.values())], check=True)
    args.output.mkdir(parents=True, exist_ok=False)
    os.environ["KYTE_TEST_PG_DATA_ROOT"] = str(disk)
    manifest_path = args.output / "manifest.json"
    cpu_model = next((line.partition(":")[2].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                      if line.startswith("model name")), platform.machine())
    cgroup = Path("/sys/fs/cgroup")
    limits = {name: (cgroup / name).read_text().strip() for name in ("cpu.max", "memory.max") if (cgroup / name).exists()}
    manifest = dict(complete=False, started_utc=datetime.now(timezone.utc).isoformat(), host=platform.machine(),
                    kernel=platform.release(), cpu_model=cpu_model, cgroup_limits=limits,
                    filesystem=subprocess.check_output(["findmnt", "-n", "-o", "FSTYPE", "-T", disk], text=True).strip(),
                    cpu_affinity=sorted(os.sched_getaffinity(0)), disk=str(disk), operations=args.operations,
                    callers=args.callers, workloads=args.workloads, rounds=args.rounds, warmup=args.warmup,
                    git_revision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                    dirty=bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT)),
                    binary_sha256={k: hashlib.sha256(p.read_bytes()).hexdigest() for k, p in binaries.items()},
                    servers={}, model_servers={}, profile=args.profile, preload_creates=args.preload_creates,
                    models={m: vars(MODELS[m]) for m in args.models})
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    stage_output = (args.output / "stages.csv").open("x", newline="") if args.profile else nullcontext()
    with (args.output / "results.csv").open("x", newline="") as results, stage_output as stages:
        writer = stage_writer = None
        for rnd in range(1 - args.warmup, args.rounds + 1):
            offset = (rnd - 1) % len(args.models)
            for model_name in args.models[offset:] + args.models[:offset]:
                model = MODELS[model_name]
                backend = backends[model.engine]
                with backend.server(model) as (server_env, settings):
                    manifest["servers"].setdefault(model.engine, settings)
                    manifest["model_servers"][model_name] = settings
                    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
                    with backend.trial(server_env) as env, (args.output / f"round-{rnd}-{model_name}-contracts.log").open("w") as log:
                        subprocess.run([binaries[model.engine], "contracts", "8", "1"],
                                       env=dict(env, **model.environment()), stdout=log, stderr=log, check=True,
                                       timeout=60)
                    for callers in (args.callers if rnd % 2 else reversed(args.callers)):
                        for mode in args.workloads:
                            run = f"round-{rnd}-{model_name}-{callers}-{mode}"
                            print(run, flush=True)
                            stage_path = args.output / (run + ".stages.csv")
                            with backend.trial(server_env) as env, (args.output / (run + ".log")).open("w") as log:
                                env = dict(env, **model.environment(), KYTE_BENCH_PRELOAD_CREATES=str(args.preload_creates))
                                if args.profile:
                                    env["KYTE_BENCH_STAGE_FILE"] = str(stage_path.resolve())
                                else:
                                    env.pop("KYTE_BENCH_STAGE_FILE", None)
                                raw = subprocess.check_output([binaries[model.engine], mode, str(callers),
                                                               str(args.operations)], env=env, text=True,
                                                              stderr=log, timeout=1800)
                            rows = list(csv.DictReader(io.StringIO(raw)))
                            if not rows or sum(int(row["count"]) for row in rows) != args.operations:
                                raise RuntimeError(f"{run} returned incomplete results")
                            if rnd <= 0:
                                continue
                            identity = dict(round=rnd, engine=model.engine, model=model_name)
                            writer = append_rows(results, writer, rows, **identity)
                            if args.profile:
                                with stage_path.open() as inp:
                                    stage_writer = append_rows(stages, stage_writer, list(csv.DictReader(inp)),
                                                               **identity, workload=mode, threads=callers)
    if args.fdb_open_size_page:
        backend = backends["fdb"]
        model = next(MODELS[m] for m in args.models if MODELS[m].engine == "fdb")
        with backend.server(model) as (server_env, _), backend.trial(server_env) as env:
            with (args.output / "open-write-sizes.csv").open("w") as out:
                subprocess.run([binaries["fdb"], "open_write_sizes", "1", str(args.fdb_open_size_page)],
                               env=dict(env, **model.environment()), stdout=out, check=True)
    write_summary(args.output)
    manifest.update(complete=True, finished_utc=datetime.now(timezone.utc).isoformat())
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    return 0
