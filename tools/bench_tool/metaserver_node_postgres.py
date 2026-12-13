"""Measure MS listeners and maintenance workers sharing one PostgreSQL catalog, with simulated CS replies."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import csv
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/ut/integration"))
from postgres_fixture import private_database, sql
from run_coordinator import TEST_CLUSTER_ID, Report, expect, running
from temporary_postgres import TemporaryPostgres


DISKS_PER_NODE = 16
FIRST_DISK_PORT = 23000


def cpu_list(value):
    cpus = {int(item) for item in value.split(",")}
    if not cpus <= os.sched_getaffinity(0):
        raise argparse.ArgumentTypeError("CPU outside the runner's affinity mask")
    return cpus


@contextmanager
def launch_affinity(cpus):
    # Children and their threads inherit this mask. Restore the driver before starting the next service.
    previous = os.sched_getaffinity(0)
    try:
        if cpus:
            os.sched_setaffinity(0, cpus)
        yield
    finally:
        if cpus:
            os.sched_setaffinity(0, previous)


def postgres_cpu(pid):
    # Linux accounts waited-for children on the postmaster; include its still-running backends as well.
    def ticks(process):
        fields = Path(f"/proc/{process}/stat").read_text().rsplit(")", 1)[1].split()
        return sum(int(v) for v in fields[11:15])
    # A backend that exits while /proc is read moves its totals to the postmaster. Retry that boundary
    # to avoid counting its CPU twice or omitting it. The fixture owns the entire instance.
    for _ in range(8):
        before = ticks(pid)
        children = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
        total = before
        for child in children:
            try:
                total += ticks(child)
            except (FileNotFoundError, ProcessLookupError):
                break
        else:
            if ticks(pid) == before:
                return total / os.sysconf("SC_CLK_TCK")
    raise RuntimeError("could not sample the private PostgreSQL process tree")


def host_cpu():
    """Return busy and hypervisor-stolen CPU seconds across all logical CPUs on this host."""
    with open("/proc/stat") as stats:
        ticks = list(map(int, stats.readline().split()[1:]))
    clock = os.sysconf("SC_CLK_TCK")
    return sum(ticks[i] for i in (0, 1, 2, 5, 6)) / clock, ticks[7] / clock


def sample_foreground(pid, pg_pid, clients, stop, rows, map_pid=None):
    """Count full windows with live writers and, when selected, an independent active reader."""
    tick_rate = os.sysconf("SC_CLK_TCK")

    def snapshot():
        drivers = {}
        for task in Path(f"/proc/{pid}/task").iterdir():
            try:
                line = (task / "stat").read_text()
            except (FileNotFoundError, ProcessLookupError):
                return None
            before, _, fields = line.rpartition(")")
            if before.partition("(")[2] == "ms-bench-driver":
                fields = fields.split()
                drivers[task.name] = int(fields[11]) + int(fields[12])
        if len(drivers) != clients:
            return None
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        total = (int(fields[11]) + int(fields[12])) / tick_rate
        driver = sum(drivers.values()) / tick_rate
        values = (total - driver, postgres_cpu(pg_pid), driver, *host_cpu())
        if map_pid is not None:
            fields = Path(f"/proc/{map_pid}/stat").read_text().rsplit(")", 1)[1].split()
            if fields[0] == "Z":
                return None
            values += ((int(fields[11]) + int(fields[12])) / tick_rate,)
        return time.monotonic(), drivers.keys(), values

    previous = None
    index = 0
    labels = ("ms", "pg", "driver", "host_busy", "stolen", "map_driver")
    while not stop.is_set():
        try:
            current = snapshot()
        except (FileNotFoundError, ProcessLookupError):
            return
        if current and previous and previous[1] == current[1]:
            elapsed = current[0] - previous[0]
            index += 1
            for label, end, start in zip(labels, current[2], previous[2]):
                rows.append(dict(phase="window_" + label + "_cores", completed=index,
                                 seconds=elapsed, per_second=(end - start) / elapsed, p50_us="", p99_us=""))
        previous = current
        stop.wait(1)


def register_storage_nodes(port, nodes):
    count = nodes * DISKS_PER_NODE
    for i in range(count):
        disk = Report(f"{1 + i // DISKS_PER_NODE:032x}", f"{256 + i:032x}", FIRST_DISK_PORT + i,
                      f"{1024 + i:032x}", period=3600)
        expect(port, disk.fields())
    # Validate every placement candidate before starting the timed MS workload.
    seen, cursor = 0, ""
    while True:
        entries = expect(port, ["LIST", cursor, 64])[7]
        for node, disk, _, endpoint_port, _, eligible, lease in entries:
            if (node != f"{1 + seen // DISKS_PER_NODE:032x}" or disk != f"{256 + seen:032x}" or
                    endpoint_port != FIRST_DISK_PORT + seen or not eligible or lease <= 0):
                raise RuntimeError(f"unexpected registered disk at index {seen}")
            seen += 1
            cursor = disk
        if len(entries) < 64:
            break
    if seen != count:
        raise RuntimeError(f"registered {count} disks but discovered {seen}")


def run_trial(build, env, options, pg_pid):
    coordinator = build / "kytestore_coordinator"
    subprocess.run([coordinator, "schema", "apply", f"--cluster-id={TEST_CLUSTER_ID}"], env=env, check=True)
    with patch.dict(os.environ, env), running(coordinator) as port, ExitStack() as fixtures:
        register_storage_nodes(port, options.storage_nodes)
        command = [build / "metaserver_node_bench", f"127.0.0.1:{port}", options.workload,
                   str(options.clients), str(options.blobs), str(options.stripe_kib)]
        if options.physical_max_inflight is not None or options.group_window is not None:
            command.append(str(options.physical_max_inflight or 128))
        if options.group_window is not None:
            command.append(str(options.group_window))
        if options.expected_mib is not None:
            command.append(str(options.expected_mib))
        # Vary only the MS. The independently started Coordinator retains its normal database pool.
        benchmark_env = env.copy()
        if options.workload.startswith("reclaim-"):
            benchmark_env.update(KYTE_BENCH_RECLAIM_BLOBS=str(options.reclaim_blobs),
                                 KYTE_BENCH_RECLAIM_LEASE_MS=str(options.reclaim_lease_ms))
        if options.reclaim_full_writers:
            benchmark_env["KYTE_BENCH_RECLAIM_FULL_WRITERS"] = "1"
        if options.concurrent_map_groups:
            manifest = Path(fixtures.enter_context(tempfile.TemporaryDirectory(prefix="ms-rpc-maps-"))) / "maps"
            benchmark_env.update(KYTE_BENCH_CONCURRENT_MAP_MANIFEST=str(manifest),
                                 KYTE_BENCH_CONCURRENT_MAP_GROUPS=str(options.concurrent_map_groups))
        benchmark_env["KYTE_BENCH_MS_INSTANCES"] = str(options.ms_instances)
        benchmark_env["KYTE_BENCH_MS_CLAIM_WORKERS"] = str(options.physical_claim_workers)
        if options.tail_syncs != 1:
            benchmark_env["KYTE_BENCH_TAIL_SYNCS"] = str(options.tail_syncs)
        if options.verify_session_gc:
            benchmark_env["KYTE_BENCH_VERIFY_SESSION_GC"] = "1"
        if options.sync_before_close:
            benchmark_env["KYTE_BENCH_SYNC_BEFORE_CLOSE"] = "1"
        if options.groups_per_blob is not None:
            benchmark_env["KYTE_BENCH_GROUPS_PER_BLOB"] = str(options.groups_per_blob)
        if options.read_opens_per_blob:
            benchmark_env["KYTE_BENCH_READ_OPENS"] = str(options.read_opens_per_blob)
        if options.warmup_blobs:
            benchmark_env["KYTE_BENCH_WARMUP_BLOBS"] = str(options.warmup_blobs)
        if options.rpc_workers is not None:
            benchmark_env["KYTE_BENCH_MS_RPC_WORKERS"] = str(options.rpc_workers)
        if options.ms_pool_size is not None:
            benchmark_env["KYTE_PG_POOL_SIZE"] = str(options.ms_pool_size)
        if options.driver_cpus:
            benchmark_env["KYTE_BENCH_DRIVER_CPUS"] = ",".join(map(str, sorted(options.driver_cpus)))
        if options.arrival_blobs_per_second is not None:
            benchmark_env["KYTE_BENCH_BLOB_ARRIVALS_PER_SECOND"] = str(options.arrival_blobs_per_second)
        benchmark_env["KYTE_BENCH_DISK_DELAY_US"] = str(options.disk_delay_us)
        # This private primary also serves the Coordinator. Capture the entire trial including MS startup and verification.
        wal_position = "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')"
        wal_before = int(sql(env, wal_position))
        with launch_affinity(options.ms_cpus):
            process = subprocess.Popen(command, env=benchmark_env, stdout=subprocess.PIPE,
                                       stdin=subprocess.PIPE if options.concurrent_map_groups else None, text=True)
        with process as proc, ExitStack() as monitor:
            lines, window_rows = [], []
            stop = threading.Event()
            sampler = None
            reader = None
            timer = threading.Timer(240 + 240 * options.verify_session_gc + options.blobs * 128 // 5000 +
                                    options.blobs // (options.arrival_blobs_per_second or options.blobs), proc.kill)
            timer.start()
            try:
                for line in proc.stdout:
                    if line.startswith("map_server_ready,"):
                        port = line.strip().split(",")[1]
                        reader = monitor.enter_context(subprocess.Popen(
                            [build / "metaserver_map_rpc_bench", port, manifest, str(options.map_clients),
                             str(options.map_calls)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
                        if reader.stderr.readline().strip() != "begin_reads":
                            raise RuntimeError("concurrent map verification failed during warmup")
                        proc.stdin.write("start\n")
                        proc.stdin.flush()
                        continue
                    if line.strip() == "writer_verified":
                        result, error = reader.communicate(timeout=240)
                        if reader.returncode or error.strip() != "end_reads":
                            raise RuntimeError(f"concurrent map verification failed: {error}")
                        count, seconds, rate, p50, p99 = result.strip().split(",")
                        if int(count) != options.map_calls:
                            raise RuntimeError("incomplete concurrent map count")
                        window_rows.append(dict(phase="verified_map_reads", completed=count, seconds=seconds,
                                                per_second=rate, p50_us=p50, p99_us=p99))
                        proc.stdin.write("done\n")
                        proc.stdin.flush()
                        continue
                    lines.append(line)
                    if line.startswith("phase,"):
                        started = postgres_cpu(pg_pid)
                        host_start = host_cpu()
                        if options.cpu_windows:
                            executor = monitor.enter_context(ThreadPoolExecutor(max_workers=1))
                            sampler = executor.submit(sample_foreground, proc.pid, pg_pid, options.clients,
                                                      stop, window_rows, reader.pid if reader else None)
                    if line.startswith("foreground_finished,"):
                        stop.set()
                        foreground_cpu = postgres_cpu(pg_pid) - started
                        busy, steal = host_cpu()
                        foreground_elapsed = float(line.split(",")[2])
                    if line.startswith("complete_seals,"):
                        pg_seconds = postgres_cpu(pg_pid) - started
                        elapsed = float(line.split(",")[2])
                if proc.wait() != 0:
                    raise subprocess.CalledProcessError(proc.returncode, command)
            finally:
                timer.cancel()
                stop.set()
                if proc.poll() is None:
                    proc.kill()
                if reader and reader.poll() is None:
                    reader.kill()
                if sampler:
                    sampler.result()
        wal_bytes = int(sql(env, wal_position)) - wal_before
        table_bytes, index_bytes = map(int, sql(env,
            "SELECT sum(pg_table_size(c.oid)), sum(pg_indexes_size(c.oid)) FROM pg_class c "
            "WHERE c.relnamespace=current_schema()::regnamespace AND c.relkind='r' AND left(c.relname,3)='ms_'"
        ).split("|"))
        # A verified physical Seal drain can still leave session expiry and GC work in the catalog.
        catalog_rows, gc_rows = map(int, sql(env,
            "SELECT (SELECT count(*) FROM ms_task_catalog_maintenance), (SELECT count(*) FROM ms_task_gc)"
        ).split("|"))
    rows = list(csv.DictReader(lines)) + window_rows
    for phase, value in (("trial_wal_bytes", wal_bytes), ("ms_table_bytes", table_bytes),
                         ("ms_index_bytes", index_bytes), ("catalog_maintenance_rows", catalog_rows),
                         ("gc_rows", gc_rows)):
        rows.append(dict(phase=phase, completed=value, seconds="", per_second="", p50_us="", p99_us=""))
    if options.workload.startswith("reclaim-"):
        return rows
    pg_tail = "pg_post_publication_cpu_cores" if options.workload == "publish" else "pg_drain_cpu_cores"
    for phase, cpu, seconds in (("host_foreground_busy_cores", busy - host_start[0], foreground_elapsed),
                                ("host_foreground_stolen_cores", steal - host_start[1], foreground_elapsed),
                                ("pg_cpu_cores", pg_seconds, elapsed),
                                ("pg_foreground_cpu_cores", foreground_cpu, foreground_elapsed),
                                (pg_tail, pg_seconds - foreground_cpu, elapsed - foreground_elapsed)):
        rows.append(dict(phase=phase, completed="", seconds=cpu, per_second=cpu / seconds, p50_us="", p99_us=""))
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workload", choices=("phases", "mixed", "publish", "reclaim-prefix", "reclaim-suffix"), required=True)
    parser.add_argument("--clients", type=int, required=True)
    parser.add_argument("--blobs", type=int, required=True)
    parser.add_argument("--storage-nodes", type=int, default=8,
                        help="register this many storage nodes with 16 simulated disks each")
    parser.add_argument("--reclaim-blobs", type=int, choices=range(1, 129), default=4,
                        help="closed Blobs to retire concurrently with foreground Close RPCs on a reclaim workload")
    parser.add_argument("--reclaim-full-writers", action="store_true",
                        help="pace full writer lifecycles and release victims throughout the same foreground window")
    parser.add_argument("--reclaim-lease-ms", type=int, default=2000,
                        help="claim lease during a reclaim workload, in milliseconds")
    parser.add_argument("--verify-session-gc", action="store_true",
                        help="after checking physical Seals, wait for all writer Session bodies and tickets to drain")
    parser.add_argument("--cpu-windows", action="store_true", help="sample live MS, PostgreSQL and driver CPU each second")
    parser.add_argument("--tail-syncs", type=int, default=1,
                        help="publish the last Group in this many stripe-aligned Sync steps on the publish workload")
    parser.add_argument("--sync-before-close", action="store_true",
                        help="publish the writer EOF by Sync before measuring Close on the mixed workload")
    parser.add_argument("--read-opens-per-blob", type=int, default=0,
                        help="verify the just-published full map with this many independent OpenRead RPCs")
    parser.add_argument("--concurrent-map-groups", type=int, default=0,
                        help="open independently verified warm maps of this many Groups while writers run")
    parser.add_argument("--map-clients", type=int, default=160, help="concurrent readers on the same MS listener")
    parser.add_argument("--map-calls", type=int, default=340000, help="total concurrent map reads to verify")
    parser.add_argument("--warmup-blobs", type=int, default=0,
                        help="finish these extra Blobs and drain their tickets before timing")
    parser.add_argument("--groups-per-blob", type=int,
                        help="fill each writer Blob with this many 256 MiB Groups (default 16)")
    parser.add_argument("--stripe-kib", choices=(256, 512), type=int, default=512)
    parser.add_argument("--physical-max-inflight", "--physical-workers", choices=range(1, 257), type=int)
    parser.add_argument("--physical-claim-workers", type=int, choices=range(1, 17), default=1)
    parser.add_argument("--disk-delay-us", type=int, default=0, help="simulated latency per physical CS packet")
    parser.add_argument("--rpc-workers", choices=range(1, 129), type=int, help="MS foreground RPC workers")
    parser.add_argument("--ms-instances", choices=range(1, 5), default=1, type=int,
                        help="MS service instances sharing one cluster in the instrumented process")
    parser.add_argument("--ms-pool-size", type=int, help="MS PostgreSQL connection pool size")
    parser.add_argument("--pg-cpus", type=cpu_list, help="comma-separated CPU IDs for the private PostgreSQL primary")
    parser.add_argument("--ms-cpus", type=cpu_list, help="comma-separated CPU IDs for MS service threads")
    parser.add_argument("--driver-cpus", type=cpu_list, help="CPU IDs for load threads, which otherwise inherit MS CPUs")
    parser.add_argument("--arrival-blobs-per-second", type=int, help="offer writer Blobs at a fixed rate")
    parser.add_argument("--pg-shared-buffers-mib", type=int, default=TemporaryPostgres.DEFAULT_SHARED_BUFFERS_MIB)
    parser.add_argument("--pg-max-wal-mib", type=int, default=TemporaryPostgres.DEFAULT_MAX_WAL_MIB)
    parser.add_argument("--group-window", choices=range(65), type=int)
    parser.add_argument("--expected-mib", type=int, help="Blob size hint in MiB, requires an explicit group window")
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if args.reclaim_full_writers and not (args.workload.startswith("reclaim-") and args.arrival_blobs_per_second):
        parser.error("--reclaim-full-writers requires a paced reclamation workload")
    if args.workload.startswith("reclaim-") and (args.ms_instances != 1 or
                                                  not 1 <= args.reclaim_lease_ms <= 86400000 or args.cpu_windows):
        parser.error("reclamation uses a single MS, a bounded claim lease and per-phase queue samples")
    if not 8 <= args.storage_nodes <= (65536 - FIRST_DISK_PORT) // DISKS_PER_NODE:
        parser.error("EC_UAW 4+2 needs eight distinct nodes and each simulated disk needs a valid endpoint port")
    if args.groups_per_blob is not None and (args.workload == "phases" or not 1 <= args.groups_per_blob <= 512):
        parser.error("mixed and publish support 1..512 Groups per Blob, up to 128 GiB")
    if args.expected_mib is not None and (args.group_window is None or not 0 <= args.expected_mib <= 128 * 1024):
        parser.error("a size hint requires a group window and must be between zero and 131072 MiB")
    if not 0 <= args.disk_delay_us <= 1_000_000:
        parser.error("disk latency must be between 0 and 1000000 microseconds")
    if not 1 <= args.tail_syncs <= 512 or (args.tail_syncs != 1 and
            (args.workload != "publish" or (256 * 1024) % (args.tail_syncs * args.stripe_kib))):
        parser.error("publish tail steps must evenly divide a Group into whole stripes")
    if args.workload == "publish" and args.group_window == 0:
        parser.error("publish measures private Groups and requires a positive window")
    if args.concurrent_map_groups and (not 1 <= args.concurrent_map_groups <= 512 or args.workload != "mixed" or
                                      not args.warmup_blobs or args.ms_instances != 1):
        parser.error("concurrent map reads require 1..512 Groups, warmup Blobs and one mixed MS")
    if not 1 <= args.map_clients <= 512 or not args.map_clients <= args.map_calls <= 10_000_000:
        parser.error("invalid concurrent map reader count or call count")
    if args.verify_session_gc and args.workload != "mixed":
        parser.error("--verify-session-gc requires the mixed workload")
    if args.sync_before_close and args.workload != "mixed":
        parser.error("--sync-before-close requires the mixed workload")
    if args.ms_pool_size is not None and args.ms_pool_size < 1:
        parser.error("MS PostgreSQL pool size must be positive")
    if args.arrival_blobs_per_second is not None and (
            args.workload == "phases" or not 1 <= args.arrival_blobs_per_second <= 2**32 - 1):
        parser.error("mixed and publish accept a positive 32-bit arrival rate")
    if args.pg_shared_buffers_mib < 1 or args.pg_max_wal_mib < 32:
        parser.error("the private PostgreSQL primary needs at least 1 MiB of buffers and two 16 MiB WAL segments")
    if not 0 <= args.read_opens_per_blob <= 256 or (args.read_opens_per_blob and args.workload != "mixed"):
        parser.error("reader traffic requires the mixed workload and 0..256 read opens per Blob")
    if not 0 <= args.warmup_blobs <= 128 or (args.warmup_blobs and args.workload == "phases"):
        parser.error("warmup requires 0..128 Blobs on mixed or publish")
    if args.rounds < 1 or not 1 <= args.clients <= 128 or not 1 <= args.blobs <= 16384:
        parser.error("expected positive rounds, 1..128 clients and 1..16384 Blobs")
    build, output = args.build.resolve(), args.output.resolve()
    # The operator can select a disk-backed directory with KYTE_TEST_PG_DATA_ROOT.
    with output.open("x") as results, ExitStack() as services:
        with launch_affinity(args.pg_cpus):
            connections = max(100, ((args.ms_pool_size or 0) + 2 * args.physical_claim_workers) * args.ms_instances + 32)
            pg = services.enter_context(TemporaryPostgres(shared_buffers_mib=args.pg_shared_buffers_mib,
                                                         max_wal_mib=args.pg_max_wal_mib, max_connections=connections))
        writer = None
        for trial in range(1, args.rounds + 1):
            with private_database(pg.env) as env:
                rows = run_trial(build, env, args, int((pg.data / "postmaster.pid").read_text().splitlines()[0]))
            for row in rows:
                entry = dict(round=trial, workload=args.workload, clients=args.clients, blobs=args.blobs,
                             storage_nodes=args.storage_nodes, disks_per_node=DISKS_PER_NODE,
                             stripe_kib=args.stripe_kib, pg_shared_buffers_mib=args.pg_shared_buffers_mib,
                             pg_max_wal_mib=args.pg_max_wal_mib, **row)
                if args.workload.startswith("reclaim-"):
                    entry.update(reclaim_blobs=args.reclaim_blobs, reclaim_lease_ms=args.reclaim_lease_ms,
                                 reclaim_full_writers=int(args.reclaim_full_writers))
                entry["physical_claim_workers"] = args.physical_claim_workers
                entry["disk_delay_us"] = args.disk_delay_us
                if args.groups_per_blob is not None:
                    entry["groups_per_blob"] = args.groups_per_blob
                if args.physical_max_inflight is not None:
                    entry["physical_max_inflight"] = args.physical_max_inflight
                if args.rpc_workers is not None:
                    entry["rpc_workers"] = args.rpc_workers
                entry["ms_instances"] = args.ms_instances
                if args.workload == "publish":
                    entry["tail_syncs"] = args.tail_syncs
                if args.concurrent_map_groups:
                    entry.update(concurrent_map_groups=args.concurrent_map_groups, map_clients=args.map_clients,
                                 map_calls=args.map_calls)
                if args.sync_before_close:
                    entry["sync_before_close"] = True
                if args.ms_pool_size is not None:
                    entry["ms_pool_size"] = args.ms_pool_size
                for key in ("pg_cpus", "ms_cpus", "driver_cpus"):
                    if cpus := getattr(args, key):
                        entry[key] = ",".join(map(str, sorted(cpus)))
                if args.read_opens_per_blob:
                    entry["read_opens_per_blob"] = args.read_opens_per_blob
                if args.warmup_blobs:
                    entry["warmup_blobs"] = args.warmup_blobs
                if args.arrival_blobs_per_second is not None:
                    entry["arrival_blobs_per_second"] = args.arrival_blobs_per_second
                if args.group_window is not None:
                    entry["group_window"] = args.group_window
                if args.expected_mib is not None:
                    entry["expected_mib"] = args.expected_mib
                if writer is None:
                    writer = csv.DictWriter(results, fieldnames=list(entry), lineterminator="\n")
                    writer.writeheader()
                writer.writerow(entry)
            results.flush()


if __name__ == "__main__":
    main()
