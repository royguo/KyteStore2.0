"""Run concurrent public SDK clients against a single, faulted real-process cluster for a wall-clock interval."""
from collections import Counter
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import random
import re
import shutil
import signal
import subprocess
import tempfile
import time
import traceback

from cluster_chaos import Cluster, LAYOUTS
from postgres_fixture import private_database, sql
from run_coordinator import wait_placement_disks
from temporary_postgres import TemporaryPostgres


FAULTS = ("restart_coordinator", "restart_ms", "restart_disk", "slow_disk", "return_disk", "restart_postgres", "disk_and_ms_failover")
SPACE = re.compile(rb"disk_space seq=(\d+) logical_used_bytes=(\d+) logical_capacity_bytes=\d+ physical_used_bytes=(\d+) "
                   rb"physical_known=(\d+) reclaim_pending=(\d+) usable_bytes=(\d+) free_bytes=(\d+)")
INVENTORY = re.compile(rb"metrics_metadata seq=(\d+) records=(\d+) preparing=(\d+) locators=(\d+)")


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def save(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


@contextmanager
def paused(proc):
    proc.send_signal(signal.SIGSTOP)
    try:
        os.waitid(os.P_PID, proc.pid, os.WSTOPPED | os.WNOWAIT)
        yield
    finally:
        proc.send_signal(signal.SIGCONT)


class Actor:
    def __init__(self, cluster, root, layout, seed, cache_mib):
        self.cluster, self.layout, self.seed = cluster, layout, seed
        self.root = root / f"actor-{seed}"
        self.root.mkdir()
        self.success, self.errors = Counter(), Counter()
        self.epochs = 0
        self.cache_mib, self.cache_hit_bytes = cache_mib, 0
        self.last_epoch = time.monotonic()
        self.model = self.root / "model"
        self.log = self.root / "calls.log"
        self.offset = 0
        with self.log.open("wb") as output, (self.root / "run.log").open("wb") as errors:
            self.proc = subprocess.Popen(self.command("run"), env=cluster.env, stdout=output, stderr=errors)
        self.finishing = False

    def command(self, mode):
        return [self.cluster.build / "cluster_soak_client", self.cluster.address, self.layout, str(self.seed),
                self.model, mode, str(self.cache_mib)]

    def observe(self):
        with self.log.open("rb") as log:
            log.seek(self.offset)
            for line in log:
                if not line.endswith(b"\n"):
                    break
                self.offset += len(line)
                fields = line.decode().split()
                if fields and fields[0] == "API":
                    if fields[2] == "ok":
                        self.success[fields[1]] += 1
                    else:
                        self.errors["/".join(fields[1:])] += 1
                elif fields and fields[0] == "EPOCH":
                    self.epochs = int(fields[1])
                    self.last_epoch = time.monotonic()
                elif fields and fields[0] == "CACHE_HITS":
                    self.cache_hit_bytes = int(fields[1])
        code = self.proc.poll()
        if code is not None and (code != 0 or not self.finishing):
            raise RuntimeError(f"{self.layout} SDK {self.seed} exited {code}, see {self.root}")
        if code is None and time.monotonic() - self.last_epoch > 125:
            raise TimeoutError(f"no completed Blob lifecycle for {self.layout} SDK {self.seed}, see {self.root}")

    def snapshot(self):
        return dict(seed=self.seed, layout=self.layout, epochs=self.epochs, successes=dict(self.success),
                    statuses=dict(self.errors), cache_hit_bytes=self.cache_hit_bytes)

    def stop(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait(5)

    def cold(self):
        with (self.root / "cold.log").open("wb") as output:
            subprocess.run(self.command("cold"), env=self.cluster.env, stdout=output,
                           stderr=subprocess.STDOUT, timeout=85, check=True)
        lines = (self.root / "cold.log").read_text().splitlines()
        receipt = next(int(s.split()[1]) for s in lines if s.startswith("COLD "))
        return dict(seed=self.seed, verified_bytes=receipt, model_sha256=hashlib.sha256(self.model.read_bytes()).hexdigest())


def disk_space(cluster):
    rows = {}
    for role in cluster.disks:
        with cluster.log_path(role).open("rb") as log:
            # Read only the recent metrics. Audit and restart logs on a long-lived disk can be large.
            size = log.seek(0, 2)
            log.seek(max(0, size - 262144))
            data = log.read()
        inventories = INVENTORY.findall(data)
        if not inventories:
            return {}
        # A thin Create interrupted before its header may retain a locator with zero allocated bytes.
        # Pair both measurements from one completed CS snapshot, including during a log write.
        seq, records, preparing, locators = inventories[-1]
        space = next((m[1:] for m in reversed(SPACE.findall(data)) if m[0] == seq), None)
        if not space:
            return {}
        used, physical, known, pending, capacity, free = map(int, space)
        if not known:
            return {}
        rows[role] = dict(logical=used, physical=physical, pending=pending, capacity=capacity, free=free,
                          records=int(records), preparing=int(preparing), locators=int(locators))
    return rows


def space_barrier(cluster, initial=None):
    deadline = time.monotonic() + 150
    def unfinished():
        return sql(cluster.env, "SELECT action,awaiting_reconciliation,count(*) FROM ms_task_chunk_lifecycle "
                                "WHERE available_at_us IS NOT NULL OR awaiting_reconciliation=1 "
                                "GROUP BY action,awaiting_reconciliation")
    while time.monotonic() < deadline:
        cluster.check_live()
        rows = disk_space(cluster)
        if rows and all(not any(v[k] for k in ("logical", "physical", "pending", "records", "preparing", "locators"))
                        for v in rows.values()):
            if not initial or rows == initial:
                # All disks have returned. The ordinary worker, inventory and catalog GC must also
                # converge, including probes handed to a different MS across the cold restart.
                if not unfinished():
                    return rows, 0
        time.sleep(.7)
    # The private database is dropped at teardown. Keep a bounded sample linking every outstanding
    # physical decision to its retired Group and the next time that Group is eligible for collection.
    pending = sql(cluster.env, "SELECT t.task_id,t.blob_id,t.group_id,t.slot,t.decision_revision,t.failure_count,"
                               "t.target_failed_since_us,g.available_at_us,g.progress "
                               "FROM ms_task_chunk_lifecycle t LEFT JOIN ms_task_gc g "
                               "ON (g.cluster_id,g.object_kind,g.object_id)=(t.cluster_id,6,t.group_id) "
                               "WHERE t.awaiting_reconciliation=1 ORDER BY t.task_id LIMIT 16")
    raise TimeoutError(f"physical work or disk capacity did not converge: disks={rows}, tasks={unfinished()!r}, "
                       f"parked sample (task/blob/group/slot/revision/failures/parked_us/gc_due_us/cursor)={pending!r}")


def run(args, build, output):
    rng = random.Random(args.seed)
    output.mkdir(parents=True, exist_ok=False)
    disks = Path(tempfile.mkdtemp(prefix="cluster-soak.", dir=args.data_dir))
    evidence = output / "manifest.json"
    actors = []
    m = dict(suite="cluster-soak", seed=args.seed, requested_seconds=args.soak_seconds, started_utc=utc(),
             overlapping_faults=args.soak_overlap, cache_mib_per_reader=args.soak_cache_mib,
             topology=dict(coordinators=1, metaservers=2, chunkservers=9, backend="private PostgreSQL",
                           layouts=["Replica 3", "EC_AW 4+2", "EC_UAW 4+2"], disk="SPDK AIO"),
             binary_sha256={name: hashlib.sha256((build / name).read_bytes()).hexdigest() for name in
                            ("kytestore_coordinator", "kytestore_metaserver", "kytestore_chunkserver",
                             "cluster_soak_client", "libkytestore_sdk.so", "libkytestore_client.so")},
             events=[], passed=False, scratch=str(disks))
    save(evidence, m)
    try:
        # Own the PostgreSQL process being stopped. It uses its own tmpfs, WAL and data directory.
        with TemporaryPostgres(max_connections=192) as pg, private_database(pg.env) as env, ExitStack() as stack:
            logs = output / "cluster"
            logs.mkdir()
            c = Cluster(build, env, disks, logs, disk_count=9, image_mib=1024, disk_start_timeout_s=90,
                        disk_options=("--metrics-interval-seconds=2",))
            stack.callback(c.close)
            c.bootstrap()
            m["initial_space"], _ = space_barrier(c)
            for i in range(args.soak_clients):
                actor = Actor(c, output, LAYOUTS[i % len(LAYOUTS)], args.seed + i, args.soak_cache_mib)
                actors.append(actor)
                stack.callback(actor.stop)

            def check():
                c.check_live()
                for actor in actors:
                    actor.observe()

            def wait_until(deadline):
                while time.monotonic() < deadline:
                    check()
                    time.sleep(min(.35, max(0, deadline - time.monotonic())))

            while not all(a.epochs for a in actors):
                wait_until(time.monotonic() + .5)
            start = time.monotonic()
            end = start + args.soak_seconds
            m["load_started_utc"] = utc()
            order = []
            while time.monotonic() < end:
                wait_until(min(end, time.monotonic() + rng.uniform(11, 18)))
                if time.monotonic() >= end:
                    break
                if not order:
                    order = rng.sample(FAULTS, len(FAULTS))
                fault = order.pop()
                victim = {"restart_coordinator": "coordinator", "restart_ms": rng.choice(("ms", "ms2")),
                          "restart_postgres": "postgres"}.get(fault, rng.choice(c.disks))
                hold = rng.uniform(.25, 1.4) if fault == "slow_disk" else rng.uniform(1.0, 3.4)
                if fault in ("return_disk", "disk_and_ms_failover"):
                    hold = rng.uniform(4, 9)
                event = dict(fault=fault, target=victim, at_seconds=round(time.monotonic() - start, 3),
                             hold_seconds=round(hold, 3), recovered=False)
                # Exercise disk incarnation and MS task ownership changing in the same recovery window.
                secondary = None
                if args.soak_overlap:
                    if fault == "return_disk":
                        secondary = rng.choice(("ms", "ms2"))
                    elif fault == "restart_ms":
                        secondary = rng.choice(c.disks)
                    elif fault == "slow_disk":
                        secondary = rng.choice([disk for disk in c.disks if disk != victim])
                if secondary:
                    event["paused_target"] = secondary
                m["events"].append(event)
                save(evidence, m)
                with paused(c.live[secondary]) if secondary else nullcontext():
                    if fault == "disk_and_ms_failover":
                        owner = rng.choice(("ms", "ms2"))
                        event["restarted_ms"] = owner
                        c.crash(victim)
                        c.crash(owner)
                        c.start(owner)
                        c.ready(owner)
                        wait_until(time.monotonic() + hold)
                        c.start(victim)
                        c.ready(victim)
                    elif fault == "slow_disk":
                        with paused(c.live[victim]):
                            wait_until(time.monotonic() + hold)
                    elif fault == "restart_postgres":
                        pg.stop("immediate")
                        try:
                            wait_until(time.monotonic() + hold)
                        finally:
                            pg.start()
                    else:
                        c.crash(victim)
                        wait_until(time.monotonic() + hold)
                        c.start(victim)
                        c.ready(victim)
                check()
                event.update(recovered=True, end_seconds=round(time.monotonic() - start, 3))
                m["actors"] = [a.snapshot() for a in actors]
                save(evidence, m)
                print(f"RECOVERED t={event['end_seconds']} fault={fault} target={victim} "
                      f"epochs={sum(a.epochs for a in actors)}", flush=True)
            m["mixed_seconds"] = round(time.monotonic() - start, 3)
            for actor in actors:
                actor.finishing = True
                (actor.root / "stop").touch()
            deadline = time.monotonic() + 135
            while any(a.proc.poll() is None for a in actors):
                if time.monotonic() >= deadline:
                    raise TimeoutError("actors failed to publish their last independent models")
                wait_until(time.monotonic() + .3)
            check()
            m["actors"] = [a.snapshot() for a in actors]
            needed = {"create", "lookup", "open_writer", "open_reader", "append", "append_async", "sync", "close_writer",
                      "close_reader", "pread", "pread_async", "multipread", "multipread_async", "stat", "hardlink",
                      "rename", "unlink", "list_names", "list_prefix", "delete", "unlink_last", "truncate", "ftruncate"}
            if args.soak_seconds >= 180:
                for a in actors:
                    missing = needed - a.success.keys()
                    if missing:
                        raise RuntimeError(f"{a.layout} missed successful APIs: {sorted(missing)}")
                    if args.soak_cache_mib and not a.cache_hit_bytes:
                        raise RuntimeError(f"{a.layout} completed the campaign without a verified SSD cache hit")
                if {e["fault"] for e in m["events"]} != set(FAULTS):
                    raise RuntimeError("missing fault coverage in sustained run")
            # Fence the test itself: all writers have published their final models before the cluster dies.
            for role in c.roles:
                c.crash(role)
            pg.stop("immediate")
            pg.start()
            m["cold_start_order"] = rng.sample(c.roles, len(c.roles))
            for role in m["cold_start_order"]:
                c.start(role)
            for role in c.roles:
                c.ready(role)
            wait_placement_disks(c.ports["coordinator"], set(c.ids.values()), c.check_live)
            m["cold_reads"] = [a.cold() for a in actors]
            reclaim_start = time.monotonic()
            m["final_space"], m["unbound_work_after_reclamation"] = space_barrier(c, m["initial_space"])
            m["reclamation_seconds_after_cold_reads"] = round(time.monotonic() - reclaim_start, 3)
            c.check_live()
        m["passed"] = True
        shutil.rmtree(disks)
        return 0
    except BaseException:
        m["error"] = traceback.format_exc()
        raise
    finally:
        m["actors"] = [a.snapshot() for a in actors]
        m["finished_utc"] = utc()
        save(evidence, m)
