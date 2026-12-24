"""Exercise the public Blob SDK and real loopback services using private SPDK AIO disks."""
import argparse
import errno
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import random
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback
from urllib.error import HTTPError
from urllib.request import urlopen
from typing import NamedTuple

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut/integration"))
from aio_image import create_image, disk_args, physical_cpus
import mysql_fixture
import postgres_fixture
from run_coordinator import TEST_CLUSTER_ID, call, wait_placement_disks, wait_ready

FAULTS = ("restart_coordinator", "restart_ms", "restart_disk", "pause_all_disks",
          "kill_acknowledged_writer", "kill_submitted_writer", "stall_append", "cold_restart", "takeover_missing_disk",
          "transient_disk", "namespace_reuse", "namespace_replace", "resize_restart", "sync_missing_disk", "single_disk_append_retry",
          "lose_writer_after_close", "restart_after_close", "range_disk_return", "range_slow_disk", "range_restart",
          "business_namespace_restart")
LAYOUTS = ("replica", "aw", "uaw")
# These oracles observe bindings or an in-flight data RPC before the writer publishes its first byte.
# Run them against the per-Group publication protocol. The other faults exercise default adaptive writers.
PUBLISHED_ACTIVE_FAULTS = {"stall_append", "takeover_missing_disk", "transient_disk", "namespace_reuse", "namespace_replace",
                           "single_disk_append_retry"}


def shuffled_cycles(values, rng, count):
    result = []
    while len(result) < count:
        result.extend(rng.sample(values, len(values)))
    return result[:count]


class Cluster:
    def __init__(self, build, env, scratch, output, default_chunks=False, *, disk_options=(), image_mib=None,
                 disk_start_timeout_s=40, disk_count=7, second_metaserver=True, ms_options=()):
        self.build, self.env, self.scratch, self.output = build, env, scratch, output
        self.disks = [f"cs{i}" for i in range(disk_count)]
        self.cpus = physical_cpus()
        self.roles = ["coordinator", "ms", *(["ms2"] if second_metaserver else []), *self.disks]
        self.live, self.ids, self.generations = {}, {}, {}
        self.reservations = {}
        self.ports = {}
        self.client_calls = 0
        self.default_chunks = default_chunks
        self.ms_options = ms_options
        self.disk_options = disk_options
        self.disk_start_timeout_s = disk_start_timeout_s
        self.image_mib = image_mib if image_mib is not None else (256 if default_chunks else 64)

    def close(self):
        for role, proc in self.live.items():
            if proc.poll() is None:
                proc.send_signal(signal.SIGCONT)
                proc.terminate()
        for proc in self.live.values():
            try:
                proc.wait(6)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(5)
        for sock in self.reservations.values():
            sock.close()

    def bootstrap(self):
        # Real deployments use fixed listening ports. Keep them outside the kernel's
        # outbound ephemeral range while a deliberately offline service has no listener.
        ephemeral_start = int(Path("/proc/sys/net/ipv4/ip_local_port_range").read_text().split()[0])
        ports = iter(random.SystemRandom().sample(range(1024, ephemeral_start), ephemeral_start - 1024))
        for role in self.roles:
            sock = socket.socket()
            self.reservations[role] = sock
            for port in ports:
                try:
                    sock.bind(("127.0.0.1", port))
                    break
                except OSError as err:
                    if err.errno != errno.EADDRINUSE:
                        raise
            else:
                raise RuntimeError("no free test listening ports below the ephemeral range")
            self.ports[role] = sock.getsockname()[1]
        self.address = f"127.0.0.1:{self.ports['coordinator']}"
        self.seeds = "--coordinator-endpoints=" + self.address
        for role in ("coordinator", "ms"):
            program = "kytestore_" + ("coordinator" if role == "coordinator" else "metaserver")
            option = f"--cluster-id={TEST_CLUSTER_ID}" if role == "coordinator" else self.seeds
            with (self.output / f"{role}-schema.log").open("w") as log:
                subprocess.run([self.build / program, "schema", "apply", option], env=self.env,
                               stdout=log, stderr=log, check=True, timeout=20)
            self.start(role)
            self.ready(role)
        if "ms2" in self.roles:
            self.start("ms2")
            self.ready("ms2")
        for role in self.disks:
            create_image(self.scratch / role / "data", self.image_mib)
            self.start(role)
        for role in self.disks:
            self.ready(role)
        if len(set(self.ids.values())) != len(self.disks):
            raise RuntimeError("two disks advertised the same identity")
        wait_placement_disks(self.ports["coordinator"], set(self.ids.values()), self.check_live)

    def start(self, role):
        gen = self.generations.get(role, 0) + 1
        self.generations[role] = gen
        port = self.ports[role]
        if role == "coordinator":
            args = ["kytestore_coordinator", "serve", f"--port={port}", f"--cluster-id={TEST_CLUSTER_ID}"]
        elif role in ("ms", "ms2"):
            # Crash trials can lose several generations before disks return. Fit their linearly growing grants
            # within the 45 s physical convergence check, including time for discovery and CS verification.
            args = ["kytestore_metaserver", "serve", f"--port={port}", self.seeds, "--session-lease-ms=4000",
                    "--physical-claim-lease-ms=2000", "--metadata-gc-interval-seconds=1",
                    "--inventory-interval-seconds=2", "--creation-probe-max-attempts=3"]
            args.extend(self.ms_options)
            if not self.default_chunks:
                args.extend(["--unit-capacity-bytes=131072", "--redo-capacity-bytes=131250"])
        else:
            disk = self.scratch / role
            # Each logical host gets a separate CPU lock file even when the cluster fits on one test machine.
            args = ["kytestore_chunkserver", *disk_args(disk / "data", port=port), self.seeds,
                    f"--cpu-lock-file={disk / 'cpu.lock'}",
                    f"--node-config-dir={disk / 'identity'}", "--heartbeat-interval-seconds=10",
                    "--spdk-memory-mib=128", *self.disk_options]
            # Without a per-host mask all emulated disks would choose the same first CPU.
            if not any(arg.split("=", 1)[0] == "--cpu" for arg in self.disk_options):
                args.append(f"--cpu={self.cpus[self.disks.index(role) % len(self.cpus)]}")
            if gen == 1:
                args.append("--format-spdk")
        args[0] = self.build / args[0]
        if role in self.reservations:
            self.reservations.pop(role).close()
        with self.log_path(role).open("w") as log:
            self.live[role] = subprocess.Popen(args, env=self.env, stdin=subprocess.DEVNULL,
                                               stdout=log, stderr=log)

    def log_path(self, role):
        return self.output / f"{role}-{self.generations[role]}.log"

    def ready(self, role):
        expression = (r"listening 127\.0\.0\.1" if role == "coordinator" else r"MetaServer bound cluster_id=\d+"
                      if role in ("ms", "ms2") else r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})")
        # Reopening a busy AIO image can take as long as formatting it. Readers and writers keep their own
        # deadlines and progress watchdog while this process rejoins.
        deadline = time.monotonic() + (self.disk_start_timeout_s if role in self.disks else 40)
        while time.monotonic() < deadline:
            self.check_live()
            match = re.search(expression, self.log_path(role).read_text(errors="replace"))
            if match:
                if role == "coordinator":
                    wait_ready(self.ports[role])
                elif role in ("ms", "ms2"):
                    if ("127.0.0.1", self.ports[role]) not in call(self.ports["coordinator"], ["DISCOVER", "", 0, 64])[7]:
                        time.sleep(.05)
                        continue
                    # Discovery can still list the previous process at this address. The new MS binds
                    # before its first store health check. Probe that specific listener before resuming IO.
                    ready = subprocess.run([self.build / "kytestore_metaserver", "metrics", self.seeds,
                                            f"--endpoint=127.0.0.1:{self.ports[role]}"],
                                           env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                    if ready.returncode:
                        time.sleep(.05)
                        continue
                else:
                    identity = match.groups()
                    if self.ids.setdefault(role, identity) != identity:
                        raise RuntimeError(f"{role} changed disk or node identity on reopen")
                return
            time.sleep(.05)
        raise TimeoutError(f"{role} failed to register; see {self.log_path(role)}")

    def check_live(self):
        for role, proc in self.live.items():
            if proc.poll() is not None:
                raise RuntimeError(f"{role} exited unexpectedly ({proc.returncode}); see {self.log_path(role)}")

    def crash(self, role):
        self.check_live()
        proc = self.live.pop(role)
        proc.kill()
        if proc.wait(6) != -signal.SIGKILL:
            raise RuntimeError(f"unexpected exit while stopping {role}")

    def connected_disks(self, pid):
        # The child has just warmed one data extent. Limit the socket lookup to its own descriptors.
        proc = Path("/proc") / str(pid)
        inodes = set()
        for fd in (proc / "fd").iterdir():
            try:
                match = re.fullmatch(r"socket:\[(\d+)\]", str(fd.readlink()))
            except FileNotFoundError:
                continue
            if match:
                inodes.add(match[1])
        ports = {self.ports[d]: d for d in self.disks}
        active = set()
        for line in (proc / "net/tcp").read_text().splitlines()[1:]:
            fields = line.split()
            peer = int(fields[2].split(":")[1], 16)
            if fields[3] == "01" and fields[9] in inodes and peer in ports:
                active.add(ports[peer])
        return sorted(active)

    def reader_disk(self, pid):
        active = self.connected_disks(pid)
        if len(active) != 1:
            raise RuntimeError(f"expected one connected data disk after a one-byte read, found {active}")
        return active.pop()

    def workload(self, row):
        return Workload(self, row)


class Binding(NamedTuple):
    group: str
    epoch: str
    slot: str
    node: str
    disk: str
    host: str
    port: str
    unit: str
    uid: str
    eligible: str


class Workload:
    def __init__(self, cluster, row):
        self.cluster, self.row = cluster, row

    def command(self, action):
        row, c = self.row, self.cluster
        args = [c.build / "cluster_chaos_client", c.address, action, row["layout"], row["name"],
                str(row["data_seed"]), row.get("id", "-"), str(row.get("adopted_suffix_bytes", 0))]
        if action == "retrying-writer":
            args.append(str(row["retry_seconds"]))
        return args

    def log_path(self, action):
        self.cluster.client_calls += 1
        return self.cluster.output / f"sdk-{self.cluster.client_calls}-{action}.log"

    def run(self, action):
        path = self.log_path(action)
        with path.open("wb") as log:
            if action in ("takeover", "uncertain-takeover") and self.row.get("original") and self.cluster.env.get("KYTE_PG_DATABASE"):
                status, output = self.observe_takeover(action, log)
            else:
                result = subprocess.run(self.command(action), env=self.cluster.env, stdout=subprocess.PIPE,
                                        stderr=log, timeout=120 if action == "capacity-boundary" else 50)
                status, output = result.returncode, result.stdout
            log.write(output)
        if status:
            raise RuntimeError(f"{action} failed ({status}); see {path}")
        return output.decode().splitlines()

    def observe_takeover(self, action, log):
        # Inspect only this Group's indexed tickets while the successor waits. Preserve changes across claimants
        # and generations so a disk timeout can be distinguished from a stalled decision after a failed run.
        blob = int(self.row["id"][16:], 16)
        group = int(self.row["original"]["group"])
        path = self.cluster.output / f"takeover-{self.row['trial']}.jsonl"
        start, previous = time.monotonic(), None
        with path.open("w") as evidence, subprocess.Popen(self.command(action), env=self.cluster.env,
                                                          stdout=subprocess.PIPE, stderr=log) as child:
            try:
                while True:
                    try:
                        out, _ = child.communicate(timeout=.7)
                        return child.returncode, out
                    except subprocess.TimeoutExpired:
                        if time.monotonic() - start >= 50:
                            raise
                    rows = postgres_fixture.sql(self.cluster.env, (
                        "SELECT task_id,action,slot,claim_generation,failure_count,last_error,available_at_us "
                        f"FROM ms_task_chunk_lifecycle WHERE cluster_id={TEST_CLUSTER_ID} AND blob_id={blob} "
                        f"AND group_id={group} ORDER BY task_id"
                    )).splitlines()
                    if rows != previous:
                        evidence.write(json.dumps(dict(elapsed_ms=int((time.monotonic() - start) * 1000),
                                                       group=group, tickets=rows)) + "\n")
                        evidence.flush()
                        previous = rows
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()

    def barrier(self, stack, action):
        path = self.log_path(action)
        log = stack.enter_context(path.open("wb"))
        proc = subprocess.Popen(self.command(action), env=self.cluster.env, stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=log, bufsize=0)
        def cleanup():
            if proc.poll() is None:
                proc.kill()
            proc.wait(6)
            proc.stdin.close()
            proc.stdout.close()
        stack.callback(cleanup)

        def event(expected, timeout=25):
            if not select.select([proc.stdout], [], [], timeout)[0]:
                raise TimeoutError(f"waiting for {expected}; see {path}")
            line = proc.stdout.readline()
            log.write(line)
            log.flush()
            if isinstance(expected, re.Pattern):
                match = expected.fullmatch(line.strip())
                if match:
                    return match
            elif line.strip() == expected:
                return
            raise RuntimeError(f"{action} expected {expected!r}, received {line!r}; see {path}")

        event(b"READY")
        return proc, event, log

    def probe(self, *args):
        path = self.cluster.output / f"binding-{self.row['trial']}.log"
        with path.open("a") as log:
            return subprocess.check_output([self.cluster.build / "cluster_binding_probe", *args],
                                           env=self.cluster.env, text=True, stderr=log, timeout=6).splitlines()

    def group_probe(self, action, *args):
        # The original creator closed the base group. The next append starts here.
        return self.probe(action, self.cluster.address, self.row["id"], str(self.row["base_bytes"]), *args)

    def discard_restart(self, rng):
        """Use physical work receipts independently of the SDK read oracle."""
        c, row = self.cluster, self.row
        row["id"] = self.run("discard-create")[-1].split()[1]
        routes = self.routes()
        victim = rng.choice(routes)
        owners = {role for role, (_, disk) in c.ids.items() if disk in {x.disk for x in routes}}
        if len(owners) != 3:
            raise RuntimeError("discard oracle needs three distinct physical replicas")
        row["replicas"] = sorted(owners)
        role = next(name for name, (_, disk) in c.ids.items() if disk == victim.disk)
        row["victim"] = role
        blob, group = int(row["id"][16:], 16), int(victim.group)
        # ReplicaWork::Trim is wire value 2. Completed tickets retain NULL due times
        # for the lifetime of the group, including after MS claim leases are lost.
        query = ("SELECT count(*) || ' ' || count(*) FILTER (WHERE available_at_us IS NULL) || ' ' || "
                 "count(*) FILTER (WHERE claim_generation>0) || ' ' || coalesce(max(claim_generation),0) "
                 f"FROM ms_task_chunk_lifecycle WHERE cluster_id={TEST_CLUSTER_ID} AND blob_id={blob} "
                 f"AND group_id={group} AND action=2")
        def progress():
            c.check_live()
            return list(map(int, postgres_fixture.sql(c.env, query).strip().split()))

        def unmapped(clusters):
            # Verify actual thin mapping changes on every disk, including zero on
            # non-owners. A successful or obsolete task receipt alone proves neither.
            expected = {disk: (clusters << 20) if disk in owners else 0 for disk in c.disks}
            deadline = time.monotonic() + 8
            while True:
                actual = {}
                guards = {}
                for disk in c.disks:
                    text = c.log_path(disk).read_text()
                    port = re.search(r"dashboard_ready .*?port=(\d+)", text)[1]
                    try:
                        sample = urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3)
                    except HTTPError as error:
                        if error.code != 503:
                            raise
                        error.close()
                        continue  # Newly restarted CS has not published its first metrics window.
                    with sample as response:
                        lines = response.read().decode().splitlines()
                    values = [int(float(line.split()[1])) for line in lines
                              if line.startswith("kytestore_chunkserver_reclaim_unmapped_bytes_total{")]
                    if len(values) == 1:
                        actual[disk] = values[0]
                    # Physical progress can precede the final Flush. Wait for the completed
                    # guard on each owner. A retry may create more than one guard per replica.
                    metrics = {line.split("{", 1)[0]: float(line.split()[1]) for line in lines
                               if line.startswith("kytestore_chunkserver_trim_")}
                    count = metrics.get("kytestore_chunkserver_trim_guards_total")
                    seconds = metrics.get("kytestore_chunkserver_trim_guard_seconds_total")
                    if count is not None and seconds is not None and not metrics.get("kytestore_chunkserver_trim_active_guards", 1):
                        if (expected[disk] and count > 0 and seconds > 0) or (not expected[disk] and count == seconds == 0):
                            guards[disk] = {"completed": int(count), "seconds": seconds}
                if actual == expected and len(guards) == len(c.disks):
                    row.setdefault("trim_guards", {})[str(clusters)] = guards
                    return actual
                if time.monotonic() >= deadline or any(v > expected[k] for k, v in actual.items()):
                    raise RuntimeError(f"expected reclaimed bytes {expected}, observed {actual}, verified guards {guards}")
                time.sleep(.2)

        def await_claims(completed):
            until = time.monotonic() + 32
            while time.monotonic() < until:
                counts = progress()
                if counts[:3] == [3, completed, 3]:
                    return counts
                if counts[0] > 3:
                    raise RuntimeError(f"unexpected duplicate trim ticket: {counts}")
                time.sleep(.1)
            raise TimeoutError(f"trim progress {counts}, expected {completed} completed replicas")

        def restart(roles):
            for name in roles:
                c.crash(name)
            for name in roles:
                c.start(name)
            for name in roles:
                c.ready(name)

        restart(["ms", "ms2"])
        time.sleep(2.1)  # Two worker ticks after recovery. The first byte is still live.
        if progress()[0]:
            raise RuntimeError("a partially covered cluster produced physical work")
        self.run("discard-verify-partial")
        row["partial_unmapped_bytes"] = unmapped(0)
        c.live[role].send_signal(signal.SIGSTOP)
        try:
            self.run("discard-complete")
            row["stalled"] = await_claims(2)
            restart(["ms2", "ms"])
        finally:
            c.live[role].send_signal(signal.SIGCONT)
        row["replayed"] = await_claims(3)
        row["discard_unmapped_bytes"] = unmapped(2)
        restart(c.disks)
        self.run("discard-verify")
        self.run("discard-reuse")
        restart(["ms", "ms2"])
        self.run("discard-verify-reused")
        row["suffix_unmapped_bytes"] = unmapped(1)
        self.run("discard-hole")
        time.sleep(2.1)
        restart(["ms", "ms2", *c.disks])
        self.run("discard-verify-hole")
        row["final_readback"] = True

    def business_namespace_restart(self):
        c = self.cluster
        with ExitStack() as stack:
            client, event, log = self.barrier(stack, "business-namespace")
            for role in ("ms", "ms2"):
                c.crash(role)
            client.stdin.write(b"continue\n")
            event(b"DATA_OK")
            for role in ("ms", "ms2"):
                c.start(role)
            for role in ("ms", "ms2"):
                c.ready(role)
            output, _ = client.communicate(b"continue\n", timeout=40)
            log.write(output)
            if client.returncode:
                raise RuntimeError(f"business namespace recovery failed; see {log.name}")
            self.row.update(namespace_id=42, cached_read_and_append_during_ms_outage=True, restarted_ms=2)

    def default_capacity_boundary(self):
        lines = self.run("capacity-boundary")
        match = re.fullmatch(r"BOUNDARY ([0-9a-f]{32}) ([1-9]\d*)", lines[0]) if len(lines) == 1 else None
        if not match:
            raise RuntimeError(f"missing default-capacity receipt: {lines}")
        identity, capacity = match[1], int(match[2])
        groups = []
        for at in (capacity - 1, capacity):
            routes = self.probe("routes", self.cluster.address, identity, str(at))
            group_ids = {Binding(*line.split()).group for line in routes}
            if len(group_ids) != 1:
                raise RuntimeError(f"inconsistent default-capacity routing at {at}")
            groups.append(group_ids.pop())
        if groups[0] == groups[1]:
            raise RuntimeError("default-capacity Append did not rotate at the physical unit boundary")
        return dict(chunk_capacity_bytes=capacity, distinct_groups=2, full_readback=True)

    def routes(self):
        return [Binding(*line.split()) for line in self.group_probe("routes")]

    def stop_binding(self, rng):
        original = rng.choice(self.routes())
        victim = next(role for role, (_, disk) in self.cluster.ids.items() if disk == original.disk)
        if original.eligible != "1" or int(original.uid) == 0:
            raise RuntimeError(f"original unit was not eligible and bound: {original}")
        self.row.update(victims=[victim], original=original._asdict())
        self.cluster.crash(victim)
        return original, victim

    def await_binding(self, old, eligible, timeout=30):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            binding = self.routes()[int(old.slot)]
            if binding[:-1] != old[:-1]:
                raise RuntimeError(f"binding changed during grace: {binding} vs {old}")
            if binding.eligible == eligible:
                return
            time.sleep(.15)
        raise TimeoutError(f"MS did not publish eligibility={eligible} for {old}")

    def transient_disk(self, rng):
        row, c = self.row, self.cluster
        with ExitStack() as stack:
            writer, event, log = self.barrier(stack, "returning-writer")
            writer.stdin.write(b"continue\n")
            event(b"SUBMITTED")
            event(b"ACK")
            start = time.monotonic()
            old, victim = self.stop_binding(rng)
            self.group_probe("hint", old.slot)
            self.await_binding(old, "0")
            self.run("verify-active")
            time.sleep(max(0, row["return_delay_seconds"] - (time.monotonic() - start)))
            c.start(victim)
            c.ready(victim)
            row["offline_ms"] = round(1000 * (time.monotonic() - start))
            if row["offline_ms"] >= 60000:
                raise RuntimeError("disk missed the default 60-second grace interval")
            self.await_binding(old, "1", timeout=45)
            if self.probe("physical", old.node, old.disk, old.host, old.port, old.unit) != ["present " + old.uid]:
                raise RuntimeError("recovery replaced the original physical unit")
            writer.stdin.write(b"continue\n")
            output, _ = writer.communicate(timeout=15)
            log.write(output)
            if writer.returncode:
                raise RuntimeError("original writer failed to append after readmission")
            return output.decode().splitlines()

    def verify_cleanup(self):
        old = Binding(**self.row["original"])
        until = time.monotonic() + 50
        while time.monotonic() < until:
            route = self.routes()[int(old.slot)]
            if route.group != old.group or (route.eligible == "1" and route.uid == old.uid and route.disk == old.disk):
                raise RuntimeError("MS republished the old binding after writer succession")
            state = self.probe("physical", old.node, old.disk, old.host, old.port, old.unit)
            if state == ["absent"]:
                self.row["old_binding_after_takeover"] = "not_found"
                return
            if state not in (["present " + old.uid], ["deleted " + old.uid], ["deleted"]):
                raise RuntimeError(f"unexpected physical state of old binding: {state}")
            time.sleep(.2)
        raise TimeoutError("retired physical unit survived writer succession")

    def interrupt_writer(self, rng):
        row, c = self.row, self.cluster
        fault = row["fault"]
        action = {"kill_acknowledged_writer": "crash-writer", "kill_submitted_writer": "racing-writer",
                  "stall_append": "stalled-writer", "takeover_missing_disk": "crash-writer",
                  "single_disk_append_retry": "retrying-writer"}[fault]
        with ExitStack() as stack:
            writer, event, log = self.barrier(stack, action)
            if fault in ("stall_append", "single_disk_append_retry"):
                # Open/placement has completed. Keep established sockets and let the SDK deadline expire.
                victims = c.disks
                if fault == "single_disk_append_retry":
                    # Slot zero receives the first logical packet of this fresh group in all three layouts.
                    first = self.routes()[0]
                    victims = [next(role for role, (_, disk) in c.ids.items() if disk == first.disk)]
                row["victims"] = list(victims)
                for disk in victims:
                    proc = c.live[disk]
                    proc.send_signal(signal.SIGSTOP)
                    stack.callback(proc.send_signal, signal.SIGCONT)
            writer.stdin.write(b"continue\n")
            event(b"SUBMITTED")
            ack = fault in ("kill_acknowledged_writer", "takeover_missing_disk")
            if ack:
                event(b"ACK")
                if fault == "takeover_missing_disk":
                    self.stop_binding(rng)
            elif fault in ("stall_append", "single_disk_append_retry"):
                event(b"UNKNOWN")
                row["append_status"] = "outcome_unknown"
                if fault == "single_disk_append_retry":
                    paths = {"sdk": Path(log.name), **{role: c.log_path(role) for role in c.roles}}
                    offsets = {role: path.stat().st_size for role, path in paths.items()}
                    started = time.monotonic()
                    writer.stdin.write(b"continue\n")
                    receipt = event(re.compile(rb"RETRIED (\d+)"), 25 + row["retry_seconds"])
                    retries = int(receipt[1])
                    if retries < 256:
                        raise RuntimeError(f"retry burst completed only {retries} calls")
                    row.update(application_retries=retries, writer_map_refreshes=1, retry_logs={},
                               retry_elapsed_ms=round((time.monotonic() - started) * 1000))
                    for role, path in paths.items():
                        with path.open("rb") as stream:
                            stream.seek(offsets[role])
                            volume = stream.read()
                        if role == "sdk":
                            volume = volume.replace(receipt[0] + b"\n", b"", 1)
                        warnings = len(re.findall(rb"(?im)^.*\b(?:WARN(?:ING)?|ERROR)\b", volume))
                        row["retry_logs"][role] = {"bytes": len(volume), "warning_error_lines": warnings}
                        if warnings >= 32:
                            raise RuntimeError(f"{role} produced {warnings} warning/error lines in {retries} local retries")
            else:
                row["inflight_delay_us"] = rng.randrange(0, 2200)
                time.sleep(row["inflight_delay_us"] / 1_000_000)
            writer.kill()
            if writer.wait(5) != -signal.SIGKILL:
                raise RuntimeError("writer exited before the planned crash")
            tail = writer.stdout.read()
            log.write(tail)
            if tail not in (b"", b"ACK\n"):
                raise RuntimeError(f"unexpected writer receipt: {tail!r}")
            row["append_ack_seen"] = ack or tail == b"ACK\n"
        if fault == "single_disk_append_retry":
            return "reconcile-retry"
        return "takeover" if row["append_ack_seen"] else "uncertain-takeover"

    def namespace_reuse(self, rng, fault):
        row, c = self.row, self.cluster
        with ExitStack() as stack:
            writer, event, log = self.barrier(stack, fault.replace("_", "-"))
            active = self.routes()
            sealed = [Binding(*line.split()) for line in self.probe("routes", c.address, row["id"], "0")]
            original = rng.choice(active)
            victim = next(role for role, (_, disk) in c.ids.items() if disk == original.disk)
            row.update(retired_id=row["id"], victims=[victim, "ms"])
            disk = c.live[victim]
            disk.send_signal(signal.SIGSTOP)
            stack.callback(disk.send_signal, signal.SIGCONT)
            writer.stdin.write(b"continue\n")
            event(b"REBOUND")
            c.crash("ms")
            c.start("ms")
            c.ready("ms")
            # Reclaim both the sealed prefix and active group on reachable disks before bringing the victim back.
            reachable = [unit for unit in sealed + active if unit.disk != original.disk]
            if not reachable:
                raise AssertionError("outage left no reachable unit to verify")
            row["reclaimed_while_disk_offline"] = len(reachable)
            self.wait_reclaimed(reachable)
            disk.send_signal(signal.SIGCONT)
            writer.stdin.write(b"continue\n")
            output, _ = writer.communicate(timeout=35)
            log.write(output)
            match = re.fullmatch(rb"REPLACEMENT ([0-9a-f]{32})\n", output)
            if writer.returncode or not match or match[1].decode() == row["retired_id"]:
                raise RuntimeError(f"replacement receipt missing or recycled: {output!r}; see {log.name}")
            row["id"] = match[1].decode()
        row["retired_units"] = len(sealed) + len(active)
        self.wait_reclaimed([unit for unit in sealed + active if unit.disk == original.disk])
        row["retired_units_reclaimed"] = True
        self.run("verify-replacement")
        c.check_live()

    def wait_reclaimed(self, remaining):
        until = time.monotonic() + 50
        while remaining:
            for unit in remaining.copy():
                state = self.probe("physical", unit.node, unit.disk, unit.host, unit.port, unit.unit)
                if state == ["absent"]:
                    remaining.remove(unit)
                elif state not in (["present " + unit.uid], ["deleted " + unit.uid], ["deleted"]):
                    raise RuntimeError(f"unexpected retired unit state: {state}")
            if remaining:
                if time.monotonic() >= until:
                    raise TimeoutError(f"old physical bindings survived reclamation: {remaining}")
                time.sleep(.2)

    def shared_disk_outage(self, rng):
        c = self.cluster
        with ExitStack() as stack:
            writer, event, log = self.barrier(stack, "shared-disk-outage")
            victim = rng.choice(c.disks)
            proc = c.live[victim]
            proc.send_signal(signal.SIGSTOP)
            try:
                writer.stdin.write(b"continue\n")
                event(b"COOLED")
            finally:
                proc.send_signal(signal.SIGCONT)
            tail, _ = writer.communicate(b"continue\n", timeout=20)
            log.write(tail)
            if writer.returncode or tail.strip() != b"READMITTED 4096":
                raise RuntimeError(f"shared disk did not readmit the caller safely; see {log.name}")
            self.row["shared_disk_outage"] = dict(victim=victim, unresolved_writers=3, local_retries=256,
                                                  ms_checks=1, probes=1, verified_bytes=4096)

    def lose_writer_after_close(self, rng, all_disks):
        c, row = self.cluster, self.row
        with ExitStack() as stack:
            writer, event, _ = self.barrier(stack, "close-outage")
            victims = c.disks if all_disks else [rng.choice(c.connected_disks(writer.pid))]
            row["victims"] = list(victims)
            for victim in victims:
                disk = c.live[victim]
                disk.send_signal(signal.SIGSTOP)
                os.waitid(os.P_PID, disk.pid, os.WSTOPPED | os.WNOWAIT)
            writer.stdin.write(b"continue\n")
            event(b"PUBLISHED")
            writer.kill()
            writer.wait(6)
            for victim in victims:
                c.crash(victim)
            if all_disks:
                # Discard every in-memory coordinator and socket while the physical decisions are still pending.
                for ms in ("ms", "ms2"):
                    c.crash(ms)
                for ms in ("ms", "ms2"):
                    c.start(ms)
                    c.ready(ms)
            disk_ids = {c.ids[d][1] for d in victims}
            pending = [b for b in self.routes() if b.disk in disk_ids]
            if not pending:
                raise AssertionError("the missing disks did not own a published unit")
            row["verified_unit_count"] = len(pending)
            expected_donors = sum(1 << int(binding.slot) for binding in pending)
            if all_disks and int(self.group_probe("donors")[0]) & expected_donors:
                raise AssertionError("MS admitted an unsealed donor while every CS was stopped")
            for victim in victims:
                c.start(victim)
            for victim in victims:
                c.ready(victim)
            until = time.monotonic() + 45
            while pending:
                pending = [b for b in pending if self.probe("physical-sealed", b.node, b.disk, b.host, b.port, b.unit)
                           != ["sealed " + b.uid]]
                if pending and time.monotonic() >= until:
                    raise AssertionError("MS did not seal the original UID after writer and CS loss")
                if pending:
                    time.sleep(.1)
            while int(self.group_probe("donors")[0]) & expected_donors != expected_donors:
                if time.monotonic() >= until:
                    raise AssertionError("MS did not commit all physically verified donors")
                time.sleep(.1)
            row["physical_seals_verified"] = row["durable_donors_verified"] = True
        self.run("verify-active")
        c.check_live()

    def release_range(self, rng):
        c, row = self.cluster, self.row
        part, base = 8192, row["base_bytes"]
        def units(at):
            return [Binding(*line.split()) for line in self.probe("routes", c.address, row["id"], str(at))]
        with ExitStack() as stack:
            writer, event, _ = self.barrier(stack, "range-outage")
            removed = units(0) + units(base) + units(base + 3 * part)
            if row["layout"] == "aw":
                removed += units(base + 2 * part)
            target = rng.choice(removed)
            victim = next(role for role, (_, disk) in c.ids.items() if disk == target.disk)
            victims = c.disks if row["fault"] == "range_restart" else [victim]
            row["victims"] = list(victims)
            for role in victims:
                disk = c.live[role]
                disk.send_signal(signal.SIGSTOP)
                os.waitid(os.P_PID, disk.pid, os.WSTOPPED | os.WNOWAIT)
                stack.callback(lambda p=disk: p.poll() is None and p.send_signal(signal.SIGCONT))
            slow = row["fault"] == "range_slow_disk"
            if slow:
                # Keep a real GetInfo outstanding on a live, paused disk. Check its reply after the delay.
                start = time.monotonic()
                check = stack.enter_context(subprocess.Popen(
                    [c.build / "cluster_binding_probe", "physical", target.node, target.disk, target.host,
                     target.port, target.unit], env=c.env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL))
            writer.stdin.write(b"continue\n")
            event(b"CUT")
            writer.kill()
            writer.wait(6)
            if slow:
                time.sleep(.35)
                if check.poll() is not None:
                    raise AssertionError("physical probe completed on a stopped disk")
                c.live[victim].send_signal(signal.SIGCONT)
                answer = check.communicate(timeout=5)[0].decode().strip()
                if check.returncode or answer not in ("present " + target.uid, "deleted " + target.uid, "deleted", "absent"):
                    raise AssertionError(f"slow disk did not return a valid physical reply: {answer}")
                row["slow_rpc_ms"] = round((time.monotonic() - start) * 1000)
            else:
                for role in victims:
                    c.crash(role)
                if row["fault"] == "range_restart":
                    for ms in ("ms", "ms2"):
                        c.crash(ms)
                    for ms in ("ms", "ms2"):
                        c.start(ms)
                        c.ready(ms)
                for role in victims:
                    c.start(role)
                for role in victims:
                    c.ready(role)
            self.run("finish-range")
            self.wait_reclaimed(removed.copy())
            row["physically_reclaimed_units"] = len(removed)
            self.run("verify-range")
            c.check_live()

    def trial(self, rng):
        row, c = self.row, self.cluster
        fault = row["fault"]
        created = self.run("resize" if fault == "resize_restart" else "create")
        match = re.fullmatch(r"ID ([0-9a-f]{32}) ([1-9]\d*)", created[0]) if len(created) == 1 else None
        if not match:
            raise RuntimeError(f"missing create receipt: {created}")
        row["id"], row["base_bytes"] = match[1], int(match[2])
        if fault == "business_namespace_restart":
            return self.business_namespace_restart()
        if fault.startswith("range_"):
            return self.release_range(rng)
        if fault in ("namespace_reuse", "namespace_replace"):
            return self.namespace_reuse(rng, fault)
        if fault in ("lose_writer_after_close", "restart_after_close"):
            return self.lose_writer_after_close(rng, fault == "restart_after_close")
        finish = "extend"
        result = None
        if fault in ("kill_acknowledged_writer", "kill_submitted_writer", "stall_append", "takeover_missing_disk",
                     "single_disk_append_retry"):
            finish = self.interrupt_writer(rng)
        elif fault == "sync_missing_disk":
            with ExitStack() as stack:
                writer, event, log = self.barrier(stack, "sync-outage")
                row["victims"] = list(c.disks)
                stopped = []
                try:
                    for target in c.disks:
                        disk = c.live[target]
                        disk.send_signal(signal.SIGSTOP)
                        stopped.append(disk)
                        os.waitid(os.P_PID, disk.pid, os.WSTOPPED | os.WNOWAIT)
                    writer.stdin.write(b"continue\n")
                    event(b"PUBLISHED")
                finally:
                    for disk in stopped:
                        disk.send_signal(signal.SIGCONT)
                output, _ = writer.communicate(b"continue\n", timeout=20)
                log.write(output)
                if writer.returncode:
                    raise RuntimeError("failed to read the publication or continue the writer after disk return")
                result = output.decode().splitlines()
        elif fault == "transient_disk":
            result = self.transient_disk(rng)
        elif fault in ("cold_restart", "resize_restart"):
            order = rng.sample(c.roles, len(c.roles))
            row["restart_order"] = order
            for role in c.roles:
                c.crash(role)
            for role in order:
                c.start(role)
            for role in c.roles:
                c.ready(role)
            if fault == "resize_restart":
                self.run("verify-resize")
                c.check_live()
                return
        else:
            role = {"restart_coordinator": "coordinator", "restart_ms": "ms"}.get(fault)
            with ExitStack() as stack:
                outage = fault == "pause_all_disks"
                action = "routed-read" if fault == "restart_disk" else ("unreadable" if outage else "readable")
                reader, _, log = self.barrier(stack, action)
                if fault == "restart_disk":
                    role = c.reader_disk(reader.pid)
                if outage:
                    row["victims"] = list(c.disks)
                    for disk in c.disks:
                        c.live[disk].send_signal(signal.SIGSTOP)
                else:
                    row["victims"] = [role]
                    c.crash(role)
                reader.stdin.write(b"continue\n")
                if role == "coordinator":
                    self.run("control-outage")
                elif role == "ms":
                    self.run("control-alive")
                output, _ = reader.communicate(timeout=12)
                log.write(output)
                if reader.returncode or (outage and not output.startswith(b"READ_ERROR ")):
                    raise RuntimeError(f"cached reader failed its fault oracle: {reader.returncode}, {output!r}")
                if outage:
                    row["read_status"] = output.decode().split()[1]
                    for disk in c.disks:
                        c.live[disk].send_signal(signal.SIGCONT)
                else:
                    if fault == "restart_disk":
                        match = re.fullmatch(rb"ROUTE (alternate|ec_full)\n", output)
                        if not match:
                            raise RuntimeError(f"missing degraded read receipt: {output!r}")
                        row["read_route"] = match[1].decode()
                    c.start(role)
                    c.ready(role)
        if result is None:
            result = self.run(finish)
        if finish == "reconcile-retry":
            match = re.fullmatch(r"RECONCILED (\d+) (\d+)", result[0]) if len(result) == 1 else None
            if not match:
                raise RuntimeError(f"missing reconciliation receipt: {result}")
            row["adopted_before_retry_bytes"], row["retried_missing_bytes"] = map(int, match.groups())
            row["adopted_suffix_bytes"] = row["adopted_before_retry_bytes"] + row["retried_missing_bytes"]
        elif len(result) != 1 or not re.fullmatch(r"ADOPTED \d+", result[0]):
            raise RuntimeError(f"missing successor receipt: {result}")
        else:
            row["adopted_suffix_bytes"] = int(result[0].split()[1])
        self.run("verify-retry" if finish == "reconcile-retry" else "verify")
        if fault == "single_disk_append_retry":
            self.shared_disk_outage(rng)
        if fault == "takeover_missing_disk":
            # Replay the metadata decision on a different MS process before returning the stale binding.
            c.crash("ms")
            self.run("verify")
            c.start("ms")
            c.ready("ms")
            self.run("verify")
            victim = row["victims"][0]
            c.start(victim)
            c.ready(victim)
            self.verify_cleanup()
            self.run("verify")
        c.check_live()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("postgres", "mysql", "fdb"), default="postgres", help="dedicated test metastore")
    parser.add_argument("--fdb-server", default=shutil.which("fdbserver"), help="native server for a fresh private FDB")
    parser.add_argument("--fdb-cli", default=shutil.which("fdbcli"), help="client for configuring the private FDB")
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True, help="existing scratch directory for private AIO disks")
    parser.add_argument("--output", type=Path, required=True, help="new evidence directory")
    parser.add_argument("--seed", type=int, default=17001)
    parser.add_argument("--rounds", type=int, default=1, help="number of independently bootstrapped clusters")
    parser.add_argument("--trials", type=int, default=len(FAULTS), help="fault trials per cluster")
    parser.add_argument("--scale-directory", action="store_true", help="also verify cold MS placement over 131072 real Coordinator database rows")
    parser.add_argument("--discard-restart", action="store_true",
                        help="exercise actual replica cluster reclamation across worker and AIO process crashes")
    parser.add_argument("--default-chunk-boundary", action="store_true", help="also append and read across a full default-size replicated group")
    parser.add_argument("--require-fault-coverage", action="store_true")
    parser.add_argument("--soak-seconds", type=int, default=0,
                        help="run persistent mixed SDK traffic and randomized outages for this many seconds")
    parser.add_argument("--soak-clients", type=int, default=3, help="independent SDK processes on the soak cluster")
    parser.add_argument("--soak-cache-mib", type=int, default=0,
                        help="local SSD cache capacity in MiB for each independent reader SDK")
    parser.add_argument("--soak-overlap", action="store_true",
                        help="hold another disk or MS offline during selected soak faults")
    parser.add_argument("--fault", choices=FAULTS, action="append", help="limit this campaign to the selected faults")
    parser.add_argument("--return-delay-seconds", type=int, default=0, help="minimum offline time in transient_disk")
    parser.add_argument("--retry-storm-seconds", type=int, default=0,
                        help="minimum time to retry an unresolved writer with one disk held offline (0 to 60 seconds)")
    args = parser.parse_args()
    if not args.data_dir.is_dir() or args.rounds < 1 or args.trials < 1 or not 0 <= args.seed < 2**64:
        parser.error("an existing scratch directory, positive rounds/trials and a uint64 seed are required")
    if not 0 <= args.return_delay_seconds < 60 or (args.fault and args.require_fault_coverage):
        parser.error("return delay must be below 60 seconds; full coverage requires all faults")
    if not 0 <= args.retry_storm_seconds <= 60:
        parser.error("retry storm duration must be between 0 and 60 seconds")
    if args.discard_restart and (args.backend != "postgres" or args.require_fault_coverage or args.fault or
                                 args.soak_seconds or args.scale_directory or args.default_chunk_boundary):
        parser.error("discard restart uses a dedicated PostgreSQL cluster and its own fault matrix")
    faults = ["discard_restart"] if args.discard_restart else args.fault or FAULTS
    build = args.build_dir.resolve(strict=True)
    output = args.output.resolve()
    if args.soak_seconds < 0 or not 3 <= args.soak_clients <= 24:
        parser.error("soak duration must be nonnegative and client count must be 3..24")
    if args.soak_overlap and not args.soak_seconds:
        parser.error("overlapping faults require a timed soak")
    if not 0 <= args.soak_cache_mib <= ((2**64 - 1) >> 20) or (args.soak_cache_mib and not args.soak_seconds):
        parser.error("a reader cache requires a timed soak and a capacity representable in bytes")
    if args.soak_seconds:
        if args.backend != "postgres" or args.fault or args.require_fault_coverage or args.scale_directory or args.default_chunk_boundary:
            parser.error("soak owns a private PostgreSQL and runs its own fault and coverage checks")
        from cluster_soak import run
        return run(args, build, output)
    if args.backend == "fdb":
        if args.scale_directory or not args.fdb_server or not args.fdb_cli:
            parser.error("FDB requires fdbserver and fdbcli; the SQL directory seeder is a separate scenario")
        import fdb_fixture
        def private_backend():
            return fdb_fixture.private_database(args.data_dir, args.fdb_server, args.fdb_cli)
    else:
        database = postgres_fixture if args.backend == "postgres" else mysql_fixture
        private_backend = database.private_database
    output.mkdir(parents=True, exist_ok=False)
    manifest = dict(suite="cluster", backend=f"external {args.backend}, one Coordinator, two MS processes, public SDK and seven SPDK AIO disks",
                    seed=args.seed, faults=list(faults), trials=[], passed=False)
    evidence = output / "manifest.json"
    try:
        binaries = ("kytestore_coordinator", "kytestore_metaserver", "kytestore_chunkserver",
                    "cluster_chaos_client", "cluster_binding_probe", "libkytestore_sdk.so", "libkytestore_client.so")
        manifest["binary_sha256"] = {name: hashlib.sha256((build / name).read_bytes()).hexdigest() for name in binaries}
        # Rotate each fault across the three layouts over successive fault cycles.
        if args.scale_directory:
            from cluster_directory import check_directory
            manifest["binary_sha256"]["coordinator_client_probe"] = hashlib.sha256((build / "coordinator_client_probe").read_bytes()).hexdigest()
            manifest["directory_scale"] = check_directory(build, output, database, args.backend)
        initial = dict(zip(FAULTS, shuffled_cycles(LAYOUTS, random.Random(args.seed), len(FAULTS))))
        occurrences = dict.fromkeys(FAULTS, 0)
        for n in range(args.rounds):
            seed = args.seed + n
            rng = random.Random(seed)
            cases = [] if args.discard_restart else shuffled_cycles(faults, rng, args.trials)
            cases.sort(key=lambda fault: fault in PUBLISHED_ACTIVE_FAULTS)
            logs = output / f"round-{n}"
            logs.mkdir()
            with ExitStack() as resources:
                env = resources.enter_context(private_backend())
                scratch = resources.enter_context(tempfile.TemporaryDirectory(prefix="cluster-chaos.", dir=args.data_dir))
                # Multi-Group resize trials can retain both old and new physical instances across a restart.
                image_mib = 256 if any(fault.startswith("range_") for fault in cases) else None
                cluster = Cluster(build, env, Path(scratch), logs, default_chunks=args.discard_restart or (args.default_chunk_boundary and n == 0),
                                  disk_options=("--dashboard-port=0", "--metrics-interval-seconds=1") if args.discard_restart else (),
                                  image_mib=image_mib)
                resources.callback(cluster.close)
                cluster.bootstrap()
                if args.discard_restart:
                    case = dict(round=n, seed=seed, trial="discard", layout="replica", name="discard-restart",
                                fault="discard_restart", data_seed=seed, base_bytes=0, passed=False)
                    manifest["trials"].append(case)
                    evidence.write_text(json.dumps(manifest, indent=2) + "\n")
                    cluster.workload(case).discard_restart(rng)
                    cluster.check_live()
                    case["passed"] = True
                    print(f"PASS discard_restart round={n} victim={case['victim']}", flush=True)
                    continue
                if cluster.default_chunks:
                    probe = cluster.workload(dict(trial="capacity", layout="replica", name="default-capacity", data_seed=seed))
                    manifest["default_chunk_boundary"] = probe.default_capacity_boundary()
                for i, fault in enumerate(cases):
                    if fault in PUBLISHED_ACTIVE_FAULTS and not cluster.ms_options:
                        cluster.ms_options = ("--writer-group-window=0",)
                        for ms in ("ms", "ms2"):
                            cluster.crash(ms)
                            cluster.start(ms)
                            cluster.ready(ms)
                    layout = LAYOUTS[(LAYOUTS.index(initial[fault]) + occurrences[fault]) % len(LAYOUTS)]
                    occurrences[fault] += 1
                    row = dict(round=n, trial=i, seed=seed, fault=fault, layout=layout, data_seed=rng.getrandbits(64),
                               name=f"chaos-{i}", writer_policy="per-group" if cluster.ms_options else "adaptive", passed=False)
                    if fault == "transient_disk": row["return_delay_seconds"] = args.return_delay_seconds
                    if fault == "single_disk_append_retry": row["retry_seconds"] = args.retry_storm_seconds
                    manifest["trials"].append(row)
                    evidence.write_text(json.dumps(manifest, indent=2) + "\n")
                    cluster.workload(row).trial(rng)
                    row["passed"] = True
                    print(f"PASS round={n} trial={i} fault={fault} layout={layout}", flush=True)
                # Reopen every earlier Blob after subsequent independent faults.
                for row in manifest["trials"]:
                    if row["round"] == n:
                        action = {"business_namespace_restart": "verify-business-namespace",
                                  "namespace_reuse": "verify-replacement", "namespace_replace": "verify-replacement",
                                  "resize_restart": "verify-resize",
                                  "lose_writer_after_close": "verify-active", "restart_after_close": "verify-active",
                                  "single_disk_append_retry": "verify-retry"}.get(row["fault"], "verify")
                        cluster.workload(row).run("verify-range" if row["fault"].startswith("range_") else action)
                        row["final_readback"] = True
                cluster.check_live()
        passed = [row for row in manifest["trials"] if row["passed"]]
        coverage = {layout: sorted({row["fault"] for row in passed if row["layout"] == layout}) for layout in LAYOUTS}
        manifest["coverage_by_layout"] = coverage
        if args.require_fault_coverage:
            all_faults = set(FAULTS)
            if {row["fault"] for row in passed} != all_faults or not all(coverage.values()):
                raise RuntimeError("requested fault or layout coverage was not achieved")
            cycles = args.rounds * (args.trials // len(FAULTS))
            if cycles >= len(LAYOUTS) and any(set(faults) != all_faults for faults in coverage.values()):
                raise RuntimeError("missing fault/layout combination in the full campaign")
        manifest["passed"] = True
        return 0
    except BaseException:
        manifest["error"] = traceback.format_exc()
        raise
    finally:
        evidence.write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    raise SystemExit(main())
