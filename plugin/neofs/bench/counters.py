"""Sample process usage and service counters outside timed application operations."""
from collections import Counter
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time


def process_usage(pid):
    # The parenthesized command field can contain spaces and closing parentheses.
    # Fields 14, 15 and 24 are user ticks, kernel ticks and resident pages.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12]), int(fields[21]) * os.sysconf("SC_PAGE_SIZE")


def process_delta(before, after):
    ticks = os.sysconf("SC_CLK_TCK")
    return {name: {"cpu_seconds": (cpu - before[name][0]) / ticks, "rss_bytes": rss}
            for name, (cpu, rss) in after.items()}


def cpu_group():
    """Optional cgroup v2 ceiling and counters shared by the local workload."""
    try:
        entry = next(line for line in Path("/proc/self/cgroup").read_text().splitlines() if line.startswith("0::/"))
        path = Path("/sys/fs/cgroup") / entry[4:]
        quota, period = (path / "cpu.max").read_text().split()
        if quota == "max":
            return None
        stat = dict(line.split() for line in (path / "cpu.stat").read_text().splitlines())
        return int(quota) / int(period), {k: int(stat[k]) for k in ("usage_usec", "nr_throttled", "nr_periods")}
    except (OSError, KeyError, ValueError, ZeroDivisionError, StopIteration):
        return None


def group_delta(before, after):
    if not before or not after or before[0] != after[0]:
        return None
    delta = {k: v - before[1][k] for k, v in after[1].items()}
    if min(delta.values()) < 0:
        return None
    return {"quota_cores": before[0], **delta}


class Counters:
    def __init__(self, cluster, env):
        self.env = env
        self.services = {role: proc.pid for role, proc in cluster.live.items()}
        self.ms = [cluster.build / "kytestore_metaserver", "metrics", cluster.seeds,
                   f"--endpoint=127.0.0.1:{cluster.ports['ms']}"]
        self.ports = []
        for role in cluster.disks:
            text = cluster.log_path(role).read_text(errors="replace")
            self.ports.append(int(re.search(r"admin 127\.0\.0\.1:(\d+)", text)[1]))

    def metaserver(self):
        return self.ms_requests(self.ms, self.env)

    @staticmethod
    def ms_requests(command, env):
        values = Counter()
        text = subprocess.check_output(command, env=env, text=True, timeout=10)
        for match in re.finditer(r'^kytestore_metaserver_rpc_requests_total\{operation="([^"]+)",outcome="([^"]+)"} (\d+)',
                                 text, flags=re.MULTILINE):
            name, outcome, count = match.groups()
            values[f"ms.{name}"] += int(count)
            if outcome != "ok":
                values[f"ms.{name}.{outcome}"] += int(count)
        if not values:
            raise RuntimeError("missing MS request counters")
        return values

    @staticmethod
    def fresh(port, boundary):
        # CS serves a periodically published snapshot. Do not attribute the previous phase's counters to this phase.
        until = time.monotonic() + 6
        while time.monotonic() < until:
            conn = HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                conn.request("GET", "/metrics")
                response = conn.getresponse()
                if response.status != 200:
                    raise RuntimeError("missing ChunkServer metrics")
                text = response.read().decode()
            finally:
                conn.close()
            match = re.search(r"^kytestore_metrics_snapshot_timestamp_seconds[{].*?[}] ([0-9.]+)", text, re.MULTILINE)
            if match and float(match[1]) >= boundary:
                return text
            time.sleep(0.08)
        raise RuntimeError("stale ChunkServer metrics snapshot")

    @staticmethod
    def chunkserver(text):
        values = Counter()
        pattern = r'^kytestore_chunkserver_(requests|failed|io_bytes)_total\{[^}]*operation="(read|append)"[^}]*} (\d+)'
        for metric, op, count in re.findall(pattern, text, flags=re.MULTILINE):
            values[f"cs.{op}.{metric}"] += int(count)
        if not values:
            raise RuntimeError("missing ChunkServer I/O counters")
        # Sum histograms across disks before differencing the snapshots.
        # Capture server time separately from end-to-end queueing in the SDK.
        pattern = (r'^kytestore_chunkserver_request_duration_seconds_(count|sum)'
                   r'\{[^}]*operation="(read|append)"[^}]*} ([0-9.eE+\-]+)')
        for field, op, value in re.findall(pattern, text, flags=re.MULTILINE):
            if field == "count":
                values[f"cs.{op}.duration_count"] += int(value)
            else:
                values[f"cs.{op}.duration_us"] += round(float(value) * 1_000_000)
        # Request bytes and physical submissions differ for partial pages, sparse
        # ranges and replica writes. Keep each stage's own denominator.
        pattern = r'^kytestore_chunkserver_io_size_bytes_(sum|count)\{([^}]*)} (\d+)'
        for field, labels, value in re.findall(pattern, text, flags=re.MULTILINE):
            tags = dict(re.findall(r'(operation|stage)="([^"]+)"', labels))
            if tags.get("operation") in ("read", "append") and "stage" in tags:
                name = "bytes" if field == "sum" else "count"
                values[f"cs.{tags['operation']}.{tags['stage']}.{name}"] += int(value)
        pattern = r'^kytestore_chunkserver_rtc_data_(bytes|requests)_total\{[^}]*worker="(\d+)"[^}]*} (\d+)'
        for metric, worker, value in re.findall(pattern, text, flags=re.MULTILINE):
            values[f"cs.rtc.{worker}.{metric}"] += int(value)
        pattern = (r'^kytestore_chunkserver_multi_read_'
                   r'(requests|ranges|saved_ios|split_retries|failed_ranges)_total\{[^}]*} (\d+)')
        for field, value in re.findall(pattern, text, flags=re.MULTILINE):
            values[f"cs.multi_read.{field}"] += int(value)
        # Failed attempts can be explicit pre-dispatch throttles. Preserve the
        # server's reason and status independently of the final file outcomes.
        for metric, label in (("admission_decisions", "reason"), ("errors", "code")):
            pattern = rf'^kytestore_chunkserver_{metric}_total\{{[^}}]*{label}="([^"]+)"[^}}]*}} (\d+)'
            for reason, count in re.findall(pattern, text, flags=re.MULTILINE):
                values[f"cs.{metric}.{reason}"] += int(count)
        return values

    def sample(self, start):
        boundary = time.time()
        values = Counter() if start else self.metaserver()
        for index, port in enumerate(self.ports):
            disk = self.chunkserver(self.fresh(port, boundary))
            values.update(disk)
            # Worker IDs are local to a CS. Keep the distribution as well as
            # the aggregate so a single busy replica is visible on loopback.
            for name, count in disk.items():
                if name.startswith("cs.rtc.") or name in ("cs.read.requests", "cs.append.requests"):
                    values[f"cs{index}.{name[3:]}"] = count
        if start:
            values.update(self.metaserver())
        return values

    def measure(self, command, out, timeout, owners):
        with subprocess.Popen(command, env={**self.env, "NEOFS_BENCH_COUNTERS": "1"}, text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
            pids = {f"nm.{shard}": owner.pid for shard, owner in enumerate(owners)}
            pids["client"] = process.pid
            pids.update(self.services)

            def usage():
                return {name: process_usage(pid) for name, pid in pids.items()}

            expired = threading.Event()

            def stop():
                expired.set()
                process.kill()

            def check_timeout():
                if expired.is_set():
                    raise TimeoutError(f"benchmark exceeded --timeout {timeout}s including metrics collection")

            timer = threading.Timer(timeout, stop)
            timer.start()
            try:
                before = None
                for line in process.stdout:
                    if line.strip() == "sample":
                        before = self.sample(True)
                        check_timeout()
                        # Exclude waits for a new CS metrics snapshot at both boundaries.
                        start_usage = usage()
                        group = cpu_group()
                    else:
                        if before is None:
                            raise RuntimeError("counter boundary missing")
                        cpu = group_delta(group, cpu_group())
                        resources = process_delta(start_usage, usage())
                        after = self.sample(False)
                        check_timeout()
                        if any(after[key] < value for key, value in before.items()):
                            raise RuntimeError("a process counter reset during sampling")
                        row = json.loads(line)
                        row["rpc"] = dict(after - before)
                        row["processes"] = resources
                        if cpu:
                            row["cpu_group"] = cpu
                        print(json.dumps(row), file=out, flush=True)
                        before = None
                    # A buffered flush after a timeout can raise a second
                    # BrokenPipeError during close and hide the actual cause.
                    check_timeout()
                    os.write(process.stdin.fileno(), b"\n")
                code = process.wait()
                check_timeout()
                if code or before is not None:
                    raise RuntimeError(f"incomplete benchmark, exit {code}")
            except BrokenPipeError as error:
                check_timeout()
                raise RuntimeError("benchmark stopped during counter collection") from error
            finally:
                timer.cancel()
                if process.poll() is None:
                    process.kill()
