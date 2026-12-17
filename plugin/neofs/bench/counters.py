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


class Counters:
    def __init__(self, cluster, env):
        self.env = env
        self.ms = [cluster.build / "kytestore_metaserver", "metrics", cluster.seeds,
                   f"--endpoint=127.0.0.1:{cluster.ports['ms']}"]
        self.ports = []
        for role in cluster.disks:
            text = cluster.log_path(role).read_text(errors="replace")
            self.ports.append(int(re.search(r"admin 127\.0\.0\.1:(\d+)", text)[1]))

    def metaserver(self):
        values = Counter()
        text = subprocess.check_output(self.ms, env=self.env, text=True, timeout=10)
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
        for port in self.ports:
            values.update(self.chunkserver(self.fresh(port, boundary)))
        if start:
            values.update(self.metaserver())
        return values

    def measure(self, command, out, timeout, owners):
        with subprocess.Popen(command, env={**self.env, "NEOFS_BENCH_COUNTERS": "1"}, text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
            pids = {f"nm.{shard}": owner.pid for shard, owner in enumerate(owners)}
            pids["client"] = process.pid

            def usage():
                return {name: process_usage(pid) for name, pid in pids.items()}

            timer = threading.Timer(timeout, process.kill)
            timer.start()
            try:
                before = None
                for line in process.stdout:
                    if line.strip() == "sample":
                        before = self.sample(True)
                        # Exclude waits for a new CS metrics snapshot at both boundaries.
                        start_usage = usage()
                    else:
                        if before is None:
                            raise RuntimeError("counter boundary missing")
                        resources = process_delta(start_usage, usage())
                        after = self.sample(False)
                        if any(after[key] < value for key, value in before.items()):
                            raise RuntimeError("a process counter reset during sampling")
                        row = json.loads(line)
                        row["rpc"] = dict(after - before)
                        row["processes"] = resources
                        print(json.dumps(row), file=out, flush=True)
                        before = None
                    process.stdin.write("\n")
                    process.stdin.flush()
                if process.wait() or before is not None:
                    raise RuntimeError(f"incomplete benchmark, exit {process.returncode}")
            finally:
                timer.cancel()
                if process.poll() is None:
                    process.kill()
