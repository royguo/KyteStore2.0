"""Load deterministic training samples while killing and replacing real SDK processes."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import random
import signal
import tempfile
import time
from threading import Event

from shard_chaos import key_for


# Two writers serve four buckets. Samples and replicated metadata fit well below the four 512 MiB CS images.
# Each allowed corpus size is divisible by four. Spread all four payload sizes across every bucket.
SIZES = (4096, 8192, 32768, 65536)
WRITERS = ("w0", "w1")
FAULTS = ("writer", "scoped", "follower", "all-writers", "worker-wave")
TRANSIENT = (4, 8, 10, 11)  # Conflict, busy, deadline, unavailable during ownership transitions.


def footprint(roots):
    total = 0
    for root in roots:
        for path in root.rglob("*"):
            try:
                total += path.stat().st_blocks * 512
            except FileNotFoundError:
                pass  # PostgreSQL recycles WAL concurrently.
    return total


def percentile_summary(values):
    ordered = sorted(values)
    return dict(n=len(ordered), p50=ordered[(len(ordered) - 1) // 2],
                p99=ordered[math.ceil(0.99 * len(ordered)) - 1], maximum=ordered[-1])


class Training:
    def __init__(self, start, cluster, pg_root, args, pool):
        self.start, self.cluster, self.pg_root, self.args = start, cluster, pg_root, args
        self.pool, self.clients = pool, {}
        self.samples = [(key_for(i, args.samples), SIZES[(i // 4) % len(SIZES)]) for i in range(args.samples)]
        self.followers = tuple(f"f{i}" for i in range(args.followers))
        self.roles = {"w0": "writer", "w1": "writer", "scoped": "follower", **dict.fromkeys(self.followers, "follower")}
        self.descriptor = None
        # A slow machine can finish fewer batches. Keep victim selection independent of throughput.
        self.fault_rng = random.Random(args.seed)
        self.data_rng = random.Random(args.seed ^ 0xA510)
        self.versions = [0] * len(self.samples)
        self.counts, self.faults = Counter(), Counter()
        self.latency = defaultdict(list)
        self.begin = self.last_report = time.monotonic()
        self.peak_bytes = 0
        self.last_event = "starting"

    def record(self, kind, since):
        self.latency[kind].append(round((time.monotonic() - since) * 1000, 2))

    def checkpoint(self, status, error=None):
        now = time.monotonic()
        self.last_report = now
        if not error:
            self.cluster.check_live()
            for name in self.followers:
                if name in self.clients:
                    self.follower_stats(name)
            for name, client in self.clients.items():
                assert client.p.poll() is None, (name, client.p.returncode)
            self.peak_bytes = max(self.peak_bytes, footprint([self.cluster.output, self.pg_root]))
            if self.peak_bytes >= 5 << 30:
                raise RuntimeError("training scratch approached the 6 GiB limit")
            # Limit captured output while keeping the current processes and their open descriptors.
            for path in self.cluster.output.glob("*.log"):
                if path.stat().st_blocks * 512 > 32 << 20:
                    with path.open("r+b") as log:
                        log.truncate(0)
        report = dict(status=status, seed=self.args.seed, target_seconds=self.args.seconds,
                      sdk_processes=len(self.roles), followers=len(self.followers), samples=len(self.samples),
                      elapsed_seconds=round(now - self.begin, 2), last_event=self.last_event,
                      counts=dict(self.counts), faults=dict(self.faults), peak_scratch_bytes=self.peak_bytes,
                      latency_ms={k: percentile_summary(v) for k, v in self.latency.items()})
        if error:
            report["error"] = repr(error)
        encoded = json.dumps(report, sort_keys=True)
        if self.args.report:
            # Supervisors may poll the report throughout a long run.
            with tempfile.NamedTemporaryFile("w", dir=self.args.report.parent, delete=False) as out:
                out.write(encoded + "\n")
            Path(out.name).replace(self.args.report)
        print("TRAINING", encoded, flush=True)

    def launch(self, name):
        assert name not in self.clients
        ids = [WRITERS.index(name)] if name in WRITERS else ([0] if name == "scoped" else [0, 1])
        child = self.start(ids=ids, mode="training", role=self.roles[name], shards=2, buckets=4, cap=32 << 20,
                           memtable=8 << 20, memory=96 << 20)
        self.clients[name] = child
        hello = child.line()
        assert hello[0] == "open" and hello[3] and hello[4] in (0, 1), (name, hello)
        if self.descriptor is None:
            self.descriptor = hello[1:3]
        assert hello[1:3] == self.descriptor, (name, hello, self.descriptor)
        child.sdk_id, child.shard = hello[3:]
        child.head_totals = (0, 0)
        child.refresh_totals = (0, 0, 0, 0)
        self.counts["started_" + self.roles[name]] += 1

    def kill(self, name):
        child = self.clients[name]
        assert child.p.poll() is None, (name, child.p.returncode)
        if name in self.followers:
            self.follower_stats(name)
        child.crash()
        assert child.p.returncode == -signal.SIGKILL, (name, child.p.returncode)
        child.p.stdin.close()
        child.close()
        del self.clients[name]
        self.counts["killed_" + self.roles[name]] += 1

    def wait_routes(self):
        writers = [self.clients[name] for name in WRITERS if name in self.clients]
        assert len({w.shard for w in writers}) == len(writers)
        all_ids = (0, 1, 2, 3)
        owners = {bucket: w.sdk_id for w in writers for bucket in all_ids
                  if bucket % 2 == w.shard}
        deadline = time.monotonic() + 15
        while True:
            waiting = []
            for w in writers:
                row = w.ask("local")
                assert row[:2] == ("local", w.shard) and row[2], row
                assert row[3:] == tuple(range(w.shard, 4, 2)), row
            for name in (*WRITERS, "scoped"):
                if name not in self.clients:
                    continue
                for bucket in all_ids:
                    owner = owners.get(bucket)
                    row = self.clients[name].ask(f"owner {bucket}")
                    assert row[1] in (0, 11), row
                    matches = row == ("owner", 0, owner) if owner else row[1] == 11
                    if not matches:
                        waiting.append((name, bucket, row, owner))
            if not waiting:
                return
            assert time.monotonic() < deadline, waiting
            time.sleep(0.04)

    def wait_read_routes(self):
        # Writer registration can already be stable while a killed reader still has an unexpired Coordinator
        # membership. Probe the actual rotation instead of sleeping for a guessed number of leases.
        # The steady-state checks below still reject every writer error, including UNAVAILABLE.
        since = time.monotonic()
        readers = {self.clients[name].sdk_id for name in self.followers}
        for name in WRITERS:
            origin = self.clients[name]
            remote = next(w for w in WRITERS if w != name)
            targets = readers | {self.clients[remote].sdk_id}
            i = 1 - origin.shard
            if not i:
                targets.add(self.clients["scoped"].sdk_id)
            key, size = self.samples[i]
            while True:
                seen = []
                for _ in range(2 * len(targets)):
                    reply = origin.ask(f"sample-route {key} {size}")
                    _, code, version, valid, calls, dest = reply
                    assert calls == 1 and dest != origin.sdk_id, (name, reply)
                    if code:
                        assert code in TRANSIENT and (version, valid) == (0, 0), (name, key, reply)
                        self.counts["route_transition_errors"] += 1
                        if dest not in targets:
                            self.counts["departed_read_targets"] += 1
                        break
                    assert (version, valid) == (self.versions[i], 1), (name, key, reply)
                    seen.append(dest)
                # The same complete order twice rules out a dead SDK hiding just past the first cycle.
                cycle = seen[:len(targets)]
                if set(cycle) == targets and seen == cycle + cycle:
                    self.counts["verified_route_cycles"] += 2
                    self.counts["verified_route_reads"] += len(seen)
                    break
                assert time.monotonic() < since + 15, (name, targets, seen, reply)
                time.sleep(0.03)
        self.record("read_routes_converged", since)

    def verified_read(self, name, i, expected, prior, transition, retries):
        key, size = self.samples[i]
        deadline = time.monotonic() + 12
        while True:
            reply = self.clients[name].ask(f"sample-get {key} {size}")
            if reply == ("sample", 0, expected, 1):
                return
            # Even during a writer vacancy, a committed sample may never go missing or be silently corrupted.
            if prior and reply == ("sample", 0, prior, 1):
                retries["old_view_reads"] += 1
            else:
                allowed = TRANSIENT if transition else (8, 11) if name in self.followers or name == "scoped" else ()
                assert reply[1] in allowed and reply[2:] == (0, 0), (name, key, reply, expected, prior)
                retries["read_retry_" + str(reply[1])] += 1
            assert time.monotonic() < deadline, (name, key, reply, expected)
            time.sleep(0.03)

    def verify(self, names, indices, prior=None, transition=False, expected=None):
        # One in-flight command per process. Each process checks every payload byte against key and version.
        def run(name):
            retries = Counter()
            for i in indices:
                want = expected[i] if expected else self.versions[i]
                self.verified_read(name, i, want, prior.get(i, 0) if prior else 0, transition, retries)
            return retries

        for retries in self.pool.map(run, names):
            self.counts.update(retries)
        for name in names:
            self.counts["verified_" + self.roles[name]] += len(indices)
        self.counts["verified_bytes"] += len(names) * sum(self.samples[i][1] for i in indices)

    def publish(self, indices):
        previous = {i: self.versions[i] for i in indices}
        writers = [name for name in WRITERS if name in self.clients]
        owners = {self.clients[name].shard: name for name in writers}
        for i in indices:
            key, size = self.samples[i]
            version = (self.counts["publications"] + 1) * 1000 + i
            # Publish through a remote writer only when both shards are served.
            writer = self.clients[owners[1 - i % 2]]
            reply = writer.ask(f"sample-put {key} {version} {size}")
            assert reply == ("sample", 0, version, 1), (key, reply)
            self.counts["sample_puts"] += 1
            self.counts["written_bytes"] += size
            self.versions[i] = version
        if "scoped" in self.clients:
            for i in indices:
                self.verify((owners[i % 2],), (i,))
            # No disk pressure, TTL or MemTable rollover. The new values are private until Flush.
            self.verify(self.followers, indices, expected=previous)
            self.counts["private_updates_hidden"] += len(indices) * len(self.followers)
        results = list(self.pool.map(lambda name: self.clients[name].ask("flush"), writers))
        assert results == [("status", 0)] * len(writers), results
        self.counts["publications"] += 1
        if "scoped" in self.clients:
            since = time.monotonic()
            self.verify(self.followers, indices, previous)
            self.verify(("scoped",), indices, previous)
            self.record("follower_visible_after_flush", since)

    def follower_stats(self, name):
        child = self.clients[name]
        status = child.ask("follower")
        assert status[0] == "follower" and status[-1] == 0 and status[1] <= 4, (name, status)
        assert child.ask("peer-calls") == ("calls", 0), name
        for field, value, old in zip(("changed", "unchanged", "errors", "fallbacks"), status[3:], child.refresh_totals):
            assert value >= old
            self.counts["follower_" + field] += value - old
        child.refresh_totals = status[3:]
        counts = child.ask("head-io")[1:]
        for field, value, old in zip(("head_batches", "head_slots"), counts, child.head_totals):
            self.counts["follower_" + field] += value - old
        assert counts[1] >= counts[0] and counts[1] <= 4 * counts[0], counts
        child.head_totals = counts

    def fault(self, kind):
        # Keep a data loader active throughout failure detection, recovery and explicit restart.
        # Faults can touch indices 0 and 1. Probe the rest of the already committed corpus.
        observer = self.fault_rng.choice(self.followers)
        done = Event()

        def load():
            cursor, verified, retries = 4, 0, Counter()
            while not done.is_set() or not verified:
                self.verified_read(observer, cursor, self.versions[cursor], 0, True, retries)
                verified += 1
                cursor = cursor + 1 if cursor + 1 < len(self.samples) else 4
                done.wait(0.003)
            return verified, retries

        task = self.pool.submit(load)
        try:
            candidates = tuple(name for name in self.followers if name != observer)
            self.interrupt(kind, candidates)
        finally:
            done.set()
            verified, retries = task.result()
            self.counts["verified_during_failure"] += verified
            self.counts.update(retries)

    def interrupt(self, kind, candidates):
        self.last_event = kind
        since = time.monotonic()
        check = tuple(range(4))
        if kind == "writer":
            victim = self.fault_rng.choice(WRITERS)
            survivor = WRITERS[1 - WRITERS.index(victim)]
            self.last_event = "writer-" + victim
            child = self.clients[victim]
            lost_shard = child.shard
            # Appending the same suffix twice preserves FNV-1a parity. This private key lives on the
            # victim and never overlaps the committed corpus. Kill inside Sync to interrupt a real upload.
            seq = self.faults[kind] + 1
            scratch = key_for(lost_shard, 2) + (f"-pending-{seq}" * 2)
            assert child.ask(f"sample-put {scratch} {seq} 4096") == ("sample", 0, seq, 1)
            assert child.ask("block-flush") == ("blocked",)
            since = time.monotonic()
            self.kill(victim)
            self.wait_routes()
            self.verify((survivor, "scoped", *self.followers), check, transition=True)
            self.record("writer_vacancy", since)
            rejected = self.clients[survivor].ask(f"sample-put {scratch} 777 4096")
            assert rejected == ("sample", 11, 0, 0), rejected
            self.counts["vacant_writes_rejected"] += 1
            since = time.monotonic()
            self.launch(victim)
            interrupted = self.clients[victim].ask(f"sample-get {scratch} 4096")
            assert interrupted in (("sample", 2, 0, 0), ("sample", 0, seq, 1)), interrupted
            self.counts["interrupted_" + ("lost" if interrupted[1] else "retained")] += 1
        elif kind == "worker-wave":
            # Lose a writer, a reader with one subscription and several training workers together.
            # The surviving writer retains its exact stripe. Readers continue to use published data.
            victim = self.fault_rng.choice(WRITERS)
            loaders = self.fault_rng.sample(candidates, len(self.followers) // 2)
            group = [victim, "scoped", *loaders]
            old_ids = {name: self.clients[name].sdk_id for name in group}
            for name in group:
                self.kill(name)
            self.wait_routes()
            self.verify(tuple(self.clients), check, transition=True)
            self.record("wave_vacancy", since)
            since = time.monotonic()
            # Cold replacements first read every bucket while just one writer is present.
            for name in loaders:
                self.launch(name)
            self.verify(loaders, check)
            self.launch("scoped")
            self.launch(victim)
            for name in group:
                assert self.clients[name].sdk_id > old_ids[name], (name, old_ids[name])
        elif kind == "all-writers":
            for name in WRITERS:
                self.kill(name)
            deadline = time.monotonic() + 15
            while self.clients["scoped"].ask("snapshot")[2:] != (0, 0):
                assert time.monotonic() < deadline, "dead writers still registered"
                time.sleep(0.05)
            self.verify(("scoped",), check, transition=True)
            # Start cold only after Coordinator no longer has a writer. A forwarded read cannot serve this view.
            cold = self.fault_rng.choice(candidates)
            self.kill(cold)
            self.launch(cold)
            self.verify((cold,), range(len(self.samples)))
            self.follower_stats(cold)
            self.counts["cold_without_writer"] += 1
            self.record("cold_without_writer", since)
            since = time.monotonic()
            for name in WRITERS:
                self.launch(name)
        else:
            victim = self.fault_rng.choice(candidates) if kind == "follower" else "scoped"
            self.last_event = "scoped-reader" if kind == "scoped" else kind + "-" + victim
            self.kill(victim)
            self.launch(victim)
        self.wait_routes()
        self.verify(tuple(self.clients), check, transition=True)
        self.wait_read_routes()
        self.record("restart_" + kind, since)
        self.faults[kind] += 1

    def run(self):
        self.checkpoint("starting")
        for name in WRITERS:
            self.launch(name)
        self.wait_routes()
        self.publish(range(len(self.samples)))
        for name in ("scoped", *self.followers):
            self.launch(name)
        self.wait_routes()
        # New members can observe one another at different times.
        # Use the bounded transition window only during registration, never for stable reads.
        self.verify(tuple(self.clients), range(len(self.samples)), transition=True)
        self.wait_read_routes()
        for name in ("scoped", *self.followers):
            assert self.clients[name].ask("sample-put forbidden 1 128") == ("sample", 29, 0, 0)
            assert self.clients[name].ask("sample-get forbidden 128") == ("sample", 2, 0, 0)
        self.checkpoint("ready")
        deadline = self.begin + self.args.seconds
        fault_interval = min(30, self.args.seconds / 6)
        next_fault = next_publish = time.monotonic()
        order = []
        while time.monotonic() < deadline or len(self.faults) < len(FAULTS):
            now = time.monotonic()
            if now >= next_publish:
                self.publish([self.data_rng.randrange(len(self.samples) // 2) * 2 + b for b in range(2)])
                next_publish = now + 4
            if now >= next_fault:
                if not order:
                    order = self.fault_rng.sample(FAULTS, len(FAULTS))
                self.fault(order.pop())
                self.checkpoint("running")
                next_fault = time.monotonic() + self.fault_rng.uniform(0.5, 1.5) * fault_interval
            # Keep read load bounded on a shared four-core host. Large values use BlobDB.
            self.verify(tuple(self.clients), self.data_rng.sample(range(len(self.samples)), 4))
            self.counts["batches"] += 1
            if time.monotonic() - self.last_report >= 15:
                self.checkpoint("running")
            time.sleep(0.08)
        self.verify(tuple(self.clients), range(len(self.samples)))
        for name in self.followers:
            self.follower_stats(name)
        self.checkpoint("passed")


def exercise_training(start, cluster, pg_root, args):
    with ThreadPoolExecutor(args.followers + 4) as pool:
        run = Training(start, cluster, pg_root, args, pool)
        try:
            run.run()
        except BaseException as error:
            run.checkpoint("failed", error)
            raise
        finally:
            for client in run.clients.values():
                if client.p.poll() is None:
                    client.crash()
                client.p.stdin.close()
                client.close()
