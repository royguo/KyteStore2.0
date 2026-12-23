"""Exercise independent KiteCache SDK processes on a disposable Coordinator, MS and four real ChunkServers."""
import argparse
from contextlib import ExitStack
from http.client import HTTPConnection
from pathlib import Path
from itertools import count
import selectors
import signal
import subprocess
import sys
import tempfile
import time
from threading import Lock

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / "tests/chaos"), str(ROOT / "tests/ut/integration")]
from bucket_chaos import exercise_data_plane
from shard_chaos import exercise_shards
from eviction_chaos import exercise_eviction, wait_for
from follower_chaos import exercise_followers
from forwarding_chaos import exercise_forwarding
from house_cleaner_chaos import exercise_house_cleaner
from recovery_chaos import exercise_recovery
from usage_chaos import exercise_large_files, exercise_usage
from training import exercise_training
from cluster_chaos import Cluster
from postgres_fixture import private_database
from temporary_postgres import TemporaryPostgres


class Child:
    def __init__(self, command, environment, log):
        self.wait_expiry = command[4] == "writer" and command[5] != "training"
        self.commands = Lock()  # One request and its matching response, even during training restart probes.
        self.p = subprocess.Popen(command, env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=log, text=True)

    def line(self):
        with selectors.DefaultSelector() as selector:
            selector.register(self.p.stdout, selectors.EVENT_READ)
            if not selector.select(40):
                raise TimeoutError(f"KiteCache client {self.p.pid} timed out")
        text = self.p.stdout.readline().split()
        assert text, (self.p.pid, self.p.poll())
        return (text[0], *map(int, text[1:]))

    def ask(self, command):
        with self.commands:
            self.p.stdin.write(command + "\n")
            self.p.stdin.flush()
            return self.line()

    def metrics(self, labels):
        name, port = self.ask("metrics")
        assert name == "metrics" and port
        conn = HTTPConnection("127.0.0.1", port, timeout=4)
        try:
            conn.request("GET", "/metrics")
            response = conn.getresponse()
            assert response.status == 200, response.status
            assert response.headers.get_content_type() == "application/openmetrics-text"
            assert response.headers.get_param("version") == "1.0.0"
            text = response.read().decode()
        finally:
            conn.close()
        prefix = "kytestore_kitecache_"
        assert text.endswith("# EOF\n") and f"# TYPE {prefix}request_duration_seconds histogram\n" in text
        samples = {}
        for line in text.splitlines():
            if line.startswith("#"):
                continue
            series, value = line.rsplit(" ", 1)
            assert series.startswith(prefix) and series not in samples, line
            samples[series] = value

        def count(metric, extra=""):
            return int(samples[f"{prefix}{metric}{{{labels}{extra}}}"])

        return count

    def close(self):
        if self.p.poll() is None:
            self.p.stdin.close()
            self.p.wait(timeout=10)
        self.p.stdout.close()

    def crash(self):
        self.p.kill()
        self.p.wait(timeout=5)
        if self.wait_expiry:
            # The test launcher, never the SDK, waits out the 600 ms registration before a restart.
            time.sleep(0.75)


def exercise(core, probe, work, large_files, forwarding, recovery, house_cleaner=False, training=None, follower=False):
    with ExitStack() as stack:
        pg = stack.enter_context(TemporaryPostgres()) if training else None
        env = stack.enter_context(private_database(pg.env if pg else None))
        # A 2+1 unaligned EC writer needs four placements, including the redo unit.
        cluster = Cluster(core, env, work, work, disk_count=4, second_metaserver=False,
                          default_chunks=large_files, image_mib=2048 if large_files else 512)
        stack.callback(cluster.close)
        cluster.bootstrap()
        log = stack.enter_context((work / "clients.log").open("a"))

        def start(cap=1048576, ns=1, role="writer", mode="open", shards=2, buckets=128,
                  copies=0, layout="replica", memtable=0, memory=0, threshold=16 << 10, eviction=(), ids=None,
                  max_open_buckets=None):
            # Each test deployment supplies its exact shard list, including single-process fixtures.
            placement = range(shards) if ids is None else ids
            config = {**env, "KITECACHE_TEST_SHARD_IDS": ",".join(map(str, placement))}
            if max_open_buckets is not None:
                config["KITECACHE_TEST_MAX_OPEN_BUCKETS"] = str(max_open_buckets)
            child = Child([probe, cluster.address, str(ns), str(cap), role, mode, str(shards), str(buckets),
                           str(copies), layout, str(memtable), str(memory), str(threshold), *map(str, eviction)],
                          # Only the services have storage. Even temporary DB directories must be unnecessary.
                          {**config, "TMPDIR": "/proc/kitecache-no-local-storage"}, log)
            if not training:
                stack.callback(child.close)
            return child

        if training:
            exercise_training(start, cluster, pg.root, training)
            return

        namespace_ids = count(2)

        def new_namespace():
            ns = next(namespace_ids)
            setup = start(ns=ns, mode="namespace")
            assert setup.p.wait(timeout=8) == 0
            return ns

        if large_files:
            exercise_large_files(start, new_namespace)
            return

        if not (forwarding or recovery or house_cleaner or follower):
            ns = new_namespace()
            # Fail before descriptor creation, then open different geometry on the same namespace.
            assert start(ns=ns, mode="over-budget", shards=1, buckets=1).line() == ("error", 1)
            owner = start(ns=ns, mode="managed", shards=2, buckets=8)
            opened = owner.line()
            assert opened[0] == "open", opened
            for i in range(32):
                assert owner.ask(f"put sample{i} {i}") == ("status", 0)
            stats = owner.metrics(f'namespace_id="{ns}",sdk_id="{opened[3]}",shard_id="0"')
            assert stats("memory_budget_bytes") == 128 << 20
            assert stats("rocksdb_memory_budget_bytes") == 80 << 20
            assert stats("blob_memory_budget_bytes") == 32 << 20
            assert stats("work_budget_bytes") == 16 << 20
            assert 0 < stats("blob_memory_reserved_bytes") <= stats("blob_memory_budget_bytes")
            assert 0 <= stats("blob_peak_inflight_rpcs") <= stats("blob_max_inflight_rpcs") == 4
            assert stats("max_calls") == 4 and stats("active_calls") == 0
            assert stats("rocksdb_compaction_threads") == 1 and stats("rocksdb_memtable_usage_bytes") > 0
            assert owner.ask("flush") == ("status", 0)
            replica = start(ns=ns, mode="managed", role="follower", shards=2, buckets=8)
            assert replica.line()[1:3] == opened[1:3]
            wait_for(replica, "get sample1", lambda v: v == ("get", 0, 1))
            replica.close()
            owner.close()
            # Resource limits are local. Reopen all buckets with a borrowed SDK and different settings.
            owner = start(ns=ns, shards=2, buckets=8)
            assert owner.line()[1:3] == opened[1:3]
            for i in range(32):
                assert owner.ask(f"get sample{i}") == ("get", 0, i)
            owner.close()
            print("PASS managed writer and follower budgets, rejected startup and borrowed SDK reopen", flush=True)
        if not forwarding and not recovery and not house_cleaner:
            exercise_followers(start, new_namespace, cluster)
        if follower:
            return
        if not forwarding and not recovery:
            exercise_house_cleaner(start, new_namespace)
        if house_cleaner:
            return
        if not recovery:
            exercise_forwarding(start, new_namespace, cluster)
        if not forwarding:
            exercise_recovery(start, new_namespace, cluster)
        if forwarding or recovery:
            return

        assert start(role="follower", max_open_buckets=128).line() == ("error", 2)
        clients = [start(ns=ns, ids=[i % 2]) for i, ns in enumerate((0, 1, 1, 0))]
        replies = [client.line() for client in clients]
        winners = [r for r in replies if r[0] == "open"]
        ids = {r[1:3] for r in winners}
        assert len(ids) == 1 and sorted(r[4] for r in winners) == [0, 1], replies
        assert sorted(r[3] for r in winners) == [1, 2] and replies.count(("error", 4)) == 2, replies
        print("PASS concurrent writers on namespace IDs 0 and 1 share one descriptor and one writer per shard", flush=True)
        for wrong in ({"cap": 1}, {"shards": 3}, {"buckets": 129}, {"copies": 2}, {"layout": "aw"}):
            assert start(**wrong).line() == ("error", 4)
        reader = start(ns=0, role="follower", copies=1, max_open_buckets=128)
        r = reader.line()
        assert r[0] == "open" and r[1:3] in ids
        assert reader.ask("snapshot")[1] == 3

        for client, reply in zip(clients, replies):
            if reply[0] == "open" and reply[4] == 0:
                client.crash()
        writer = min(r[3] for r in winners if r[4] == 1)
        until = time.monotonic() + 10
        while reader.ask("snapshot") != ("members", 2, 0, writer):
            assert time.monotonic() < until
            time.sleep(0.05)
        new = start(ids=[0])
        r = new.line()
        assert r[0] == "open" and r[1:3] in ids and r[4] == 0
        wait_for(reader, "snapshot", lambda v: v == ("members", 3, r[3], writer))
        print("PASS SIGKILL, lease expiry, fixed vacancy and explicit restart", flush=True)

        for client in clients + [reader, new]:
            client.close()
        reopened = start()
        assert reopened.line()[1:3] in ids
        holder = start(mode="hold-published")
        assert holder.line()[0] == "holding"
        assert start(role="follower", max_open_buckets=128).line()[1:3] in ids
        holder.crash()

        other = new_namespace()
        isolated = start(ns=other, cap=999)
        iso = isolated.line()
        assert iso[0] == "open" and iso[1:3] not in ids and iso[3:] == (1, 0)
        isolated.close()
        renamed = start(ns=other, cap=999, mode="rename")
        assert renamed.line()[1:3] == iso[1:3]
        print("PASS durable reopen, held grant, independent topology and stable identity after rename", flush=True)

        for mode, code in (("incomplete-head", 6), ("invalid-layout", 6), ("legacy-head", 29),
                           ("legacy-files", 29)):
            broken = new_namespace()
            malformed = start(ns=broken, mode=mode)
            assert malformed.p.wait(timeout=10) == 0
            assert start(ns=broken).line() == ("error", code)
            assert start(ns=broken, role="follower", max_open_buckets=128).line() == ("error", code)
        interrupted_ns = new_namespace()
        interrupted = start(ns=interrupted_ns, mode="hold-grant")
        assert interrupted.line() == ("holding", 1)
        interrupted.crash()
        replacement = start(ns=interrupted_ns)
        assert replacement.line()[0] == "open"
        assert replacement.ask("candidates") == ("candidates", 1)
        contenders = new_namespace()
        contestants = [(cap, start(ns=contenders, cap=cap)) for cap in (11, 12, 11, 12)]
        outcomes = [(cap, client.line()) for cap, client in contestants]
        winners = {cap for cap, reply in outcomes if reply[0] == "open"}
        assert len(winners) == 1, outcomes
        assert sum(reply[0] == "open" for _, reply in outcomes) == 1, outcomes
        assert all(reply[0] == "open" or reply == ("error", 4) for _, reply in outcomes)
        assert len({reply[1:3] for _, reply in outcomes if reply[0] == "open"}) == 1
        print("PASS corrupt descriptor, interrupted initialization, candidate cleanup and incompatible creators", flush=True)
        exercise_shards(start, new_namespace)
        exercise_eviction(start, new_namespace)
        exercise_usage(start, new_namespace)
        exercise_data_plane(start, cluster, new_namespace)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--core", type=Path, required=True, help="Directory containing the core server binaries")
    parser.add_argument("--probe", type=Path, required=True, help="Built kitecache_chaos_client executable")
    suite = parser.add_mutually_exclusive_group()
    suite.add_argument("--follower", action="store_true", help="Run only published follower views and OpenMetrics")
    suite.add_argument("--house-cleaner", action="store_true", help="Run only startup and orphan cleanup tests")
    suite.add_argument("--recovery", action="store_true", help="Run only fault classification and recovery tests")
    suite.add_argument("--forwarding", action="store_true", help="Run only multi-writer forwarding regressions")
    suite.add_argument("--large-files", action="store_true",
                       help="Run the 160 MiB default buffer regression with four 2 GiB CS disks")
    suite.add_argument("--training", action="store_true", help="Run the seeded multi-SDK sample loading campaign")
    parser.add_argument("--followers", type=int, help="Number of independent follower SDKs, 2 through 32 (default 2)")
    parser.add_argument("--samples", type=int, choices=(64, 128, 256, 512), help="Training corpus size (default 64)")
    parser.add_argument("--seconds", type=int, help="Training duration in seconds, default 60. Finish one fault cycle.")
    parser.add_argument("--seed", type=int, help="Training random seed, default 17001")
    parser.add_argument("--report", type=Path, help="New JSON path for training progress and final results")
    args = parser.parse_args()
    if args.training:
        # Let ExitStack reap the SDKs, servers, private PG primary and disk images on a timed stop.
        signal.signal(signal.SIGTERM, lambda sig, _: sys.exit(128 + sig))
        if not __debug__:
            parser.error("training checks require Python assertions")
        if args.followers is None:
            args.followers = 2
        if not 2 <= args.followers <= 32:
            parser.error("--followers must be between 2 and 32")
        if args.samples is None:
            args.samples = 64
        if args.seconds is None:
            args.seconds = 60
        if args.seconds < 1:
            parser.error("--seconds must be positive")
        if args.seed is None:
            args.seed = 17001
        if args.report:
            try:
                args.report.parent.mkdir(parents=True, exist_ok=True)
                args.report.touch(exist_ok=False)
            except OSError as exc:
                parser.error(f"cannot create report: {exc}")
    elif any(value is not None for value in (args.seconds, args.seed, args.report, args.followers, args.samples)):
        parser.error("--seconds, --seed, --report, --followers and --samples require --training")
    with tempfile.TemporaryDirectory(prefix="kitecache-chaos-") as tmp:
        work = Path(tmp)
        try:
            exercise(args.core.resolve(), args.probe.resolve(), work, args.large_files, args.forwarding,
                     args.recovery, args.house_cleaner, args if args.training else None, args.follower)
        except Exception:
            for log in sorted(work.glob("*.log")):
                with log.open("rb") as stream:
                    stream.seek(max(0, log.stat().st_size - (1 << 20)))
                    contents = stream.read().decode(errors="replace")
                print(f"{log.name}\n{contents[-2500:]}", file=sys.stderr)
                if log.name == "clients.log":
                    # Worker teardown can push the failing operation out of the tail.
                    issues = [line for line in contents.splitlines() if " status=" in line]
                    print("\n".join(issues[-12:]), file=sys.stderr)
            raise
