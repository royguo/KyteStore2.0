"""Negative controls for the process-level chaos assertions."""

import socket
import unittest

from co_link import CoordinatorLink

from chaos_checks import (ACTIONS, OUTAGE_SECONDS, check_alias_observation, check_fencing, check_gc_sample, check_inspection, check_ms_exit, check_quiet, check_reads,
                          check_verified, ms_options, progress, schedule)


class FaultPlan(unittest.TestCase):
    def test_ordered_alias_reads(self):
        sample = dict(name="not_found", home="ok", inode=8, nlink=2)
        self.assertTrue(check_alias_observation(sample, 8))
        for change in ({"nlink": 1}, {"name": "ok"}, {"name": "busy"}, {"home": "unavailable"}):
            self.assertFalse(check_alias_observation({**sample, **change}, 8))
        for change in ({"home": "not_found"}, {"name": "conflict"}, {"nlink": 0}, {"inode": 9}):
            with self.assertRaises(RuntimeError):
                check_alias_observation({**sample, **change}, 8)

    def test_offline_exit_codes_and_coverage(self):
        busy = dict(stage="inspect", result="incomplete", checked=0, status=8)
        clean = dict(stage="complete", result="clean", status=0, checked=2, files=1, meta_blobs=2,
                     transactions=0, unpublished_records=0, counter_drift=0, streams=0)
        check_inspection(2, busy, True)
        check_inspection(0, clean, False)
        abandoned = {**clean, "streams": 2, "result": "recovery_required"}
        check_inspection(3, abandoned, False, True)
        with self.assertRaises(RuntimeError):
            check_inspection(0, clean, False, True)
        with self.assertRaises(RuntimeError):
            check_inspection(3, abandoned, False)
        with self.assertRaises(RuntimeError):
            check_inspection(0, clean, True)
        for change in (busy, {"checked": 1}, {"unpublished_records": 1}, {"transactions": 1},
                       {"counter_drift": 1}, {"result": "corrupt"}, {"files": 0}):
            with self.assertRaises(RuntimeError):
                check_inspection(0, {**clean, **change}, False)
        with self.assertRaises(RuntimeError):
            check_inspection(3, clean, False)

    def test_four_shard_check_requires_every_head(self):
        clean = dict(stage="complete", result="clean", status=0, checked=4, files=5, meta_blobs=4,
                     transactions=0, unpublished_records=0, counter_drift=0, streams=0)
        check_inspection(0, clean, False, shards=4)
        for missing in ({"checked": 2}, {"checked": 3}, {"meta_blobs": 3}):
            with self.assertRaises(RuntimeError):
                check_inspection(0, {**clean, **missing}, False, shards=4)

    def test_directional_co_outage(self):
        with socket.socket() as server:
            server.bind(("127.0.0.1", 0))
            server.listen()
            server.settimeout(3)
            with CoordinatorLink(server.getsockname()[1]) as link:
                link.cut("reply")
                with self.assertRaises(RuntimeError):
                    link.restore()
                for direction in ("request", "reply", None):
                    if direction:
                        link.cut(direction)
                    with socket.create_connection(link.server_address, timeout=3) as nm, server.accept()[0] as co:
                        co.settimeout(3)
                        nm.sendall(b"x")
                        if direction == "request":
                            self.assertEqual(co.recv(1), b"")
                        else:
                            self.assertEqual(co.recv(1), b"x")
                            co.sendall(b"y")
                        self.assertEqual(nm.recv(1), b"" if direction else b"y")
                        if direction:
                            link.restore()

    def test_ms_replacement_owns_its_discovery_endpoint(self):
        self.assertEqual(ms_options(schedule(180, 32, ["disk", "pause"], 321, 1500)), ())
        plan = schedule(180, 32, ["disk", "kill", "pause", "ms", "restart"], 321, 1500)
        flag, = ms_options(plan)
        key, interval = flag.split("=")
        self.assertEqual(key, "--heartbeat-interval-seconds")
        self.assertGreater(int(interval), 0)
        # Even the last heartbeat immediately before a crash must expire before reuse.
        self.assertLess(2 * int(interval), OUTAGE_SECONDS)
        self.assertGreater(OUTAGE_SECONDS, 9)

    def test_gc_reconciles_one_shard(self):
        sample = ("NeoFS gc namespace=1 shard=0 meta_bytes=170 data_bytes=300 data_live_bytes=260 "
                  "data_obsolete_bytes=40 pending_bytes=20 backlog_bytes=60 reachable_logical_bytes=470 estimated_physical_bytes=24576 "
                  "data_writing=5 data_unpublished=2 data_ready=1 meta_physical_bytes=12288 data_physical_bytes=12288")
        check_gc_sample(sample, 0)
        for shard, line in [(1, sample), (0, sample + " shard=0"), (0, sample[:-1]),
                            (0, sample.replace("data_writing=5", "data_writing=1")),
                            (0, sample.replace("backlog_bytes=60", "backlog_bytes=20")),
                            (0, sample.replace("data_ready=1", "data_ready=3")),
                            (0, sample.replace("data_writing=5", "data_writing=4097")),
                            (0, sample.replace("=470", "=300")), (0, sample.replace("=40", "=60")),
                            (0, sample.replace("=12288", "=100").replace("=24576", "=200")),
                            (0, sample.replace("data_bytes=300 ", ""))]:
            with self.subTest(line=line), self.assertRaises(RuntimeError):
                check_gc_sample(line, shard)

    def test_seeded_cycle(self):
        actions = ["disk", "kill", "pause", "ms", "restart", "both", "kill", "co_partition", "co_reply"]
        faults = schedule(1200, 32, actions, 8646, 1500)
        self.assertEqual(schedule(1200, 32, actions, 8646, 1500), faults)
        self.assertEqual({f.action for f in faults}, ACTIONS)
        self.assertEqual(len(faults), 37)
        for action in ("kill", "pause", "restart"):
            self.assertEqual({f.shard for f in faults if f.action == action}, {0, 1})
        self.assertGreaterEqual(min(b.offset - a.offset for a, b in zip(faults, faults[1:])), 30)
        self.assertLess(faults[-1].offset + 25, 1200)

    def test_invalid_or_silent_skip(self):
        for args in ((0, 0, ["kill"], 0), (35, 30, ["kill"], 0), (200, 29, ["kill"], 0),
                     (200, 35, [], 0), (200, 35, ["unknown"], 0), (200, 35, ["kill"], 2001)):
            seconds, interval, actions, jitter = args
            with self.subTest(args=args), self.assertRaises(ValueError):
                schedule(seconds, interval, actions, 5, jitter)
        self.assertEqual(schedule(1, 0, ["both"], 5, 0), [])


class Evidence(unittest.TestCase):
    def test_read_attempts_and_application_errors(self):
        ok = dict(calls=10, shard=1, errors=0, sdk_errors=3, retries=3, recovered=1, gap_us=7000000)
        check_reads([ok], "on", True)
        raw = dict(ok, errors=3, retries=0, recovered=0)
        check_reads([raw], "off", False)
        for row, mode, retry in [(ok, "on", False), (ok, "healthy", True), (raw, "on", True),
                                 (dict(ok, retries=4), "on", True), (dict(ok, recovered=-1), "on", True),
                                 (dict(ok, shard=4), "on", True), (dict(ok, calls=0), "on", True)]:
            with self.subTest(row=row), self.assertRaises(RuntimeError):
                check_reads([row], mode, retry)

    def test_healthy_shard_makes_progress(self):
        healthy = dict(calls=10, shard=4, errors=0, sdk_errors=0, retries=0, recovered=0, gap_us=5000001)
        with self.assertRaises(RuntimeError):
            check_reads([healthy], "on", True)
        check_reads([dict(healthy, gap_us=1000)], "on", True)

    def setUp(self):
        self.row = dict(ms=1000, reads0=3, reads1=4, writes0=2, writes1=3, confirmed=5,
                        unknown=2, unknown_resolved=2, reconciled_before=1, reconciled_after=1,
                        walks=1, trees=1, batch_calls=6, create_batches=1, ingest_batches=1, rename_batches=1,
                        unlink_batches=1, overwrite_batches=1)
        self.start = {key: 0 for key in self.row}

    def test_each_healthy_shard_must_progress(self):
        self.assertEqual(progress(self.row, self.row, [0, 1], True, 20), {})
        for field in ("reads0", "writes0", "reads1", "writes1"):
            row = {**self.row, field: 0}
            with self.subTest(field=field):
                self.assertFalse(progress(self.start, row, [0, 1], True, 20))
                healthy = 1 - int(field[-1])
                self.assertTrue(progress(self.start, row, [healthy], True, 20))
        with self.assertRaises(RuntimeError):
            progress(self.start, dict(self.row, writes0=-1), [0], True, 20)

    def test_paused_parent(self):
        # A blocked path walk cannot prevent progress through an open directory.
        # Conversely a completed walk cannot substitute for shard-local reads.
        blocked = dict(self.row, ms=2000, reads1=6, writes1=5, hdfs_checks=0)
        self.assertEqual(progress(self.row, blocked, [1], True, 200), {1: {"reads": 2, "writes": 2}})
        check_quiet(self.row, blocked, [0])
        stalled = dict(blocked, reads1=self.row["reads1"], hdfs_checks=100, walks=10)
        self.assertFalse(progress(self.row, stalled, [1], True, 200))

    def test_read_only_and_mutation_only(self):
        reads = dict(self.row, writes0=0, writes1=0)
        self.assertTrue(progress(self.start, reads, [0, 1], True, 0))
        writes = dict(self.row, reads0=0, reads1=0)
        self.assertTrue(progress(self.start, writes, [0, 1], False, 1000))
        self.assertFalse(progress(self.start, writes, [0, 1], True, 1000))

    def test_reconciliation_and_coverage(self):
        check_verified(self.row, True, 20, True)
        for field in ("walks", "trees", "batch_calls", "create_batches", "ingest_batches", "overwrite_batches", "rename_batches",
                      "unlink_batches", "confirmed", "unknown_resolved", "reconciled_after", "reads1"):
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                check_verified({**self.row, field: 0}, True, 20, True)
        # Other transient calls can account for many reconciled keys. They cannot
        # stand in for an unresolved ambiguous RPC.
        with self.assertRaises(RuntimeError):
            check_verified(dict(self.row, unknown_resolved=1, reconciled_after=500), True, 20, True)

    def test_no_traffic_on_an_expired_shard(self):
        after = dict(self.row, ms=4000, reads1=9, writes1=11)
        check_quiet(self.row, after, [0])
        with self.assertRaises(RuntimeError):
            check_quiet(self.row, after, [0, 1])
        for row in (None, self.row, dict(after, reads0=7), dict(after, writes0=6)):
            with self.subTest(row=row), self.assertRaises(RuntimeError):
                check_quiet(self.row, row, [0])

    def test_commit_can_fail_closed_before_renewal(self):
        stat = "NeoFS storage failed op=stat blob=42 status=11 cause=0"
        failed = "NeoFS stopped serving after group failure shard=0 stage=commit status=12 mutations=3 lease_live=1"
        log = f"{stat}\n{failed}"
        self.assertEqual(check_ms_exit(log, 0)[0], "ms_stop")
        self.assertEqual(check_ms_exit("NeoFS lease expired shard=1", 1)[0], "fenced")
        with self.assertRaises(RuntimeError):
            check_fencing(log, 0)
        for line in (stat, failed, log.replace("shard=0", "shard=1"), log.replace("status=12", "status=22"),
                     log.replace("status=11", "status=6"), f"{stat}\nNeoFS recovered shard=0\n{failed}"):
            with self.subTest(log=line), self.assertRaises(RuntimeError):
                check_ms_exit(line, 0)

    def test_fencing_needs_evidence_from_this_shard(self):
        for reason in ("NeoFS lease lost", "NeoFS lease expired", "NeoFS ownership lost"):
            self.assertEqual(check_fencing(f"ready\n{reason} shard=1 status=11\n", 1), reason)
        for log in ("", "NeoFS stopped shard=1", "NeoFS lease lost shard=0", "NeoFS lease lost shard=10",
                    "NeoFS stopped serving after group failure shard=1 stage=commit"):
            with self.subTest(log=log), self.assertRaises(RuntimeError):
                check_fencing(log, 1)


if __name__ == "__main__":
    unittest.main()
