"""Offline contracts for the 15-minute profile and merged latency distributions."""
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))
import trial
from trial_report import UNIT, percentile, summarize, validate


def rows():
    for offset, (phase, size) in enumerate(UNIT.items()):
        for client in range(2):
            hist = [0] * 512
            hist[32 + client] = client + 1
            count = (client + 1) * (256 if phase == "ingest" else 1)
            amount = count * size
            yield dict(client=client, jobs=8, depth=1, size_mib=2048, start_ms=offset * 180000 + client * 100,
                       phase=phase, elapsed_us=1000000, hist=hist, ops=count, calls=client+1, bytes=amount,
                       direct_writes=1, direct_errors=0, queue_rejected=0, data_blob_bytes=amount, data_blob_reads=1,
                       direct_write_bytes=amount, direct_publishes=1, direct_syncs=1, direct_appends=1,
                       direct_metadata_bytes=100, direct_append_us=1, direct_sync_us=1, direct_publish_us=1,
                       max_us=34, total_us=(client+1)*33, peer_rpcs=1, extent_cache_hits=0, extent_cache_misses=1)


class Trial(unittest.TestCase):
    def test_profile(self):
        config = json.loads(trial.PROFILE.read_text())
        resolved = trial.plan(config)
        self.assertEqual((512, 32, 900), (resolved["seed_gib"], resolved["processes"], resolved["seconds"]))
        self.assertEqual([1024, 64, 256, 64, 16], [w["outstanding_per_host"] for w in resolved["windows"]])
        config["phases"][2]["depth"] = 5
        with self.assertRaises(ValueError):
            trial.plan(config)

    def test_merge(self):
        out = summarize(list(rows()), 2)
        self.assertAlmostEqual(out[0]["qps"], 3/1.1)
        self.assertEqual(out[0]["p50_ms"], .035)
        self.assertEqual(out[-1]["batch"], 256)
        self.assertEqual(percentile([0]*31+[1], 99), 31)
        self.assertEqual(percentile([0]*48+[1], 99), 67)

    def test_grouped_publication(self):
        r = next(x for x in rows() if x["phase"] == "randwrite")
        validate(dict(r, direct_appends=8, direct_syncs=2, direct_publishes=2, final_fsync_us=1))
        for elapsed in (-1, r["elapsed_us"] + 1):
            with self.assertRaises(ValueError):
                validate(dict(r, final_fsync_us=elapsed))
        for syncs, pubs in ((0, 0), (2, 3), (3, 0), (9, 1)):
            with self.assertRaises(ValueError):
                validate(dict(r, direct_appends=8, direct_syncs=syncs, direct_publishes=pubs))

    def test_async_accounting(self):
        r = next(x for x in rows() if x["phase"] == "randwrite")
        validate(dict(r, async_writes=r["ops"], write_groups=1))
        for queued, groups, rejected in ((1, 0, 0), (0, 1, 0), (1, 2, 0), (1, 1, 1), (2, 1, 0)):
            with self.assertRaises(ValueError):
                validate(dict(r, async_writes=queued, write_groups=groups, write_rejected=rejected))

    def test_reject(self):
        for field, value in (("client", 1), ("direct_errors", 1), ("start_ms", 700),
                             ("queue_rejected", 1), ("calls", 2), ("data_blob_bytes", 0)):
            records = list(rows())
            records[0][field] = value
            with self.assertRaises(ValueError, msg=field):
                summarize(records, 2)
        with self.assertRaises(ValueError):
            summarize(list(rows())[:-1], 2)


if __name__ == "__main__":
    unittest.main()
