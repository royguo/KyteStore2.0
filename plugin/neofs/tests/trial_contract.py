"""Offline contracts for the 15-minute profile and merged latency distributions."""
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))
import trial
import file_matrix as files
from counters import Counters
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


class FileMatrix(unittest.TestCase):
    def setUp(self):
        self.plans = list(files.matrix(24, 2, 16, 10, "contract", 1))
        self.example = self.plans[0]

    def test_complete_matrix_and_distinct_files(self):
        for engine, modes in (("neofs", (*files.CASES, "verify")), ("kytestore", files.CASES[:3])):
            for b in files.BLOCKS:
                parts = [p for p in self.plans if p["engine"] == engine and p["block"] == b]
                self.assertEqual([p["mode"] for p in parts], list(modes))
                self.assertEqual(len({p["dataset"] for p in parts}), 1)
                self.assertTrue(all(p["mib"] == 256 and p["replicas"] == 3 for p in parts))
                runs = [files.command(parts[0], Path("."), "co", "ip", i, 7000) for i in range(2)]
                self.assertNotEqual(runs[0][0][2], runs[1][0][2])
                for i, (cmd, env) in enumerate(runs):
                    self.assertIn("file-append", cmd)
                    self.assertEqual(cmd[-1], "7000")
                    self.assertEqual(env["NEOFS_BENCH_RANDOM_SEED"], str(7289 + 12*i))
                    self.assertEqual(env["NEOFS_BENCH_WRITES_PER_FILE"], str((256 << 20) // b))

    def test_baseline_and_independent_rounds(self):
        plans = list(files.matrix(48, 4, 8, 10, "repeat", 3))
        self.assertEqual(len(plans), 48)
        self.assertEqual(len({p["dataset"] for p in plans}), 12)
        self.assertEqual([plans[i]["engine"] for i in (0, 16, 32)], ["neofs", "kytestore", "neofs"])
        cases = {(p["engine"], p["block"], p["mode"]): p for p in plans}
        self.assertEqual(cases["neofs", 4096, "random"]["depth"], 64)
        self.assertEqual(cases["kytestore", 4096, "random"]["pack"], 8)
        raw64 = cases["kytestore", 65536, "random"]
        self.assertEqual((raw64["pack"], raw64["depth"], raw64["connections"]), (1, 1, 6))
        rows = [dict(case=p, iops=rate, mib_s=rate, p99_us=rate)
                for p, rate in zip(plans, [100]*16 + [900]*16 + [200]*16)]
        summary = files.summarize(rows, 3)
        self.assertEqual(len(summary), 14)
        self.assertTrue(all((r["min_iops"], r["iops"], r["max_iops"]) == (100, 200, 900)
                            for r in summary))
        for bad in (rows[:-1], [r for r in rows if r["case"]["mode"] != "verify"],
                    [r for r in rows if r["case"]["mode"] != "overwrite"], rows + [rows[0]]):
            with self.assertRaises(ValueError):
                files.summarize(bad, 3)

    def test_batched_ranges_and_cpu_mask(self):
        p = dict(self.example, engine="kytestore", mode="random", pack=8, seconds=1)
        row = dict(io_bytes=4096, ops=16, hist=[0, 2] + [0]*510, start_ms=1000,
                   elapsed_us=1000000, client_cpu_us=350000)
        self.assertEqual(files.combine(p, [row, row])["iops"], 32)
        with self.assertRaises(ValueError):
            files.combine(p, [row, dict(row, ops=2)])
        with self.assertRaises(ValueError):
            files.cpu_selection([2, 4], 3)
        self.assertEqual(set(files.cpu_selection([2, 4], 2)), {2, 4})

    def test_invalid_layouts(self):
        for bad in (dict(files=25), dict(files=0), dict(files=256, clients=2),
                    dict(clients=0), dict(depth=0), dict(depth=129), dict(cores=0), dict(block=8192),
                    dict(pack=3), dict(mib=257), dict(dataset="../other"), dict(replicas=1),
                    dict(engine="kytestore", mode="overwrite")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                files.validate({**self.example, **bad})

    def test_count_wall_time_once_and_reject_partial_results(self):
        p = dict(self.example, files=2)
        ops = (256 << 20) // p["block"]
        row = dict(io_bytes=p["block"], ops=ops, hist=[0, ops] + [0]*510, start_ms=1000,
                   elapsed_us=1000000, client_cpu_us=750000, async_writes=ops)
        second = dict(row, start_ms=1050, elapsed_us=1950000, hist=[0, 0, ops] + [0]*509)
        result = files.combine(p, [row, second])
        self.assertEqual((result["iops"], result["bytes"], result["p99_us"]), (ops, 512 << 20, 2))
        for bad in (dict(start_ms=1101), dict(ops=ops-1), dict(async_writes=ops-1), dict(hist=[0]*512),
                    dict(queue_rejected=1), dict(direct_errors=1), dict(elapsed_us=0),
                    dict(bytes=4095), dict(calls=ops-1)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                files.combine(p, [row, {**second, **bad}])
        with self.assertRaises(ValueError):
            files.combine(p, [row])
        with self.assertRaises(ValueError):
            files.combine(dict(p, mode="random"), [row, second])


class Trial(unittest.TestCase):
    def test_storage_counters(self):
        counts = Counters.chunkserver("""
kytestore_chunkserver_requests_total{operation="read"} 5
kytestore_chunkserver_request_duration_seconds_sum{operation="append"} 0.0002
kytestore_chunkserver_io_size_bytes_sum{operation="read",stage="request"} 4096
kytestore_chunkserver_io_size_bytes_sum{stage="backend_read",operation="read"} 8192
kytestore_chunkserver_io_size_bytes_count{operation="read",stage="backend_read"} 1
kytestore_chunkserver_io_size_bytes_count{operation="append",stage="backend_read"} 3
kytestore_chunkserver_io_size_bytes_sum{operation="append",stage="backend_write"} 16384
kytestore_chunkserver_rtc_data_requests_total{disk="d1",worker="1"} 8
kytestore_chunkserver_rtc_data_requests_total{disk="d2",worker="1"} 4
kytestore_chunkserver_rtc_data_bytes_total{worker="0"} 4096
""")
        self.assertEqual(counts["cs.append.duration_us"], 200)
        self.assertEqual(counts["cs.read.request.bytes"], 4096)
        self.assertEqual(counts["cs.read.backend_read.bytes"], 8192)
        self.assertEqual(counts["cs.read.backend_read.count"], 1)
        self.assertEqual(counts["cs.append.backend_read.count"], 3)
        self.assertEqual(counts["cs.append.backend_write.bytes"], 16384)
        self.assertEqual(counts["cs.rtc.1.requests"], 12)
        self.assertEqual(counts["cs.rtc.0.bytes"], 4096)

    def test_profile(self):
        config = json.loads(trial.PROFILE.read_text())
        resolved = trial.plan(config)
        self.assertEqual((512, 32, 900), (resolved["seed_gib"], resolved["processes"], resolved["seconds"]))
        self.assertEqual([1024, 64, 256, 64, 16], [w["outstanding_per_host"] for w in resolved["windows"]])
        config["phases"][2]["depth"] = 5
        with self.assertRaises(ValueError):
            trial.plan(config)

    def test_runtime_five(self):
        config = json.loads(trial.PROFILE.with_name("runtime-five.json").read_text())
        plan = trial.plan(config)
        self.assertEqual((32, 1, 150), (plan["seed_gib"], plan["processes"], plan["seconds"]))
        self.assertEqual([1024, 16, 512, 16, 8], [w["outstanding_per_host"] for w in plan["windows"]])
        for key, value in (("shards", 3), ("storage_hosts", 0), ("disks_per_host", 0),
                           ("slot_seconds", 181), ("measure_seconds", 30), ("slot_seconds", 12.5)):
            with self.assertRaises(ValueError):
                trial.plan({**config, key: value})

    def test_merge(self):
        out = summarize(list(rows()), 2)
        self.assertAlmostEqual(out[0]["qps"], 3/1.1)
        self.assertEqual(out[0]["p50_ms"], .035)
        self.assertEqual(out[-1]["batch"], 256)
        self.assertEqual(percentile([0]*31+[1], 99), 31)
        self.assertEqual(percentile([0]*48+[1], 99), 67)

    def test_merge_read_counters(self):
        window = list(rows())
        window[0].update(read_rpcs=1, read_groups=1, grouped_reads=2, data_blob_retries=1)
        window[1].update(read_rpcs=2, read_groups=2, grouped_reads=5)
        result = summarize(window, 2)[0]
        self.assertEqual((result["read_rpcs"], result["read_groups"], result["grouped_reads"]), (3, 3, 7))
        self.assertNotIn("data_blob_retries", result)

    def test_single_nm_observer(self):
        window = list(rows())
        window[1].update(nm_appends=17, nm_syncs=12, nm_sync_us=123)
        self.assertEqual(summarize(window, 2)[0]["nm_sync_us"], 123)
        window[0].update(nm_appends=17)
        with self.assertRaisesRegex(ValueError, "duplicate NM counters"):
            summarize(window, 2)

    def test_async_write_depth(self):
        config = json.loads(trial.PROFILE.read_text())
        config["phases"][2]["depth"] = 64
        for flag in (0, "0", "true", 2):
            config["sdk"]["ASYNC_WRITES"] = flag
            with self.assertRaises(ValueError):
                trial.plan(config)
        config["sdk"]["ASYNC_WRITES"] = 1
        self.assertEqual(trial.plan(config)["windows"][2]["outstanding_per_host"], 4096)
        for phase in config["phases"][:4]:
            phase["jobs"] = 1
        config["phases"][2]["depth"] = 512
        trial.plan(config)
        config["phases"][2]["depth"] = 513
        with self.assertRaises(ValueError):
            trial.plan(config)
        for phase in config["phases"][:4]:
            phase["jobs"] = 9
        config["phases"][2]["depth"] = 512
        with self.assertRaises(ValueError):
            trial.plan(config)

    def test_queue_sizing(self):
        for key in ("READ_WORKERS", "WRITE_WORKERS", "BATCH_PARALLELISM"):
            config = json.loads(trial.PROFILE.read_text())
            maximum = 16 if key == "BATCH_PARALLELISM" else 32
            for n in (0, 1, 16, maximum):
                config["sdk"][key] = n
                trial.plan(config)
            for n in (-1, maximum + 1, True, 1.5):
                config["sdk"][key] = n
                with self.assertRaisesRegex(ValueError, key):
                    trial.plan(config)

    def test_queue_depth_policy(self):
        config = json.loads(trial.PROFILE.read_text())
        fixed = trial.plan(config)
        for n in (0, 1):
            config["sdk"]["AUTO_DEPTH"] = n
            self.assertEqual(trial.plan(config), fixed)
        for n in (True, "0", -1, 2, 0.5):
            config["sdk"]["AUTO_DEPTH"] = n
            with self.assertRaisesRegex(ValueError, "AUTO_DEPTH"):
                trial.plan(config)

    def test_random_io(self):
        config = json.loads(trial.PROFILE.read_text())
        for size in (0, 8192, "65536", False):
            config["sdk"]["IO_BYTES"] = size
            with self.assertRaisesRegex(ValueError, "IO_BYTES"):
                trial.plan(config)
        config["sdk"]["IO_BYTES"] = 65536
        self.assertEqual(trial.plan(config)["random_io_bytes"], 65536)
        records = list(rows())
        for r in records:
            if r["phase"] in ("randread", "randwrite"):
                r.update(io_bytes=65536, bytes=r["ops"] * 65536, data_blob_bytes=r["ops"] * 65536,
                         direct_write_bytes=r["ops"] * 65536)
        self.assertEqual(summarize(records, 2)[0]["kib"], 64)
        records[0].update(io_bytes=4096, bytes=4096, data_blob_bytes=4096)
        with self.assertRaisesRegex(ValueError, "mixed random"):
            summarize(records, 2)
        records[0]["io_bytes"] = 8192
        with self.assertRaisesRegex(ValueError, "invalid random"):
            validate(records[0])

    def test_single_file_window(self):
        config = json.loads(trial.PROFILE.read_text())
        for phase in config["phases"][:4]:
            phase["jobs"] = 1
        config["phases"][0]["depth"] = 4096
        self.assertEqual(trial.plan(config)["windows"][0]["outstanding_per_host"], config["processes"] * 4096)
        config["phases"][0]["depth"] = 4097
        with self.assertRaisesRegex(ValueError, "invalid SDK admission"):
            trial.plan(config)

    def test_read_depth(self):
        config = json.loads(trial.PROFILE.read_text())
        config["phases"][0]["depth"] = 128
        self.assertEqual(trial.plan(config)["windows"][0]["outstanding_per_host"], 8192)
        config["phases"][0]["depth"] = 512
        self.assertEqual(trial.plan(config)["windows"][0]["outstanding_per_host"], 32768)
        config["phases"][0]["depth"] = 513
        with self.assertRaises(ValueError):
            trial.plan(config)
        for phase in config["phases"][:4]:
            phase["jobs"] = 9
        config["phases"][0]["depth"] = 512
        with self.assertRaises(ValueError):
            trial.plan(config)

    def test_local_images(self):
        from local_trial import image_mib
        minimum = ((2048 + 1536) * 3 + 1024) << 20
        with self.assertRaises(RuntimeError):
            image_mib(2048, False, minimum - 1)
        self.assertEqual(image_mib(2048, False, minimum), 3584)
        self.assertEqual(image_mib(2048, False, 16 << 30), 5120)
        self.assertEqual(image_mib(2048, True, 16 << 30), 3328)
        self.assertEqual(image_mib(32, False, ((32 + 1536) * 3 + 1024) << 20), 1568)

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
