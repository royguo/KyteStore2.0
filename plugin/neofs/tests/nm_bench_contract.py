"""Check NM replay, ownership, wire accounting and remounts without a cluster."""
import json
import subprocess
import sys
import unittest

BINARY = sys.argv.pop(1)


def run_bench(*args, ok=True):
    proc = subprocess.run([BINARY, *args], text=True, capture_output=True, timeout=15)
    if not ok:
        if not proc.returncode or proc.stdout:
            raise AssertionError((args, proc.returncode, proc.stdout))
        return
    if proc.returncode:
        raise AssertionError(proc.stderr)
    return [json.loads(line) for line in proc.stdout.splitlines()]


class ReplayTest(unittest.TestCase):
    def test_short_tail_duplicate_blocks_and_faults(self):
        # Every descriptor targets the same block, even across RPC boundaries.
        # Check all 256 addresses, not just the single overwritten record.
        a, b, c, checked = run_bench("--file-mib=1", "--operations=513", "--window-blocks=1",
                                    "--batch-blocks=64", "--interval=256", "--probe-failures=true", "--verify=256")
        for row, ops, requests in [(a, 256, 4), (b, 256, 4), (c, 1, 1)]:
            self.assertEqual(row["nm_index"], "kyte_tree")
            self.assertEqual(row["operations"], ops)
            self.assertEqual(row["requests"], requests)
            self.assertEqual(row["publishes"], requests)
            self.assertEqual(row["publish_groups"], requests)
            self.assertEqual(row["syncs"], requests)
            self.assertEqual(row["file_bytes"], 1 << 20)
            self.assertEqual(row["data_bytes"], ops * (4096 + 24))
            self.assertGreater(row["journal_bytes"], 0)
            self.assertEqual(row["failures"], 0)
        self.assertEqual(checked["failure_probes"], 2)
        self.assertEqual(checked["verified_after_faults"], 256)
        self.assertEqual(checked["verified_after_restart"], 256)
        self.assertGreater(checked["replay_bytes"], 0)

    def test_cold_cache_and_no_delta_account_for_all_meta_writes(self):
        sample, result = run_bench("--file-mib=8", "--operations=4096", "--cache-pages=0",
                                   "--deltas=false", "--verify=2048", "--restart=false")
        self.assertEqual(sample["delta_records"], 0)
        self.assertGreater(sample["page_reads"], 0)
        self.assertEqual(sample["meta_bytes"], sample["journal_bytes"] + sample["copied_bytes"])
        self.assertEqual(result["verified"], 2048)
        self.assertNotIn("verified_after_restart", result)

    def test_independent_fifos_and_shared_shard(self):
        for shards in (1, 2):
            sample, checked = run_bench("--operations=1025", "--file-mib=2", "--writers=4",
                                        f"--shards={shards}", "--batch-blocks=16", "--cpus=1", "--verify=512",
                                        "--backend=delay", "--sync-us=25", "--append-us=10")
            self.assertEqual(sample["requests"], 4 * 65)
            self.assertEqual(sample["file_bytes"], 8 << 20)
            self.assertGreater(sample["sync_us"], 0)
            self.assertEqual(sample["runtime_issuers"], 4)
            self.assertLess(sample["publish_groups"], sample["requests"])
            self.assertEqual(sample["wal_groups"], sample["publish_groups"])
            self.assertGreater(sample["overlap_groups"], 0)
            self.assertEqual(sample["discarded"], 0)
            self.assertEqual(sample["wal_queue_limit_bytes"], sample["memory_budget"] // 64)
            self.assertGreater(sample["wal_queue_peak_bytes"], 0)
            self.assertLessEqual(sample["wal_queue_peak_bytes"], sample["wal_queue_limit_bytes"])
            self.assertEqual(checked["verified_after_restart"], 2048)

    def test_wide_receipts_with_short_tail(self):
        for width in (257, 1024):
            sample, checked = run_bench(f"--batch-blocks={width}", "--file-mib=8", "--operations=2049",
                                        "--window-blocks=1", "--probe-failures=true", "--verify=2048")
            self.assertEqual(sample["requests"], (2049 + width - 1) // width)
            self.assertEqual(sample["syncs"], sample["requests"])
            self.assertEqual(checked["verified_after_faults"], 2048)
            self.assertEqual(checked["verified_after_restart"], 2048)

    def test_queue_budget_across_owners(self):
        sample, checked = run_bench("--operations=1024", "--file-mib=2", "--writers=48", "--shards=4",
                                    "--batch-blocks=256", "--cpus=1", "--memory-mib=512", "--verify=512",
                                    "--backend=delay", "--sync-us=500", "--append-us=120")
        self.assertEqual(sample["wal_queue_limit_bytes"], 8 << 20)
        self.assertLessEqual(sample["wal_queue_peak_bytes"], 8 << 20)
        self.assertGreater(sample["wal_queue_waits"], 0)
        self.assertEqual(sample["failures"], 0)
        self.assertEqual(checked["verified_after_restart"], 48 * 512)

    def test_namespace_and_file_requests(self):
        for name in ("create", "lookup", "stat", "renew", "list", "read", "rename", "move", "unlink", "sequential"):
            with self.subTest(name=name):
                row, checked = run_bench(f"--workload={name}", "--file-mib=1", "--operations=32",
                                         "--shards=2", "--verify=32", "--cache-pages=0")
                self.assertEqual(row["workload"], name)
                self.assertEqual(row["operations"], 32)
                self.assertGreater(checked["verified"], 0)
                self.assertEqual(checked["verified"], checked["verified_after_restart"])
                if name in ("lookup", "stat", "list", "read"):
                    self.assertEqual(row["syncs"], 0)
                if name == "move":
                    self.assertGreater(row["jobs"], row["requests"])

    def test_tree_uses_verified_publications(self):
        for work, window in (("overwrite", 1), ("overwrite", 0), ("sequential", 0)):
            sample, tree, checked = run_bench("--tree=local", f"--workload={work}", "--file-mib=1",
                                              "--batch-blocks=128", "--operations=1025", "--checkpoint-bytes=4096",
                                              "--verify=256", f"--window-blocks={window}")
            self.assertEqual(tree["phase"], "tree")
            self.assertEqual(tree["backend"], "local")
            self.assertEqual(tree["requests"], sample["publishes"])
            self.assertEqual(tree["verified"], 256)
            self.assertEqual(tree["verified_after_restart"], checked["verified_after_restart"])
            self.assertGreater(tree["wal_bytes"], 0)
            self.assertGreater(tree["page_bytes"], 0)
            self.assertLessEqual(tree["cache_bytes"] + tree["dirty_bytes"], tree["page_budget_bytes"])

    def test_tree_configuration_is_checked_offline(self):
        for flags in (["--tree=both"], ["--tree=blob"], ["--tree=local", "--writers=2"],
                      ["--tree=local", "--workload=stat"], ["--tree=local", "--memory-bytes=65536", "--page-bytes=65536"],
                      ["--tree-replicas=65"], ["--tree-lease-ms=0"]):
            run_bench(*flags, ok=False)
        rows, = run_bench("--tree=both", "--backend=blob", "--namespace=73", "--coordinator=127.0.0.1:1",
                          "--dump-config=json")
        config = {row["name"]: row["value"] for row in rows["settings"]}
        self.assertEqual(config["tree-replicas"], "3")
        self.assertEqual(config["memory-bytes"], str(128 << 20))

    def test_no_network_or_timing_on_bad_inputs(self):
        for flags in (["--batch-blocks=0"], ["--batch-blocks=1025"], ["--operations=0"], ["--file-mib=4096"],
                      ["--file-mib=1", "--window-blocks=257"], ["--shards=0"], ["--interval=17"],
                      ["--workload=move"], ["--append-us=1"], ["--backend=delay"], ["--backend=blob"],
                      ["--backend=blob", "--coordinator=127.0.0.1:1", "--namespace=1"],
                      ["--backend=blob", "--coordinator=10.0.0.1:1", "--namespace=7"], ["--writers=2", "--writers=1"]):
            with self.subTest(flags=flags):
                run_bench(*flags, ok=False)
        config, = run_bench("--dump-config=json", "--cache-pages=64")
        values = {row["name"]: row["value"] for row in config["settings"]}
        self.assertEqual(values["cache-pages"], "64")
        self.assertEqual(values["file-mib"], "2048")
        self.assertEqual(values["backend"], "memory")


if __name__ == "__main__":
    unittest.main()
