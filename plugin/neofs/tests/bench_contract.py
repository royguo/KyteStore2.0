"""Coverage, examples and metric parsing for the NeoFS benchmark cluster."""

from collections import Counter
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
import os
import re
import shlex
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))
from counters import Counters, cpu_group, group_delta, process_delta, process_usage
from run import parse_args


class ApiCoverageTest(unittest.TestCase):
    def test_extent_cache_control(self):
        self.assertEqual(parse_args(["--streams", "ingest", "--bytes", "4096"]).extent_cache, "on")
        self.assertEqual(parse_args(["--streams", "ingest", "--bytes", "4096", "--extent-cache", "off"]).extent_cache, "off")
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            parse_args(["--streams", "ingest", "--bytes", "4096", "--extent-cache", "disabled"])

    def test_extent_cache_capacity(self):
        args = ["--sdk-memory-mib", "8192"]
        self.assertEqual(parse_args(args).extent_cache_mib, 0)
        self.assertEqual(parse_args(args + ["--extent-cache-mib", "5120"]).extent_cache_mib, 5120)
        self.assertEqual(parse_args(args + ["--extent-cache-mib", "8136"]).extent_cache_mib, 8136)
        self.assertEqual(parse_args(args + ["--extent-cache", "off", "--extent-cache-mib", "8192"]).extent_cache, "off")
        for n in ("-1", "8137", "4294967296"):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(args + ["--extent-cache-mib", n])

    def test_examples(self):
        # Parse the documented commands without starting a database or a cluster.
        root = Path(__file__).resolve().parents[1]
        calls = []
        for line in (root / "bench/README.md").read_text().splitlines():
            if line.startswith(("./bench.sh ", "plugin/neofs/bench.sh ")):
                argv = shlex.split(line)[1:]
                if "--report" in argv:
                    del argv[argv.index("--report"):argv.index("--report") + 2]
                calls.append(parse_args(argv))
        self.assertTrue(any(x.all_apis and x.bytes == 4096 and x.batch == 16 for x in calls))
        self.assertTrue(any(x.streams == "ingest" for x in calls))
        self.assertTrue(any(x.streams == "ingest-local" and x.bytes == 4096 for x in calls))
        self.assertTrue(any(x.neighbor_stride for x in calls))
        self.assertEqual(parse_args(["--all-apis"]).core, root.parents[1] / "build-release-libcxx-ut")

    def test_resource_profiles(self):
        self.assertIsNone(parse_args([]).cache_pages)
        self.assertEqual(parse_args([]).reopen_cache_pages, 0)
        self.assertIsNone(parse_args(["--reopen-cache-pages", "auto"]).reopen_cache_pages)
        self.assertEqual(parse_args(["--reopen-cache-pages", "8192"]).reopen_cache_pages, 8192)
        opts = parse_args(["--nm-cpus", "3", "--nm-memory-mib", "512", "--sdk-cpus", "2",
                           "--sdk-memory-mib", "64", "--cache-pages", "0"])
        self.assertEqual((3, 512, 2, 64, 0), (opts.nm_cpus, opts.nm_memory_mib, opts.sdk_cpus,
                                              opts.sdk_memory_mib, opts.cache_pages))
        for flag, bad in (("nm-cpus", "0"), ("nm-memory-mib", "511"), ("sdk-cpus", "-1"),
                          ("sdk-memory-mib", "63"), ("cache-pages", "-1"), ("reopen-cache-pages", "-1"),
                          ("reopen-cache-pages", "4294967296")):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(["--" + flag, bad])

    def test_lookup_windows(self):
        base = ["--threads", "1", "--files", "4096", "--batch", "64", "--read-batch", "4096"]
        for n in (1, 64, 128, 256):
            args = parse_args(base + ["--lookup-rpc-items", str(n), "--read-order", "hash"])
            self.assertEqual((args.lookup_rpc_items, args.read_order), (n, "hash"))
        for flags in (["--lookup-rpc-items", "64"], ["--read-order", "hash"],
                      base + ["--lookup-rpc-items", "0"], base + ["--lookup-rpc-items", "257"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(flags)

    def test_async_handle_reads(self):
        args = ["--streams", "ingest", "--files", "3", "--bytes", "2097152"]
        window = ["--async-read", "64", "8", "30"]
        self.assertEqual(parse_args(args + window).async_read, [64, 8, 30])
        overrides = ["--async-read-workers", "4", "--async-read-windows", "3", "--read-rpc-items", "128"]
        configured = parse_args(args + window + overrides)
        self.assertEqual((configured.async_read_workers, configured.async_read_windows, configured.read_rpc_items),
                         (4, 3, 128))
        self.assertEqual(parse_args(args + window + ["--async-read-workers", "32"]).async_read_workers, 32)
        for bad in (["--async-read-workers", "0"], ["--async-read-workers", "33"],
                    ["--async-read-windows", "0"], ["--async-read-windows", "101"],
                    ["--async-read-windows", "2", "--timeout", "60"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(args + window + bad)
        for option in ("--async-read-workers", "--async-read-windows"):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(args + [option, "2"])
        for override in (["--files", "257"], ["--bytes", "4095"], ["--timeout", "30"],
                         ["--streams", "random"], ["--async-read", "0", "1", "1"],
                         ["--async-read", "1", "65", "1"], ["--async-read", "1", "1", "0"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(args + window + override)
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            parse_args(window)

    def test_many_worker_directories(self):
        flags = ["--neighbor-stride", "1", "--clients", "16", "--threads", "256", "--files", "1024", "--passes", "1"]
        self.assertEqual(parse_args(flags).threads, 256)
        for invalid in (flags[2:], flags + ["--threads", "512"], flags + ["--clients", "8"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(invalid)

    def test_read_rpc_items(self):
        batch = ["--threads", "1", "--files", "4096", "--batch", "64", "--read-batch", "4096"]
        for n in (1, 64, 128, 256):
            for base in (batch, ["--scale", "ingest"], ["--all-apis"]):
                self.assertEqual(parse_args(base + ["--read-rpc-items", str(n)]).read_rpc_items, n)
        for flags in (["--read-rpc-items", "64"], batch + ["--read-rpc-items", "0"],
                      ["--scale", "ingest", "--read-rpc-items", "257"],
                      ["--all-apis", "--read-rpc-items", "0"], ["--all-apis", "--read-rpc-items", "257"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(flags)

    def test_rename_windows(self):
        self.assertEqual(parse_args(["--batch-rename", "--batch", "32"]).rename_batch, 32)
        opts = parse_args(["--files", "65536", "--rename-batch", "65536"])
        self.assertEqual((opts.batch, opts.rename_batch), (1, 65536))
        for flags in (["--rename-batch", "0"], ["--rename-batch", "65537"], ["--rename-batch", "7"],
                      ["--rename-batch", "64", "--all-apis"], ["--rename-batch", "2", "--batch-rename"],
                      ["--batch-rename", "--batch", "1"], ["--batch", "65"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(flags)

    def test_scan_flags(self):
        self.assertEqual(parse_args(["--streams", "random", "--files", "3", "--bytes", "8192",
                                     "--random-rescans", "5"]).random_rescans, 5)
        self.assertEqual(parse_args(["--streams", "ingest", "--files", "32", "--bytes", "4096",
                                     "--stream-read-bytes", "1048576"]).stream_read_bytes, 1 << 20)
        for args in (["--random-rescans", "1"], ["--stream-read-bytes", "1"],
                     ["--streams", "random", "--random-rescans", "101"],
                     ["--streams", "ingest", "--stream-read-bytes", "4194305"],
                     ["--streams", "ingest", "--stream-read-bytes", "1", "--files", "257"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(args)

    def test_random_io(self):
        flags = ["--streams", "random", "--files", "2", "--bytes", "2097152", "--threads", "16"]
        self.assertEqual(parse_args(flags).streams, "random")
        self.assertEqual(parse_args(flags + ["--read-rpc-items", "1"]).read_rpc_items, 1)
        for limit in ("0", "257"):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(flags + ["--read-rpc-items", limit])
        for extra in (["--bytes", "4097"], ["--files", "257"], ["--bytes", str(9 << 30)], ["--range-batch", "4"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(flags + extra)

    def test_ingest_options(self):
        flags = ["--streams", "ingest", "--bytes", "1024"]
        for mode in ("ingest", "ingest-local"):
            chosen = parse_args(["--streams", mode, "--bytes", "4096", "--batch", "4096",
                                 "--ingest-rpc-bytes", "1048576", "--ingest-rpc-files", "16"])
            self.assertEqual((chosen.ingest_rpc_bytes, chosen.ingest_rpc_files), (1048576, 16))
        for extra in (["--ingest-rpc-files", "0"], ["--ingest-rpc-files", "257"],
                      ["--ingest-rpc-bytes", "262143"], ["--ingest-rpc-bytes", "4194305"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                parse_args(flags + extra)
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            parse_args(["--scale", "ingest", "--ingest-rpc-files", "4"])

    def test_named_sdk_operations(self):
        # A new public overload must also have a named benchmark phase.
        root = Path(__file__).resolve().parents[1]
        header = (root / "include/neofs/sdk/client.h").read_text().split("class Client {", 1)[1].split(" private:", 1)[0]
        api = Counter(re.findall(r"^  (?:Status|ClientStats|std::future<\w+>) (\w+)\(", header, re.M))
        source = (root / "bench/api.cc").read_text()
        phases = re.findall(r'(?:Phase|phase|points)\(\s*"([a-zA-Z]+)', source)
        phases.extend(re.findall(r'"(ListShard|ListFiles)"', source))
        if "s->Open(options_)" in (root / "bench/workload.h").read_text():
            phases.append("Open")
        self.assertIn("Open", api)
        self.assertFalse(api - Counter(phases), api - Counter(phases))


class CounterTest(unittest.TestCase):
    def test_metrics_deadline(self):
        flags = ["--all-apis", "--rounds", "2", "--files", "256"]
        self.assertEqual(parse_args(flags).timeout, 600)
        self.assertEqual(parse_args(flags + ["--metrics"]).timeout, 1200)
        self.assertEqual(parse_args(flags + ["--metrics", "--timeout", "5"]).timeout, 5)
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            parse_args(["--timeout", "0"])
        counters = Counters.__new__(Counters)
        counters.env, counters.services = os.environ.copy(), {}
        with self.assertRaisesRegex(TimeoutError, "--timeout"):
            counters.measure([sys.executable, "-c", "import time; time.sleep(10)"], StringIO(), 0.05, [])

    def test_cpu_group(self):
        stat = "usage_usec 1000000\nnr_throttled 2\nnr_periods 10"
        with patch.object(Path, "read_text", side_effect=["0::/sdk", "400000 100000", stat]):
            start = cpu_group()
        end = (4, {"usage_usec": 4500000, "nr_throttled": 8, "nr_periods": 20})
        self.assertEqual(group_delta(start, end), {"quota_cores": 4, "usage_usec": 3500000,
                                                   "nr_throttled": 6, "nr_periods": 10})
        self.assertIsNone(group_delta(end, start))
        self.assertIsNone(group_delta(start, None))
        with patch.object(Path, "read_text", side_effect=["0::/", "max 100000"]):
            self.assertIsNone(cpu_group())

    def test_process_usage(self):
        fields = ["S", *(str(i) for i in range(4, 25))]
        with patch.object(Path, "read_text", return_value="88 (name ) with spaces) " + " ".join(fields)):
            self.assertEqual(process_usage(88), (29, 24 * os.sysconf("SC_PAGE_SIZE")))
        before = {"nm.0": (8, 4096), "client": (1, 8192)}
        after = {"nm.0": (8 + os.sysconf("SC_CLK_TCK"), 2048), "client": (1, 16384)}
        self.assertEqual(process_delta(before, after), {"nm.0": {"cpu_seconds": 1.0, "rss_bytes": 2048},
                                                       "client": {"cpu_seconds": 0.0, "rss_bytes": 16384}})

    def test_distinguish_admission_and_io(self):
        sample = '''kytestore_chunkserver_requests_total{disk_id="d0",operation="append"} 17
kytestore_chunkserver_requests_total{operation="append",disk_id="d1"} 9
kytestore_chunkserver_failed_total{operation="append",disk_id="d0"} 2
kytestore_chunkserver_io_bytes_total{operation="read"} 8192
kytestore_chunkserver_admission_decisions_total{disk_id="d0",reason="bandwidth"} 1
kytestore_chunkserver_admission_decisions_total{reason="memory",disk_id="d1"} 1
kytestore_chunkserver_errors_total{disk_id="d0",code="busy"} 2
kytestore_chunkserver_requests_total{operation="control"} 3'''
        self.assertEqual(Counters.chunkserver(sample), {
            "cs.append.requests": 26, "cs.append.failed": 2, "cs.read.io_bytes": 8192,
            "cs.admission_decisions.bandwidth": 1, "cs.admission_decisions.memory": 1, "cs.errors.busy": 2})

    def test_read_and_append_duration(self):
        sample = """kytestore_chunkserver_requests_total{operation="read"} 3
kytestore_chunkserver_request_duration_seconds_count{disk_id="first",operation="read"} 2
kytestore_chunkserver_request_duration_seconds_sum{disk_id="first",operation="read"} 5.0e-05
kytestore_chunkserver_request_duration_seconds_count{disk_id="second",operation="read"} 1
kytestore_chunkserver_request_duration_seconds_sum{disk_id="second",operation="read"} 0.0002
kytestore_chunkserver_multi_read_ranges_total{disk_id="first"} 120
kytestore_chunkserver_multi_read_saved_ios_total{disk_id="second"} 17
kytestore_chunkserver_request_duration_seconds_sum{operation="append"} 14.2"""
        self.assertEqual(Counters.chunkserver(sample), {"cs.read.requests": 3, "cs.read.duration_count": 3,
                                                        "cs.read.duration_us": 250, "cs.multi_read.ranges": 120,
                                                        "cs.multi_read.saved_ios": 17, "cs.append.duration_us": 14200000})

    def test_worker_ids_are_local_to_each_disk(self):
        counters = Counters.__new__(Counters)
        counters.ports = [9801, 9802]
        samples = [f'kytestore_chunkserver_requests_total{{operation="read"}} {n}\n'
                   f'kytestore_chunkserver_rtc_data_requests_total{{worker="1"}} {n}' for n in (11, 7)]
        with patch.object(counters, "fresh", side_effect=samples), patch.object(counters, "metaserver", return_value={}):
            row = counters.sample(True)
        self.assertEqual(row["cs.read.requests"], 18)
        self.assertEqual(row["cs.rtc.1.requests"], 18)
        self.assertEqual(row["cs0.rtc.1.requests"], 11)
        self.assertEqual(row["cs1.rtc.1.requests"], 7)

    def test_missing_io_is_not_zero(self):
        with self.assertRaises(RuntimeError):
            Counters.chunkserver('kytestore_chunkserver_errors_total{code="busy"} 9')
        self.assertEqual(Counters.chunkserver('kytestore_chunkserver_failed_total{operation="append"} 0'),
                         {"cs.append.failed": 0})


if __name__ == "__main__":
    unittest.main()
