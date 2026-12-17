"""Coverage, examples and metric parsing for the NeoFS benchmark cluster."""

from collections import Counter
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
import re
import shlex
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))
from counters import Counters
from run import parse_args


class ApiCoverageTest(unittest.TestCase):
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
        opts = parse_args(["--nm-cpus", "3", "--nm-memory-mib", "512", "--sdk-cpus", "2",
                           "--sdk-memory-mib", "64", "--cache-pages", "0"])
        self.assertEqual((3, 512, 2, 64, 0), (opts.nm_cpus, opts.nm_memory_mib, opts.sdk_cpus,
                                              opts.sdk_memory_mib, opts.cache_pages))
        for flag, bad in (("nm-cpus", "0"), ("nm-memory-mib", "511"), ("sdk-cpus", "-1"),
                          ("sdk-memory-mib", "63"), ("cache-pages", "-1")):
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

    def test_missing_io_is_not_zero(self):
        with self.assertRaises(RuntimeError):
            Counters.chunkserver('kytestore_chunkserver_errors_total{code="busy"} 9')
        self.assertEqual(Counters.chunkserver('kytestore_chunkserver_failed_total{operation="append"} 0'),
                         {"cs.append.failed": 0})


if __name__ == "__main__":
    unittest.main()
