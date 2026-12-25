"""Exercise the training controller with a child process and synthetic NM snapshots."""

from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench" / "training"))
import run as runner


ENDPOINTS = ["127.0.0.1:9101", "127.0.0.1:9102"]
CHILD = """
import json, sys
assert sys.argv[1:] == ["--mount-target=/a path/$HOME", "--metrics-barrier=true"]
def emit(**row):
    print(json.dumps(row), flush=True)

def start(engine="sdk"):
    emit(event="start", engine=engine, files=3, cluster_id="7", namespace_id="1", filesystem_id="18446744073709551613")

def measure(engine="sdk", epoch=1):
    start(engine)
    if sys.stdin.readline() != "go\\n":
        sys.exit(2)
    emit(event="stop")
    if sys.stdin.readline() != "go\\n":
        sys.exit(2)
    emit(engine=engine, files=3, epoch=epoch, wal={"syncs": 2})
"""


def sample(opened=0, closed=0, errors=0, faults=0, tokens=None):
    nodes = {}
    for i, host in enumerate(ENDPOINTS):
        labels = dict(cluster_id="7", namespace_id="1", filesystem_id="18446744073709551613", nm_id=str(i))
        counts = dict.fromkeys(runner.nm_metrics.GROUPS + runner.nm_metrics.OWNERSHIP, 0)
        counts.update(rpc_requests=dict(open=opened if i == 0 else 0, close=closed if i == 0 else 0,
                                        sync_tokens=opened if i else 0),
                      rpc_duration_us={}, rpc_errors=dict(open=errors), rpc_faults=dict(open=faults))
        if tokens is not None:
            counts["nm_closed_tokens"] = tokens if i == 0 else 0
        nodes[host] = dict(labels=labels, shards=[i], counts=counts)
    return nodes


class Controller(unittest.TestCase):
    def invoke(self, script, *snapshots, pid=None):
        args = ["--binary=" + sys.executable, *("--nm=" + ep for ep in ENDPOINTS),
                "-c", CHILD + script, "--mount-target=/a path/$HOME"]
        if pid is not None:
            args.append(f"--mount-pid={pid}")
        output = StringIO()
        with patch.object(runner.nm_metrics, "snapshot", side_effect=snapshots) as snapshot, redirect_stdout(output):
            try:
                runner.main(args)
            except Exception:
                self.assertEqual(output.getvalue(), "")
                raise
            self.assertTrue(all(call.args == (ENDPOINTS,) for call in snapshot.call_args_list))
        return [json.loads(line) for line in output.getvalue().splitlines()]

    def test_delayed_release_and_named_control(self):
        rows = self.invoke('measure(); measure("fuse"); measure("named")',
                           sample(), sample(3, 3), sample(3, 3), sample(6, 5), sample(6, 6), sample(6, 6), sample(6, 6))
        self.assertEqual([r["engine"] for r in rows], ["sdk", "fuse", "named"])
        self.assertEqual(rows[1]["nm"]["rpc_requests_by_op"], dict(open=3, close=3, sync_tokens=3))
        self.assertEqual(rows[1]["wal"], {"syncs": 2})
        self.assertEqual(rows[2]["nm"]["rpc_requests_by_op"], {})

    @unittest.skipUnless(sys.platform == "linux", "Linux FUSE dispatcher")
    def test_cpu_sampling_only_for_fuse(self):
        rows = self.invoke('measure(); measure("fuse")', sample(), sample(3, 3), sample(3, 3), sample(6, 6),
                           pid=os.getpid())
        self.assertNotIn("mount_cpu", rows[0])
        usage = rows[1]["mount_cpu"]
        self.assertGreater(usage["window_ns"], 0)
        self.assertEqual(usage["ticks_per_second"], os.sysconf("SC_CLK_TCK"))
        self.assertGreaterEqual(usage["dispatcher_ticks"], 0)
        self.assertGreaterEqual(usage["process_ticks"], 0)

    def test_cpu_counter_reset_or_pid_reuse(self):
        before = (1, 4, 2, 100)
        for after in ((2, 5, 3, 120), (1, 3, 2, 120), (1, 5, 1, 120), (1, 4, 2, 100)):
            with self.subTest(after=after), patch.object(runner, "mount_cpu", side_effect=[before, after]):
                with self.assertRaisesRegex(ValueError, "CPU counters"):
                    self.invoke('measure("fuse")', sample(), pid=42)

    def test_proc_stat_with_space_and_closing_parenthesis(self):
        # Comm is parenthesized, but can itself contain ')' and spaces.
        record = b"9 (a) b) R " + b"0 " * 10 + b"7 17 " + b"0 " * 6 + b"88 0"
        with patch.object(Path, "read_bytes", return_value=record):
            self.assertEqual(runner.mount_cpu(9)[:3], (88, 24, 24))
        with patch.object(Path, "read_bytes", return_value=b"9 (x) R 0"):
            with self.assertRaisesRegex(ValueError, "truncated"):
                runner.mount_cpu(9)

    def test_reader_release_batches(self):
        rows = self.invoke('measure("fuse")', sample(tokens=0), sample(3, 1, tokens=1), sample(3, 2, tokens=3))
        self.assertEqual(rows[0]["nm"]["rpc_requests_by_op"]["close"], 2)
        self.assertEqual(rows[0]["nm"]["nm_closed_tokens"], 3)
        with self.assertRaisesRegex(ValueError, "closes"):
            self.invoke('measure("fuse")', sample(tokens=0), sample(3, 1, tokens=4))

    def test_missing_extra_or_failed_rpcs(self):
        for after in [sample(2, 2), sample(4, 4), sample(3, 4), sample(3, 3, errors=1), sample(3, 3, faults=1)]:
            with self.assertRaises(ValueError):
                self.invoke("measure()", sample(), after)
        with self.assertRaises(ValueError):
            self.invoke('measure("named")', sample(), sample(1, 1))
        with patch.object(runner.nm_metrics, "snapshot", return_value=sample(3, 2)):
            with patch.object(runner.time, "monotonic", side_effect=[0, 6]), self.assertRaisesRegex(ValueError, "closes"):
                runner.finish(ENDPOINTS, sample(), 3)

    def test_bad_identity_sends_eof_before_work(self):
        wrong = sample()
        for node in wrong.values():
            node["labels"]["filesystem_id"] = "2"
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "cleaned"
            script = f'start()\nassert sys.stdin.readline() == ""\nopen({str(marker)!r}, "w").close()'
            with self.assertRaisesRegex(ValueError, "filesystem_id"):
                self.invoke(script, wrong)
            self.assertTrue(marker.is_file())

    def test_broken_protocol_and_exit_discard_all_rows(self):
        for tail in ['emit(event="stop")', 'print("bad JSON")', 'print("{}", end="")',
                     'start(); input()', 'measure(epoch=1)', 'sys.exit(3)']:
            with self.subTest(tail=tail), self.assertRaises(ValueError):
                self.invoke("measure()\n" + tail, sample(), sample(3, 3), sample(), sample(3, 3))


if __name__ == "__main__":
    unittest.main()
