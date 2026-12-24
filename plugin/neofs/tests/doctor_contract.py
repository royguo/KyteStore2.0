"""Exercise the installed NM inspection contract without a running filesystem."""
import http.server
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import neofs_doctor as doctor


def sample(nm="1", ids="0-1,5", count=3, owner=True, **updates):
    labels = f'cluster_id="7",filesystem_id="18446744073709551613",namespace_id="1",nm_id="{nm}"'
    fields = dict(shard_count=6, assigned_shards=count, sampled_shards=count, local_sample_age_ms=0,
                  nm_topology_current=1, report_interval_ms=1000, takeover_shards=0, nm_wal_queue_waiters=0)
    if owner:
        fields.update(space_fence=9, space_complete=1, space_reported_shards=6, space_stale_shards=0,
                      capacity_bytes=0, user_bytes=12, physical_bytes=60)
    fields.update(updates)
    body = "".join(f"kytestore_neofs_{k}{{{labels}}} {v}\n" for k, v in fields.items())
    body += f'kytestore_neofs_shard_assignment{{{labels},shard_ids="{ids}"}} {count}\n'
    return body + "# EOF\n"


class Doctor(unittest.TestCase):
    def check(self, *responses):
        def serve(host, _timeout):
            return doctor.parse(responses[int(host)])
        with patch.object(doctor, "scrape", serve):
            return doctor.check([str(i) for i in range(len(responses))])

    def test_coverage(self):
        other = sample("2", "2-4", owner=False)
        code, result = self.check(sample(), other)
        self.assertEqual(code, 0)
        self.assertEqual(result["filesystem"][2], "18446744073709551613")
        self.assertEqual(result["space"]["physical_bytes"], 60)
        # A duplicate and a missing ID cancel if only the totals are compared.
        code, result = self.check(sample(), sample("2", "1-3", owner=False))
        self.assertEqual((code, result["overlapping"], result["missing"]), (1, [1], [4]))
        self.assertNotIn("space", result)
        self.assertEqual(self.check(other)[0], 1)
        self.assertEqual(self.check(sample(), sample("2"))[0], 1)
        self.assertEqual(self.check(sample(), sample())[0], 2)
        self.assertEqual(self.check(sample(), other.replace('cluster_id="7"', 'cluster_id="8"'))[0], 2)
        self.assertEqual(self.check(sample(), sample("2", "2-4", owner=False, shard_count=8))[0], 2)

    def test_lost_topology_or_stale_reports(self):
        for updates in (dict(nm_topology_current=0), dict(local_sample_age_ms=3000), dict(space_complete=0),
                        dict(space_stale_shards=1), dict(space_reported_shards=5), dict(sampled_shards=5),
                        dict(capacity_bytes=11)):
            with self.subTest(updates=updates):
                self.assertEqual(self.check(sample(ids="0-5", count=6, **updates))[0], 1)
        self.assertEqual(self.check(sample(ids="0-5", count=6, local_sample_age_ms=2999,
                                           takeover_shards=4, nm_wal_queue_waiters=2))[0], 0)

    def test_gc_coverage(self):
        owner = sample(meta_bytes=2, data_bytes=18, live_data_bytes=12, obsolete_data_bytes=6,
                       pending_gc_bytes=3, gc_backlog_bytes=9, local_gc_backlog_bytes=3, local_gc_backlog_age_ms=42)
        other = sample("2", "2-4", owner=False)
        code, result = self.check(owner, other)
        self.assertEqual(code, 0)
        self.assertEqual(result["space"]["gc_backlog_bytes"], 9)
        self.assertEqual(result["nodes"]["0"]["local_gc_backlog_age_ms"], 42)
        self.assertNotIn("local_gc_backlog_bytes", result["nodes"]["1"])
        self.assertNotIn("space", self.check(owner)[1])
        self.assertNotIn("gc_backlog_bytes", self.check(sample(), other)[1]["space"])
        self.assertEqual(self.check(owner, sample("2", "2-4", owner=False, gc_backlog_bytes=2))[0], 2)

    def test_invalid_scrapes(self):
        for text in (sample()[:-5], sample(ids="1-3"), sample(ids="0-3"), sample(ids="0,5-6"),
                     sample(ids="0,3-2"), sample(ids="0-1,999999999"), sample(ids="0-5,0-5", count=12),
                     sample() + sample(),
                     sample().replace('nm_id="1"', 'nm_id="6"', 1), '# EOF\n'):
            self.assertEqual(self.check(text)[0], 2)
        for target in ("localhost:9090", "0.0.0.0:12", "8.8.8.8:80", "127.0.0.1:0", "127.0.0.1:99/metrics"):
            with self.assertRaises(ValueError):
                doctor.endpoint(target)

    def test_isolation(self):
        row = sample(ids="0-2,5", count=4, nm_isolated_shards=2)
        row = row.replace("# EOF", row.splitlines()[0].replace("_shard_count", "_shard_isolation")
                          .replace("} 6", ',shard_ids="3-4"} 2') + "\n# EOF")
        code, result = self.check(row)
        self.assertEqual(code, 1)
        self.assertEqual(result["nodes"]["0"]["isolated"], [3, 4])
        self.assertEqual(result["missing"], [3, 4])
        self.assertNotIn("space", result)
        for ids in ("2-3", "4-6", "3,3", "3"):
            self.assertEqual(self.check(row.replace('"3-4"', f'"{ids}"'))[0], 2)
        self.assertEqual(self.check(sample(nm_isolated_shards=1))[0], 2)

    def test_cli(self):
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(self.server.status if self.path == "/metrics" else 404)
                self.end_headers()
                self.wfile.write(sample(ids="0-5", count=6).encode())

            def log_message(self, *_):
                pass

        with http.server.HTTPServer(("127.0.0.1", 0), Handler) as httpd, tempfile.TemporaryDirectory() as folder:
            thread = threading.Thread(target=httpd.serve_forever, args=(0.05,))
            thread.start()
            try:
                target = f"127.0.0.1:{httpd.server_port}"
                path = Path(folder) / "neofs.json"
                path.write_text(json.dumps([{"targets": [target]}]))
                tool = [sys.executable, doctor.__file__, "--json", "--targets-file", path]
                for status, expected in ((200, 0), (503, 2)):
                    httpd.status = status
                    proc = subprocess.run(tool, capture_output=True, text=True, timeout=5)
                    self.assertEqual(proc.returncode, expected, proc.stderr)
                    self.assertEqual(bool(json.loads(proc.stdout)["failures"]), status != 200)
                proc = subprocess.run([*tool, target], capture_output=True, text=True, timeout=5)
                self.assertEqual(proc.returncode, 2)
                self.assertIn("duplicate endpoint", proc.stderr)
            finally:
                httpd.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
