"""Training benchmark NM snapshots and pass deltas without a running cluster."""

import http.server
import json
from pathlib import Path
import sys
import threading
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench" / "training"))
import nm_metrics as metrics


def sample(nm=1, shard=0, shards=1, calls=3, retirements=0):
    labels = f'cluster_id="7",filesystem_id="18446744073709551613",namespace_id="1",nm_id="{nm}"'
    fields = dict(shard_count=shards, assigned_shards=1, sampled_shards=1, local_sample_age_ms=0,
                  nm_topology_current=1, report_interval_ms=1000, takeover_shards=0, nm_wal_queue_waiters=0)
    fields.update(nm_fifo_requests_total=calls, nm_fifo_groups_total=calls, nm_publish_requests_total=calls,
                  nm_publish_groups_total=calls, nm_publish_wal_groups_total=calls, nm_publish_failures_total=0,
                  nm_wal_queue_waits_total=0)
    fields.update(takeovers_total=0, retirements_total=retirements)
    text = "".join(f"kytestore_neofs_{k}{{{labels}}} {v}\n" for k, v in fields.items())
    text += f'kytestore_neofs_shard_assignment{{{labels},shard_ids="{shard}"}} 1\n'
    for name, value in (("requests", calls), ("duration_us", 5 * calls), ("errors", 1), ("faults", 0)):
        for op in ("lookup", "open", "close", "read", "pread", "renew", "sync_tokens"):
            text += f'kytestore_neofs_rpc_{name}_total{{{labels},op="{op}"}} {value if op == "open" else 0}\n'
    return text + "# EOF\n"


def snapshot(*responses):
    samples = {f"127.0.0.1:{9100 + i}": metrics._parse(text) for i, text in enumerate(responses)}
    with patch.object(metrics, "_scrape", samples.__getitem__):
        return metrics.snapshot(samples)


class TrainingMetrics(unittest.TestCase):
    def test_multiple_nms(self):
        before = snapshot(sample(1, 0, 2), sample(2, 1, 2))
        after = snapshot(sample(1, 0, 2, 8), sample(2, 1, 2, 7))
        result = metrics.delta(before, after)
        self.assertEqual(result["filesystem_id"], "18446744073709551613")
        self.assertEqual(result["nm_ids"], {"127.0.0.1:9100": "1", "127.0.0.1:9101": "2"})
        self.assertEqual(result["rpc_requests_by_op"], {"open": 9})
        self.assertEqual(result["rpc_us_by_op"], {"open": 45})
        self.assertEqual(result["rpc_us"], 45)
        self.assertEqual(result["rpc_errors_by_op"], {})
        self.assertEqual(result["nm_publish_wal_groups"], 9)
        self.assertLess(len(json.dumps(result)), 1024)
        # A reset can be hidden by another NM's increase.
        with self.assertRaisesRegex(ValueError, "reset"):
            metrics.delta(before, snapshot(sample(1, 0, 2, 2), sample(2, 1, 2, 70)))

    def test_closed_token_delta(self):
        def tokens(n):
            row = next(line for line in sample().splitlines() if "nm_fifo_groups_total" in line)
            extra = row.replace("nm_fifo_groups_total", "nm_closed_tokens_total").rsplit(" ", 1)[0] + f" {n}"
            return snapshot(sample().replace(row, row + "\n" + extra))
        start = tokens(2)
        self.assertEqual(metrics.delta(start, tokens(9))["nm_closed_tokens"], 7)
        with self.assertRaisesRegex(ValueError, "counter reset"):
            metrics.delta(start, tokens(1))
        with self.assertRaisesRegex(ValueError, "accounting"):
            metrics.delta(start, snapshot(sample()))

    def test_stat_projection_delta(self):
        def projected(n):
            row = next(line for line in sample().splitlines() if "nm_fifo_groups_total" in line)
            extra = row.replace("nm_fifo_groups_total", "nm_stat_nodes_total").rsplit(" ", 1)[0] + f" {n}"
            return snapshot(sample().replace(row, row + "\n" + extra))
        self.assertEqual(metrics.delta(projected(2), projected(10))["nm_stat_nodes"], 8)
        with self.assertRaisesRegex(ValueError, "counter reset"):
            metrics.delta(projected(5), projected(1))
        with self.assertRaisesRegex(ValueError, "accounting"):
            metrics.delta(projected(5), snapshot(sample()))

    def test_invalid_pass(self):
        initial = snapshot(sample())
        for end in (sample(nm=2), sample(retirements=1), sample().replace('op="open"} 3', 'op="open"} 2'),
                    sample().replace("sync_tokens", "other")):
            with self.assertRaises(ValueError):
                metrics.delta(initial, snapshot(end))

    def test_missing_or_inconsistent_samples(self):
        for targets in ([], ["127.0.0.1:9000", "127.0.0.1:9000"]):
            with self.assertRaises(ValueError):
                metrics.snapshot(targets)
        for inputs in ((sample()[:-1],), (sample().replace("nm_fifo_groups", "other"),),
                       (sample().replace("rpc_errors", "rpc_faults"),),
                       (sample().replace('op="open"', 'op="open",nm_id="1"'),),
                       (sample().replace('op="open"} 3', 'op="open"} -1'),),
                       (sample().replace("rpc_errors", "other"),), (sample(shards=2),),
                       (sample(1, 0, 2), sample(1, 1, 2)), (sample(1, 0, 2), sample(2, 0, 2)),
                       (sample(1, 0, 2), sample(2, 1, 2).replace('cluster_id="7"', 'cluster_id="8"'))):
            with self.assertRaises(ValueError):
                snapshot(*inputs)

    def test_http(self):
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(self.server.status if self.path == "/metrics" else 404)
                self.end_headers()
                self.wfile.write(b"# NM\n" * 16000 + sample().encode())

            def log_message(self, *_):
                pass

        with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            try:
                host = f"127.0.0.1:{server.server_port}"
                server.status = 200
                self.assertEqual(metrics.snapshot([host])[host]["counts"]["rpc_requests"]["open"], 3)
                server.status = 503
                with self.assertRaisesRegex(ValueError, "HTTP 503"):
                    metrics.snapshot([host])
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
