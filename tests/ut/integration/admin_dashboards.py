"""Evaluate the shipped Grafana expressions with deterministic Prometheus samples."""

import json
from pathlib import Path
import re
import subprocess


def expand(expr, **filters):
    expr = expr.replace("$__rate_interval", "2m")
    return re.sub(r"\$\{(node|disk|service|endpoint|cache_host|namespace|shard|sdk|fs_host|fs_cluster|fs_namespace|filesystem|nm)(?::regex)?\}", lambda m: filters.get(m[1], ".*"), expr)


def verify_queries(promtool, work):
    folder = Path(__file__).resolve().parents[3] / "adminserver" / "monitoring"
    panels = {}
    rules = []
    for name in ("cluster", "disks", "health", "control", "kitecache", "neofs"):
        board = json.loads((folder / (name + ".json")).read_text())
        assert board["uid"] == "kytestore-" + name and "kytestore-ops" in board["tags"]
        for panel in board["panels"]:
            queries = [expand(q["expr"]) for q in panel["targets"]]
            panels[panel["title"]] = panel["targets"]
            for query in queries:
                assert "$" not in query, query
                rules.append({"record": f"kytestore_dashboard_test_{len(rules)}", "expr": query})
    rulefile = work / "dashboard-rules.json"
    rulefile.write_text(json.dumps({"groups": [{"name": "shipped-panels", "rules": rules}]}))
    subprocess.run([promtool, "check", "rules", rulefile], check=True)

    fixtures, checks = [], []

    def series(name, labels, values):
        fields = ",".join(f'{k}="{v}"' for k, v in labels.items())
        fixtures.append({"series": name + "{" + fields + "}", "values": values})

    def check(title, index, expected, at="1m", **filters):
        expr = expand(panels[title][index]["expr"], **filters)
        samples = [{"labels": labels, "value": value} for labels, value in expected]
        checks.append({"expr": expr, "eval_time": at, "exp_samples": samples})

    def value(n):
        return [("{}", n)]

    # Seven measured disks span every boundary, a registered eighth has no capacity observation.
    tib = 2**40
    disks = [(1000, 500), (tib, 0), (4*tib, 4*tib), (8*tib, 4*tib), (5000, 4250), (1000, 950), (1000, 700)]
    for idx in range(8):
        labels = {"job": "kytestore-admin", "kyte_cluster": "7", "kyte_node": "n", "kyte_disk": str(idx)}
        series("kytestore_admin_disk_capacity_sampled", labels, f"{int(idx < 7)}+0x4")
        policy = dict(labels, policy="active" if idx in (0, 1, 2, 7) else "offline")
        series("kytestore_admin_disk_lease_live", policy, f"{int(idx < 7)}+0x4")
        series("kytestore_admin_disk_lease_pending", policy, "0 0 0 1 0" if idx == 7 else "0+0x4")
        if idx < 7:
            cap, used = disks[idx]
            series("kytestore_admin_disk_usable_bytes", labels, f"{cap}+0x4")
            series("kytestore_admin_disk_used_bytes", labels, f"{used}+0x4")
    for idx, count in enumerate([1, 2, 1, 1, 2]):
        check("Disk utilization distribution", idx, value(count))
    for idx, count in enumerate([4, 1, 1, 1]):
        check("Usable capacity distribution", idx, value(count))
    check("Measured disks", 0, value(7))
    check("Physical bytes used", 0, value(sum(u for _, u in disks)))
    check("Free physical space", 0, value(sum(c-u for c, u in disks)))
    check("Live disks without capacity", 0, value(0))
    # Disk 7 passes its local deadline first. Only a subsequent Coordinator observation confirms expiry.
    check("Awaiting Coordinator confirmation", 0, value(1), at="45s")
    check("Expired disk leases", 0, value(0), at="45s")
    check("Awaiting Coordinator confirmation", 0, value(0))
    check("Capacity sample coverage", 0, value(87.5))
    check("Expired disk leases", 0, value(25))
    check("Weighted disk utilization", 0, value(100 * sum(u for _, u in disks) / sum(c for c, _ in disks)))
    check("Weighted disk utilization", 0, value(85), disk="4")
    check("Weighted disk utilization", 0, [], disk="7")
    check("Disk utilization distribution", 0, [], node="absent")
    check("Physical disk space", 1, value(0), disk="1")

    # Two successful read calls contribute four merged ranges and one backend submission.
    io = dict(job="kytestore", kyte_role="cs", kyte_node="n", kyte_disk="0")
    means = []
    for title, op, stage, step, size in (
            ("Read RPC", "read", "request", 60, 4096), ("Append RPC", "append", "request", 30, 1024),
            ("Backend read", "read", "backend_read", 30, 8192),
            ("Backend write", "append", "backend_write", 30, 4096), ("", "read", "multi_read_range", 120, 2048)):
        labels = dict(io, operation=op, stage=stage)
        series("kytestore_chunkserver_io_size_bytes_sum", labels, f"0+{step*size}x4")
        series("kytestore_chunkserver_io_size_bytes_count", labels, f"0+{step}x4")
        series("kytestore_chunkserver_io_size_bytes_bucket", dict(labels, le=str(size)), f"0+{step}x4")
        means.append((f'{{operation="{op}",stage="{stage}"}}', size))
        if title:
            check(title + " size distribution", 0, [(f'{{le="{size}"}}', step / 30)])
    check("Mean I/O size", 0, means)
    check("Mean I/O size", 0, [], disk="1")
    for idx, metric in enumerate(("image_allocated", "admission", "filesystem_available")):
        series(f"kytestore_chunkserver_disk_{metric}_bytes", io, f"{idx+1}+0x4")
        check("Sparse disk space", idx, value(idx+1))
    # Two active disks complete 15 and 135 calls per interval. All 15 on the first disk fail.
    for idx, step in enumerate((15, 135, 0)):
        labels = {"job": "kytestore", "kyte_role": "cs", "kyte_node": "n", "kyte_disk": str(idx)}
        series("kytestore_chunkserver_completed_total", dict(labels, operation="read"), f"0+{step}x4")
        errors = 15 if idx == 0 else 0
        series("kytestore_chunkserver_failed_total", dict(labels, operation="read"), f"0+{errors}x4")
        series("kytestore_chunkserver_errors_total", dict(labels, code="io_timeout"), f"0+{errors}x4")
    # The two-minute rate window includes one minute of data starting at zero.
    check("CS completions per second", 0, [('{operation="read"}', 5)])
    check("Read and append error rate", 0, [('{operation="read"}', 10)])
    check("Read and append error rate", 0, [], disk="2")
    check("Active disks returning I/O errors", 0, value(50))
    check("Highest per-disk I/O error rate", 0, [('{kyte_disk="0",kyte_node="n"}', 100)])
    admin = {"job": "kytestore-admin", "kyte_cluster": "7"}
    series("kytestore_admin_inventory_live", admin, "1+0x4")
    series("kytestore_admin_disk_observed_live_seconds_total", dict(admin, kyte_node="n", kyte_disk="0"), "0+15x4")
    series("kytestore_admin_disk_lease_losses_total", dict(admin, kyte_node="n", kyte_disk="0"), "0 0 0 1 1")
    check("Lease losses per 100 observed disk-hours", 0, value(6000))

    for role, name, port, workers in (("ms", "metaserver", "9800", 1), ("coordinator", "coordinator", "9700", 3)):
        labels = {"job": "kytestore", "kyte_role": role, "instance": "127.0.0.1:" + port}
        for metric, amount in (("ready", 1), ("rpc_workers", 4), ("rpc_workers_busy", workers),
                               ("metastore_pool_capacity", 8), ("metastore_pool_in_use", 3),
                               ("metastore_pool_waiters", 2)):
            series(f"kytestore_{name}_{metric}", labels, f"{amount}+0x4")
    check("Busiest RPC workers", 0, value(75))
    check("Busiest RPC workers", 0, value(25), endpoint="127.0.0.1:9800")
    check("Busiest metadata pool", 0, value(37.5))
    check("Waiting for a connection", 0, value(4))
    check("Ready endpoints", 0, value(100), service="coordinator")

    # Only disk 0 has a positive denominator. An empty disk can still
    # have tombstones, and a missing measurement must remain unknown.
    for disk in ("0", "1", "2"):
        target = dict(io, kyte_disk=disk)
        series("kytestore_chunkserver_disk_physical_used_bytes", target, "12288+0x4")
        if disk != "2":
            series("kytestore_chunkserver_disk_logical_used_bytes", target, "4096+0x4" if disk == "0" else "0+0x4")
    slot = '{job="kytestore",kyte_disk="0",kyte_node="n",kyte_role="cs"}'
    check("Disk allocation per live Chunk byte", 0, [(slot, 3)])
    check("Disk allocation per live Chunk byte", 0, [], disk="1")
    series("kytestore_chunkserver_reclaim_pending_logical_bytes", io, "2048+0x4")
    check("Logical bytes waiting for reclaim", 0, [("kytestore_chunkserver_reclaim_pending_logical_bytes" + slot, 2048)])
    series("kytestore_chunkserver_reclaim_logical_bytes_total", io, "0+61440x8")
    series("kytestore_chunkserver_reclaim_recent_attempts_total", io, "0+15x8")
    series("kytestore_chunkserver_recovery_attempts_total", dict(io, action="reclaim"), "0+45x8")
    series("kytestore_chunkserver_recovery_attempts_total", dict(io, action="repair"), "0+90x8")
    check("Logical bytes reclaimed", 0, value(4096), at="2m")
    check("Reclamation attempts", 0, value(1), at="2m")
    check("Reclamation attempts", 1, value(3), at="2m")

    ms = dict(job="kytestore", kyte_role="ms", instance="127.0.0.1:9800")
    series("kytestore_metaserver_reclaim_turns_total", ms, "0+15x8")
    series("kytestore_metaserver_reclaim_groups_total", dict(ms, source="prefix"), "0+60x8")
    series("kytestore_metaserver_reclaim_mapped_bytes_total", dict(ms, source="prefix"), "0+61440x8")
    check("Catalog retirement throughput", 0, [('{source="prefix"}', 4)], at="2m")
    check("Catalog retirement throughput", 1, value(1), at="2m")
    check("Retired mappings by source", 0, [('{source="prefix"}', 4096)], at="2m")
    series("kytestore_metaserver_metadata_gc_candidates_total", dict(ms, result="deferred"), "0+30x8")
    series("kytestore_metaserver_metadata_gc_parent_wakeups_total", ms, "0+15x8")
    series("kytestore_metaserver_metadata_gc_errors_total", ms, "0+0x8")
    series("kytestore_metaserver_metadata_gc_oldest_due_age_microseconds", ms, "2500000+0x4")
    check("Metadata GC decisions", 0, [('{result="deferred"}', 2)], at="2m")
    check("Metadata GC decisions", 1, value(1), at="2m")
    check("Metadata GC decisions", 2, value(0), at="2m")
    check("Metadata GC oldest due age", 0, [('{instance="127.0.0.1:9800",job="kytestore",kyte_role="ms"}', 2.5)])
    check("Metadata GC oldest due age", 0, [], service="coordinator")

    # A down writer or follower can still have older samples. Exclude both from live gauges.
    for idx, (up, writer, views, age) in enumerate(((1, 1, 0, 0), (1, 0, 7, 42), (0, 1, 0, 0), (0, 0, 8, 99))):
        target = {"job": "kytestore-plugin", "kyte_plugin": "kitecache", "instance": f"host-{idx}"}
        series("up", target, f"{up}+0x4")
        cache = dict(target, namespace_id="42", shard_id="3", sdk_id=str(idx))
        for metric, gauge in (("active_writer", writer), ("owned_buckets", 64 * writer), ("follower", 1 - writer),
                              ("follower_views", views), ("follower_oldest_check_age_seconds", age)):
            series("kytestore_kitecache_" + metric, cache, f"{gauge}+0x4")
        if idx:
            continue
        for result, step in (("ok", 30), ("miss", 10), ("error", 5)):
            series("kytestore_kitecache_requests_total", dict(cache, op="get", result=result), f"0+{step}x4")
        for le in ("1", "+Inf"):
            series("kytestore_kitecache_request_duration_seconds_bucket", dict(cache, op="get", le=le), "0+15x4")
        series("kytestore_kitecache_grant_losses_total", cache, "0+1x4")
        series("kytestore_kitecache_cleaner_failures_total", cache, "0+2x4")
    check("KiteCache scrape health", 0, value(100), cache_host="host-1")
    check("Active cache writers", 0, value(1))
    check("Active cache writers", 0, [], namespace="7")
    check("KiteCache followers", 0, value(1), shard="3")
    check("Oldest follower check", 0, value(42))
    check("Oldest follower check", 0, [], sdk="0")
    check("Local follower views", 0, [], sdk="3")
    check("Buckets held by active writers", 0, [], sdk="2")
    check("KiteCache Get hit rate", 0, value(75))
    check("KiteCache Get hit rate", 0, [], sdk="1")
    check("Get outcomes", 0, [('{result="ok"}', 1), ('{result="miss"}', 1/3), ('{result="error"}', 1/6)])
    check("KiteCache error percentage", 0, [('{op="get"}', 100*(1/3)/3)])
    check("KiteCache P99 latency", 0, [('{op="get"}', 0.99)])
    check("Writer grant changes", 1, [('{namespace_id="42",shard_id="3"}', 2)])
    check("House Cleaner interruptions", 0, [('{namespace_id="42",shard_id="3"}', 4)])

    for i in range(3):
        target = {"job": "kytestore-neofs", "kyte_plugin": "neofs", "instance": f"nm-{i}"}
        nm = dict(target, cluster_id="9", namespace_id="42", filesystem_id="10001", nm_id=str(i))
        series("up", target, "0+0x8" if i == 2 else "1+0x8")
        series("kytestore_neofs_assigned_shards", nm, "3+0x4")
        series("kytestore_neofs_space_complete", nm, "0+0x4" if i == 1 else "1+0x4")
        series("kytestore_neofs_gc_backlog_bytes", nm, "4100+0x4")
        series("kytestore_neofs_nm_gc_completed_bytes_total", nm, "0+3000x8")
        for key, increment in (("discard_calls", 3), ("discard_requested_bytes", 6000),
                               ("discard_committed_bytes", 3000), ("discard_us", 6000),
                               ("discard_wait_ms", 60), ("sweep_us", 15000), ("sweep_calls", 3),
                               ("grant_skips", 15), ("sweep_entries", 60)):
            series(f"kytestore_neofs_nm_gc_{key}_total", nm, f"0+{increment}x8")
        series("kytestore_neofs_rpc_requests_total", dict(nm, op="lookup"), "0+30x4")
        series("kytestore_neofs_rpc_duration_us_total", dict(nm, op="lookup"), "0+3000x4")
        for key, increment in (("fifo_groups", 10), ("fifo_requests", 40), ("fifo_wait_us", 2400),
                               ("publish_groups", 4), ("publish_requests", 6), ("publish_apply_us", 80),
                               ("publish_commit_us", 2048)):
            series(f"kytestore_neofs_nm_{key}_total", nm, f"0+{increment}x4")
        for le in ("1.0", "+Inf"):
            series("kytestore_neofs_rpc_latency_seconds_bucket", dict(nm, op="lookup", le=le), "0+30x4")
        series("kytestore_neofs_rpc_latency_seconds_count", dict(nm, op="lookup"), "0+30x4")
        series("kytestore_neofs_rpc_faults_total", dict(nm, op="lookup"), "0+30x4")
        series("kytestore_neofs_nm_topology_current", nm, "1+0x4")
        series("kytestore_neofs_nm_wal_queue_waiters", nm, "3+0x4")
        series("kytestore_neofs_nm_wal_queue_wait_completions_total", nm, "0+15x4")
        series("kytestore_neofs_nm_wal_queue_wait_us_total", nm, "0+15000x4")
        series("kytestore_neofs_nm_wal_queue_rejections_total", nm, "0+30x4")
        series("kytestore_neofs_nm_peer_workers", nm, "16+0x4")
        series("kytestore_neofs_nm_blob_inflight_rpcs_limit", nm, "96+0x4")
    # Only the complete, up owner contributes. An incomplete report is not zero.
    check("Data waiting for collection", 2, [
        ('kytestore_neofs_gc_backlog_bytes{cluster_id="9",filesystem_id="10001",instance="nm-0",'
         'job="kytestore-neofs",kyte_plugin="neofs",namespace_id="42",nm_id="0"}', 4100)])
    # A separate filesystem has one owner. Neither a zero denominator nor
    # an ambiguous owner should produce a physical/logical ratio.
    solo = dict(target, cluster_id="9", namespace_id="42", filesystem_id="500", instance="nm-0", nm_id="0")
    series("kytestore_neofs_user_bytes", solo, "0 10 10 10 10")
    series("kytestore_neofs_physical_bytes", solo, "35+0x4")
    series("kytestore_neofs_space_complete", solo, "1+0x4")
    check("NeoFS space amplification", 0, [], at="0s", filesystem="500")
    label = '{cluster_id="9",filesystem_id="500",instance="nm-0",job="kytestore-neofs",kyte_plugin="neofs",namespace_id="42",nm_id="0"}'
    check("NeoFS space amplification", 0, [(label, 3.5)], filesystem="500")
    check("NeoFS space amplification", 0, [], filesystem="10001")
    check("NM logical GC throughput", 0, [('{instance="nm-0"}', 200)], at="2m", nm="0")
    check("NM logical GC throughput", 0, [], at="2m", nm="2")
    # Evaluate GC rates with a full two-minute sample window.
    for title, index, expected in (("NM Discard throughput", 0, 400), ("NM Discard throughput", 1, 200),
                                   ("NM GC mean duration", 0, 0.02), ("NM GC mean duration", 1, 0.002),
                                   ("NM GC mean duration", 2, 0.005), ("NM GC deferrals and errors", 0, 1),
                                   ("NM sweep activity", 1, 4)):
        check(title, index, [('{instance="nm-0"}', expected)], at="2m", nm="0")
        check(title, index, [], at="2m", fs_host="nm-2")
    for title, index, expected in (("NM topology status", 0, 1), ("NM WAL admission", 0, 3),
                                   ("NM WAL admission delay", 0, 0.001), ("NM admission and maintenance failures", 0, 1),
                                   ("NM Peer concurrency", 1, 16), ("NM Blob RPC pressure", 1, 96),
                                   ("NM FIFO grouping", 0, 4), ("NM FIFO grouping", 1, 1.5),
                                   ("NM queue and publication latency", 0, 60),
                                   ("NM queue and publication latency", 1, 20),
                                   ("NM queue and publication latency", 2, 512)):
        check(title, index, [('{instance="nm-0"}', expected)], nm="0")
        check(title, index, [], fs_host="nm-2")
    check("NM handler P99", 0, [('{op="lookup"}', 0.99)])
    check("NM handler P99", 0, [], nm="2")
    check("NM service faults", 0, [('{op="lookup"}', 2)])
    check("NM service faults", 0, [], fs_namespace="100")
    check("NeoFS scrape health", 0, value(100), fs_host="nm-0")
    check("Mounted shards", 0, value(6))
    check("Mounted shards", 0, [], fs_namespace="100")
    check("Metadata requests", 0, [('{op="lookup"}', 2)])
    check("Mean handler latency", 0, [('{op="lookup"}', 100)], nm="0")
    target = {"job": "kytestore-neofs", "kyte_plugin": "neofs", "instance": "app"}
    sdk = dict(target, cluster_id="9", namespace_id="42", filesystem_id="10001", sdk_id="83")
    series("up", target, "1+0x8")
    series("kytestore_neofs_sdk_extent_hits_total", sdk, "0+45x4")
    series("kytestore_neofs_sdk_extent_misses_total", sdk, "0+15x4")
    # 18,000 bytes per 15 s yields an exact 1,200 B/s after rate() extrapolation in both promtool 2 and 3.
    series("kytestore_neofs_sdk_direct_write_bytes_total", sdk, "0+18000x8")
    label = '{instance="app",sdk_id="83"}'
    check("SDK extent cache hit rate", 0, [(label, 75)], nm="0")
    check("SDK direct throughput", 1, [(label, 1200)], at="2m")
    check("SDK direct throughput", 1, [], fs_namespace="100")
    cases = [{"interval": "15s", "input_series": fixtures, "promql_expr_test": checks}]
    fixtures, checks = [], []
    for disk, used in (("growing", "0+15x1440"), ("flat", "100+0x1440"), ("changed", "0+15x1440")):
        sample = dict(job="kytestore-admin", kyte_cluster="7", kyte_node="growth", kyte_disk=disk)
        series("kytestore_admin_disk_capacity_sampled", sample, "1+0x1440")
        series("kytestore_admin_disk_used_bytes", sample, used)
        series("kytestore_admin_disk_usable_bytes", sample,
               "43200+0x1440" if disk != "changed" else "43200+0x1439 86400")
    check("Estimated time to full", 0, [], at="1m", node="growth")
    check("Estimated time to full", 0, [
        ('{job="kytestore-admin",kyte_cluster="7",kyte_node="growth",kyte_disk="growing"}', 21600)
    ], at="6h", node="growth")
    cs = dict(job="kytestore", kyte_role="cs", kyte_node="reclaim", kyte_disk="disk", instance="cs-1")
    series("up", cs, "1+0x8")
    series("kytestore_chunkserver_reclaim_unmapped_bytes_total", cs, "0+1500x8")
    check("CS physical reclamation", 0, [('{kyte_node="reclaim"}', 100)], at="2m", node="reclaim")
    spec = work / "dashboard-values.json"
    cases.append({"interval": "15s", "input_series": fixtures, "promql_expr_test": checks})
    spec.write_text(json.dumps({"tests": cases}))
    subprocess.run([promtool, "test", "rules", spec], check=True)
