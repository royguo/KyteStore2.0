#!/usr/bin/env python3
"""Read-only check of one NeoFS filesystem using its NM OpenMetrics endpoints."""

import argparse
import concurrent.futures
import http.client
import ipaddress
import json
import re
from pathlib import Path

NETWORKS = [ipaddress.ip_network(cidr) for cidr in ("127.0.0.0/8", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
MAX_SCRAPE = 4 << 20
PREFIX = "kytestore_neofs_"
IDENTITY = ("cluster_id", "namespace_id", "filesystem_id", "nm_id")
LOCAL = {"shard_count", "assigned_shards", "sampled_shards", "local_sample_age_ms", "report_interval_ms",
         "nm_topology_current", "takeover_shards", "nm_wal_queue_waiters"}
GLOBAL = {"space_fence", "space_complete", "space_reported_shards", "space_stale_shards",
          "capacity_bytes", "user_bytes", "physical_bytes"}
# Older NMs can participate during a rolling upgrade. Preserve missing
# gauges as unknown and never add data from two shard-zero reporters.
LOCAL_GC = {"local_gc_backlog_bytes", "local_gc_backlog_age_ms"}
SPACE_GC = {"meta_bytes", "data_bytes", "live_data_bytes", "obsolete_data_bytes", "pending_gc_bytes", "gc_backlog_bytes"}
GAUGES = LOCAL | GLOBAL | LOCAL_GC | SPACE_GC | {"shard_assignment", "shard_isolation", "nm_isolated_shards"}


def endpoint(value):
    host, _, port = value.partition(":")
    addr = ipaddress.IPv4Address(host)
    if not any(addr in network for network in NETWORKS) or not re.fullmatch(r"[0-9]{1,5}", port) or not 0 < int(port) < 65536:
        raise ValueError("expected a private or loopback IPv4 address and port")
    return f"{addr}:{int(port)}"


def parse(text):
    """Decode the NM's fixed numeric gauges. Preserve all bits of the identity."""
    if not text.endswith("# EOF\n"):
        raise ValueError("incomplete OpenMetrics response")
    row, assigned, isolated = {}, [], []
    for line in text.splitlines():
        if not line.startswith(PREFIX):
            continue
        key, _, rest = line[len(PREFIX):].partition("{")
        if key not in GAUGES:
            continue
        labels, _, value = rest.partition("} ")
        if not re.fullmatch(r'[a-z_]+="[0-9,\-]+"(?:,[a-z_]+="[0-9,\-]+")*', labels) or not re.fullmatch(r"[0-9]{1,20}", value):
            raise ValueError("invalid gauge")
        pairs = re.findall(r'([a-z_]+)="([^"]+)"', labels)
        tags = dict(pairs)
        if len(tags) != len(pairs):
            raise ValueError("duplicate label")
        for tag in IDENTITY:
            part = tags.pop(tag, "")
            if not re.fullmatch(r"[0-9]{1,20}", part) or row.setdefault(tag, part) != part:
                raise ValueError("missing or inconsistent filesystem identity")
        if key in ("shard_assignment", "shard_isolation"):
            ranges = assigned if key == "shard_assignment" else isolated
            count = 0
            for part in tags.pop("shard_ids", "").split(","):
                if not re.fullmatch(r"[0-9]{1,5}(-[0-9]{1,5})?", part):
                    raise ValueError("invalid shard range")
                start, _, end = part.partition("-")
                lo, hi = int(start), int(end or start)
                if hi < lo or hi >= 65535 or len(ranges) >= 65535:
                    raise ValueError("out-of-bounds shard range")
                count += hi - lo + 1
                ranges.append((lo, hi))
            if count != int(value):
                raise ValueError("shard range count mismatch")
        elif key not in row:
            row[key] = int(value)
        else:
            raise ValueError("duplicate gauge")
        if tags:
            raise ValueError("unexpected labels")
    if not LOCAL <= row.keys() or not 1 <= row["shard_count"] <= 65535:
        raise ValueError("missing required NeoFS NM gauges or invalid shard count")
    # Bound subsequent per-ID work by the filesystem size, even with an
    # inconsistent scrape that repeats a large range many times.
    for ranges, count in ((assigned, row["assigned_shards"]), (isolated, row.get("nm_isolated_shards", 0))):
        if (count > row["shard_count"] or sum(b - a + 1 for a, b in ranges) != count or
                any(b >= row["shard_count"] for a, b in ranges)):
            raise ValueError("inconsistent shard assignments")
    blocked = [i for lo, hi in isolated for i in range(lo, hi + 1)]
    if blocked:
        seen = set(blocked)
        if len(seen) != len(blocked) or any(i in seen for a, b in assigned for i in range(a, b + 1)):
            raise ValueError("inconsistent isolated shards")
    row["isolated"] = blocked
    if (GLOBAL | SPACE_GC).intersection(row):
        if not GLOBAL <= row.keys() or not row["space_fence"] or not any(a == 0 for a, _ in assigned):
            raise ValueError("invalid shard 0 report")
    return row, assigned


def scrape(target, timeout):
    client = http.client.HTTPConnection(target, timeout=timeout)
    try:
        client.request("GET", "/metrics")
        response = client.getresponse()
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        body = response.read(MAX_SCRAPE + 1)
        if len(body) > MAX_SCRAPE:
            raise ValueError("oversized metrics response")
        return parse(body.decode())
    finally:
        client.close()


def check(targets, timeout=3):
    nodes, issues, failures = {}, [], {}
    counts, peers, reports = [], set(), []
    result = {"nodes": nodes, "issues": issues, "failures": failures}
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        futures = {host: pool.submit(scrape, host, timeout) for host in targets}
        for host, job in futures.items():
            try:
                values, ranges = job.result()
            except (OSError, http.client.HTTPException, ValueError) as error:
                failures[host] = str(error)
                continue
            identity = [values[k] for k in IDENTITY[:3]]
            if result.setdefault("filesystem", identity) != identity:
                failures[host] = "different cluster, namespace or filesystem"
                continue
            if not counts:
                counts = [0] * values["shard_count"]
            if len(counts) != values["shard_count"] or values["nm_id"] in peers:
                failures[host] = "inconsistent shard count or duplicate NM identity"
                continue
            peers.add(values["nm_id"])
            keys = (LOCAL | LOCAL_GC | {"nm_id", "isolated"}) & values.keys()
            nodes[host] = {k: values[k] for k in sorted(keys)}
            if values["isolated"]:
                issues.append(f"{host} isolated {len(values['isolated'])} shards {values['isolated'][:24]}")
            for start, end in ranges:
                for shard in range(start, end + 1):
                    counts[shard] += 1
            if values["nm_topology_current"] != 1:
                issues.append(f"{host} has no current Coordinator topology")
            if (values["assigned_shards"] != values["sampled_shards"] or
                    values["local_sample_age_ms"] >= 3 * values["report_interval_ms"]):
                issues.append(f"{host} has stale or incomplete local samples")
            if "space_fence" in values:
                reports.append({k: values[k] for k in sorted((GLOBAL | SPACE_GC) & values.keys())})
    missing = [i for i, n in enumerate(counts) if n == 0]
    duplicate = [i for i, n in enumerate(counts) if n > 1]
    result.update(shards=len(counts), missing=missing, overlapping=duplicate)
    if missing or duplicate:
        issues.append(f"missing {len(missing)} shards, overlapping {len(duplicate)} shards")
    # Never combine two fences or publish totals from an ambiguous takeover.
    if len(reports) != 1 or not counts or counts[0] != 1:
        issues.append("expected exactly one shard 0 report and one observed owner")
    else:
        report = reports[0]
        if report["space_complete"] != 1 or report["space_reported_shards"] != len(counts) or report["space_stale_shards"]:
            issues.append("shard 0 reports incomplete or stale samples")
        elif not failures and not issues:
            result["space"] = report
            if report["capacity_bytes"] and report["user_bytes"] > report["capacity_bytes"]:
                issues.append("above soft capacity")
    code = 2 if failures else 1 if issues else 0
    result["status"] = ("current", "degraded", "incomplete")[code]
    return code, result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("targets", nargs="*", metavar="IP:PORT")
    parser.add_argument("--targets-file", type=Path, help="AdminServer plugin-targets/neofs.json for one filesystem")
    parser.add_argument("--json", action="store_true", help="print machine-readable diagnostics")
    args = parser.parse_args()
    try:
        if args.targets_file:
            groups = json.loads(args.targets_file.read_text())
            if not isinstance(groups, list) or not all(isinstance(g, dict) and isinstance(g.get("targets"), list) for g in groups):
                raise ValueError("expected AdminServer file discovery groups")
            args.targets.extend(item for group in groups for item in group["targets"])
        if not 1 <= len(args.targets) <= 1024 or not all(isinstance(t, str) for t in args.targets):
            raise ValueError("provide 1 to 1024 NM endpoints")
        targets = [endpoint(item) for item in args.targets]
        if len(set(targets)) != len(targets):
            raise ValueError("duplicate endpoint")
    except (OSError, ValueError) as error:
        parser.error(str(error))
    code, result = check(targets)
    if args.json:
        print(json.dumps(result, sort_keys=True))
    else:
        print(f"{result['status']}  NMs {len(result['nodes'])}/{len(targets)}  shards {result['shards']}")
        for host, node in result["nodes"].items():
            backlog = ""
            if LOCAL_GC <= node.keys():
                backlog = f"  GC backlog {node['local_gc_backlog_bytes']} B  age {node['local_gc_backlog_age_ms']} ms"
            print(f"{host}  NM {node['nm_id']}  assigned {node['assigned_shards']}  takeover {node['takeover_shards']}"
                  f"  age {node['local_sample_age_ms']} ms  WAL waiters {node['nm_wal_queue_waiters']}"
                  f"{backlog}")
        for host, message in result["failures"].items():
            print(host, message)
        for issue in result["issues"]:
            print(issue)
        for name in ("missing", "overlapping"):
            if result[name]:
                print(name, result[name][:24], "..." if len(result[name]) > 24 else "")
        if "space" in result:
            space = result["space"]
            print(f"User {space['user_bytes']} B  physical estimate {space['physical_bytes']} B"
                  f"  soft limit {space['capacity_bytes']} B")
            if SPACE_GC <= space.keys():
                print(f"Meta {space['meta_bytes']} B  data {space['data_bytes']} B  live {space['live_data_bytes']} B"
                      f"  GC backlog {space['gc_backlog_bytes']} B"
                      f"  obsolete {space['obsolete_data_bytes']} B  retired {space['pending_gc_bytes']} B")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
