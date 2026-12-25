"""Bracket a training pass with cumulative counters from all NMs of one filesystem.

rpc_requests counts completed NM handlers, including admission errors and local
transaction participants. FIFO counts include maintenance. Publish counters
cover deferred PublishData groups only. nm_publish_wal_groups counts attempted
groups. Obtain journal appends and syncs via shard GetStats, and physical IO
from the ChunkServers. Periodic local_* gauges can lag the entire pass.
"""

from concurrent.futures import ThreadPoolExecutor
import http.client
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import neofs_doctor as doctor


RPC = ("rpc_requests", "rpc_errors", "rpc_faults", "rpc_duration_us")
GROUPS = ("nm_fifo_requests", "nm_fifo_groups", "nm_publish_requests", "nm_publish_groups",
          "nm_publish_wal_groups", "nm_publish_failures", "nm_wal_queue_waits")
OWNERSHIP = ("takeovers", "retirements")
COUNTERS = {name + "_total": name for name in RPC + GROUPS + OWNERSHIP + ("nm_closed_tokens", "nm_stat_nodes")}


def _parse(text):
    gauges, ranges = doctor.parse(text)
    if gauges["isolated"] or gauges["nm_topology_current"] != 1:
        raise ValueError("isolated shards or stale NM topology")
    labels = {key: gauges[key] for key in doctor.IDENTITY}
    counts = {key: {} for key in RPC}
    for line in text.splitlines():
        if not line.startswith(doctor.PREFIX):
            continue
        metric, _, sample = line[len(doctor.PREFIX):].partition("{")
        name = COUNTERS.get(metric)
        if not name:
            continue
        raw, _, value = sample.partition("} ")
        if not (re.fullmatch(r'[a-z_]+="[a-z0-9_]+"(?:,[a-z_]+="[a-z0-9_]+")*', raw) and
                re.fullmatch("[0-9]{1,20}", value) and int(value) < 1 << 64):
            raise ValueError(f"invalid {metric} sample")
        pairs = re.findall(r'([a-z_]+)="([a-z0-9_]+)"', raw)
        tags = dict(pairs)
        if len(tags) != len(pairs):
            raise ValueError(f"duplicate {metric} label")
        target, key = (counts[name], tags.pop("op", None)) if name in RPC else (counts, name)
        if tags != labels or not key or key in target:
            raise ValueError(f"inconsistent labels or duplicate {metric} sample")
        target[key] = int(value)

    missing = set(GROUPS + OWNERSHIP) - counts.keys()
    if missing:
        raise ValueError(f"missing NM counters {sorted(missing)}")
    # ExportRpc emits all operations in each family, including idle operations.
    ops = counts["rpc_requests"].keys()
    if not {"lookup", "open", "read", "pread", "close", "renew"} <= ops or any(counts[k].keys() != ops for k in RPC):
        raise ValueError("incomplete NM RPC operation counters")
    shards = [i for lo, hi in ranges for i in range(lo, hi + 1)]
    return dict(labels=labels, shard_count=gauges["shard_count"], shards=shards, counts=counts)


def _scrape(endpoint):
    conn = http.client.HTTPConnection(endpoint, timeout=3)
    try:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        data = response.read(doctor.MAX_SCRAPE + 1)
        if len(data) > doctor.MAX_SCRAPE:
            raise ValueError("oversized NM metrics response")
        return _parse(data.decode())
    except (ValueError, OSError, http.client.HTTPException) as error:
        raise ValueError(f"{endpoint} NM metrics failed: {error}") from error
    finally:
        conn.close()


def snapshot(endpoints):
    """Read private IPv4:port endpoints. Require exactly one owner of every shard."""
    targets = [doctor.endpoint(address) for address in endpoints]
    if not targets or len(targets) != len(set(targets)):
        raise ValueError("expected distinct NM endpoints")
    with ThreadPoolExecutor(max_workers=min(16, len(targets))) as pool:
        nodes = dict(zip(targets, pool.map(_scrape, targets)))
    first = nodes[targets[0]]
    for node in nodes.values():
        if any(node["labels"][k] != first["labels"][k] for k in doctor.IDENTITY[:3]):
            raise ValueError("different filesystems among NM endpoints")
        if node["shard_count"] != first["shard_count"]:
            raise ValueError("inconsistent NM shard counts")
        if node["counts"]["rpc_requests"].keys() != first["counts"]["rpc_requests"].keys():
            raise ValueError("inconsistent NM operation sets")
    if len({n["labels"]["nm_id"] for n in nodes.values()}) != len(nodes):
        raise ValueError("duplicate NM identity")
    if sorted(i for n in nodes.values() for i in n["shards"]) != list(range(first["shard_count"])):
        raise ValueError("missing or overlapping NM shard assignments")
    return nodes


def delta(before, after):
    """Return totals and nonzero per-operation deltas after validating all series."""
    if not before or before.keys() != after.keys():
        raise ValueError("NM endpoints changed")
    first = next(iter(before.values()))
    result = {key: first["labels"][key] for key in doctor.IDENTITY[:3]}
    result["nm_ids"] = {host: node["labels"]["nm_id"] for host, node in before.items()}
    by_op = {key: {} for key in RPC}
    for host, start in before.items():
        end = after[host]
        if start["labels"] != end["labels"]:
            raise ValueError(f"{host} NM restarted or filesystem changed")
        old, new = start["counts"], end["counts"]
        if start["shards"] != end["shards"] or any(old[k] != new[k] for k in OWNERSHIP):
            raise ValueError(f"{host} shard ownership changed")
        # Older NMs can acknowledge only a single CloseFile per RPC.
        token_count = "nm_closed_tokens"
        if (token_count in old) != (token_count in new):
            raise ValueError(f"{host} changed close token accounting")
        closed = new.get(token_count, new["rpc_requests"]["close"]) - old.get(token_count, old["rpc_requests"]["close"])
        if closed < 0:
            raise ValueError(f"{host} counter reset for closed tokens")
        result[token_count] = result.get(token_count, 0) + closed
        # Before automatic batching, each successful StatNode returned one row.
        if ("nm_stat_nodes" in old) != ("nm_stat_nodes" in new):
            raise ValueError(f"{host} changed StatNode accounting")
        def rows(counters):
            return counters.get("nm_stat_nodes", counters["rpc_requests"].get("stat_node", 0)
                                - counters["rpc_errors"].get("stat_node", 0))
        observed = rows(new) - rows(old)
        if observed < 0:
            raise ValueError(f"{host} counter reset for StatNode rows")
        result["nm_stat_nodes"] = result.get("nm_stat_nodes", 0) + observed
        for key in GROUPS:
            if new[key] < old[key]:
                raise ValueError(f"{host} counter reset for {key}")
            result[key] = result.get(key, 0) + new[key] - old[key]
        for key in RPC:
            if new[key].keys() != old[key].keys():
                raise ValueError(f"{host} {key} operations changed")
            for op, value in new[key].items():
                diff = value - old[key][op]
                if diff < 0:
                    raise ValueError(f"{host} counter reset for {key} {op}")
                if diff:
                    by_op[key][op] = by_op[key].get(op, 0) + diff
    for key, values in by_op.items():
        name = "rpc_us" if key == "rpc_duration_us" else key
        result[name + "_by_op"] = values
        result[name] = sum(values.values())
    return result
