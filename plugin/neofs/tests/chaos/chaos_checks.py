"""Contract checks for the NeoFS process-level chaos runner. No cluster is required."""

from dataclasses import dataclass
import random
import re


@dataclass(frozen=True)
class Fault:
    offset: float  # Earliest injection time in seconds after the workload reports ready.
    action: str  # One of the validated fault actions.
    shard: int  # Victim for a single-owner outage, ignored for cluster-wide faults.


ACTIONS = {"co_partition", "co_reply", "kill", "pause", "both", "restart", "ms", "disk"}
OUTAGE_SECONDS = 11  # Outlast the 9 s Peer ticket and 5 s shard lease before replacement.


def check_alias_observation(row, inode):
    """Return True only for a successful, contradictory pair of ordered reads."""
    transient = ("unavailable", "busy", "io_timeout")
    if row["name"] not in ("not_found", "ok", *transient) or row["home"] not in ("ok", *transient):
        raise RuntimeError(f"unexpected alias status {row}")
    if row["home"] != "ok":
        return False
    if row["inode"] != inode or row["nlink"] not in (1, 2):
        raise RuntimeError(f"wrong surviving inode or link count {row}")
    return row["name"] == "not_found" and row["nlink"] == 2


def ms_options(plan):
    """Expire the dead MS registration at CO before reusing its endpoint."""
    if not any(f.action == "ms" for f in plan):
        return ()
    # CO retains a service for two heartbeat intervals. With the production
    # default (60 s), an 11 s kill can leave the replacement serving another
    # process's endpoint until discovery drops it well after the injection.
    heartbeat_seconds = (OUTAGE_SECONDS - 3) // 2
    return (f"--heartbeat-interval-seconds={heartbeat_seconds}",)


def schedule(seconds, interval, actions, seed, jitter_ms):
    if seconds < 1 or (interval and interval < 30) or not 0 <= jitter_ms <= 2000:
        raise ValueError("use a positive duration, interval zero or >=30, and jitter in [0,2000] ms")
    if not actions or set(actions) - ACTIONS:
        raise ValueError("choose one or more comma-separated actions from " + ", ".join(sorted(ACTIONS)))
    if not interval:
        return []
    rng = random.Random(seed)
    plan = []
    # Allow both the 9 s Coordinator ticket and 5 s MS lease to expire before
    # replacing a process. Reserve additional time for traffic and verification.
    for i, offset in enumerate(range(10, seconds - 25, interval)):
        at = offset + rng.randint(0, jitter_ms) / 1000
        if at + 25 < seconds:
            plan.append(Fault(at, actions[i % len(actions)], i % 2))
    if not plan:
        raise ValueError("no fault fits in this run, increase --seconds or explicitly use --interval=0")
    return plan


def check_reads(reads, mode, retry):
    """Count failed SDK attempts separately from final application errors."""
    for r in reads:
        if (any(r[k] < 0 for k in ("sdk_errors", "retries", "recovered", "errors"))
                or not r["calls"] or r["errors"] >= r["calls"] or r["sdk_errors"] != r["retries"] + r["errors"]
                or r["recovered"] > r["retries"] or r["recovered"] + r["errors"] > r["calls"]
                or (not retry and r["retries"])):
            raise RuntimeError(f"inconsistent read counters {r}")
        if (r["shard"] == 4 or mode == "healthy") and r["sdk_errors"]:
            raise RuntimeError(f"healthy read failed {r}")
        if mode == "on" and retry and r["errors"]:
            raise RuntimeError(f"application could not recover after takeover {r}")
        if mode != "healthy" and r["shard"] == 4 and r["gap_us"] > 5000000:
            raise RuntimeError(f"healthy shard stopped making progress {r}")


def progress(before, after, shards, mixed, rate):
    """Return gains only for an entire sample interval after the fault boundary."""
    if after["ms"] <= before["ms"]:
        return {}
    result = {}
    for shard in shards:
        reads = after[f"reads{shard}"] - before[f"reads{shard}"]
        writes = after[f"writes{shard}"] - before[f"writes{shard}"]
        if reads < 0 or writes < 0:
            raise RuntimeError("workload counters moved backwards")
        # In mixed mode one reader stays active on each shard, even at 100% mutation rate.
        if (mixed or rate < 1000) and not reads:
            return {}
        if rate and not writes:
            return {}
        result[shard] = {"reads": reads, "writes": writes}
    return result


def check_quiet(before, after, offline):
    """After the old lease expires there can be no successes before a replacement."""
    if not before or not after or after["ms"] - before["ms"] < 1000:
        raise RuntimeError("no fresh samples covering the expired lease")
    for shard in offline:
        for kind in ("reads", "writes"):
            key = f"{kind}{shard}"
            if before[key] != after[key]:
                raise RuntimeError(f"{key} changed after expiry and before replacement")


def check_gc_sample(line, shard):
    """Reconcile the per-shard gauges in a single owner sample. No cross-shard snapshot is required."""
    try:
        fields = line.split()
        if fields[:2] != ["NeoFS", "gc"]:
            raise ValueError
        data = {key: int(value) for key, value in (pair.split("=") for pair in fields[2:])}
        if len(data) != len(fields) - 2 or min(data.values()) < 0:
            raise ValueError
        if (data["namespace"] != 1 or data["shard"] != shard or
                data["data_unpublished"] > data["data_writing"] or
                data["data_ready"] > 2 or data["data_writing"] > 4096 or
                data["reachable_logical_bytes"] != data["meta_bytes"] + data["data_bytes"] or
                data["estimated_physical_bytes"] != data["meta_physical_bytes"] + data["data_physical_bytes"] or
                data["data_live_bytes"] + data["data_obsolete_bytes"] != data["data_bytes"] or
                data["backlog_bytes"] != min(2**64 - 1, data["pending_bytes"] + data["data_obsolete_bytes"]) or
                data["data_physical_bytes"] < 3 * data["data_bytes"] or
                data["meta_physical_bytes"] < 3 * data["meta_bytes"]):
            raise ValueError
    except (KeyError, ValueError) as error:
        raise RuntimeError(f"inconsistent GC space sample for shard {shard}") from error


def check_verified(row, mixed, rate, require_changes):
    if row["confirmed"] != row["writes0"] + row["writes1"]:
        raise RuntimeError("inconsistent mutation counters")
    if row["unknown"] != row["unknown_resolved"] or row["unknown"] > row["reconciled_before"] + row["reconciled_after"]:
        raise RuntimeError("an ambiguous mutation escaped reconciliation")
    if require_changes:
        if not progress({key: 0 for key in row}, row, [0, 1], mixed, rate):
            raise RuntimeError("one of the shards made no progress")
        if mixed and not (row["walks"] and row["batch_calls"] and row["trees"]):
            raise RuntimeError("missing completed walk, batch or tree deletion")
        if mixed and rate >= 10:
            for field in ("create_batches", "ingest_batches", "overwrite_batches", "rename_batches", "unlink_batches"):
                if not row[field]:
                    raise RuntimeError("missing mutation coverage for " + field)


def check_fencing(text, shard):
    """A normal exit, crash or unrelated storage error is not evidence of fencing."""
    expected = ("NeoFS lease lost", "NeoFS lease expired", "NeoFS ownership lost")
    for line in text.splitlines():
        for reason in expected:
            if line.startswith(f"{reason} shard={shard} ") or line == f"{reason} shard={shard}":
                return reason
    raise RuntimeError(f"owner {shard} exited without a fencing diagnostic")


def check_ms_exit(text, shard):
    """A failed Sync can stop a busy owner before its next renewal is due."""
    try:
        return "fenced", check_fencing(text, shard)
    except RuntimeError:
        pass
    # Only the log suffix from this particular outage is admissible. An
    # unrelated commit error, generic exit or earlier outage cannot qualify.
    storage = re.compile(r"NeoFS storage failed op=(stat|create_segment|publish_head) .*status=(11|12) cause=(0|11)$")
    stop = re.compile(rf"NeoFS stopped serving after group failure shard={shard} stage=commit "
                      r"status=(11|12) mutations=[1-9][0-9]* lease_live=1$")
    failure = None
    for line in text.splitlines():
        hit = storage.fullmatch(line)
        if hit:
            failure = hit.group(1)
        elif line.startswith("NeoFS recovered "):
            failure = None
        elif failure and stop.fullmatch(line):
            return "ms_stop", f"commit stopped after unavailable {failure}"
    raise RuntimeError(f"owner {shard} exited without ownership loss or evidence of failed MS I/O")


def check_inspection(code, row, live, abandoned=False, shards=2):
    """An inconclusive offline pass must never count as a successful run."""
    if live:
        if (code != 2 or row.get("result") != "incomplete" or row.get("stage") != "inspect" or
                row.get("checked") != 0 or row.get("status") != 8):  # KYTESTORE_BUSY
            raise RuntimeError(f"fsck did not reject a live owner: {row}")
    elif abandoned:
        if (code != 3 or row.get("result") != "recovery_required" or row.get("stage") != "complete" or
                row.get("checked") != shards or row.get("streams", 0) < 2 or row.get("status") != 0):
            raise RuntimeError(f"fsck missed abandoned writers: {row}")
    elif (code or row.get("result") != "clean" or row.get("stage") != "complete" or
          row.get("checked") != shards or row.get("meta_blobs", 0) < shards or row.get("files", 0) <= 0 or
          any(row.get(field) != 0 for field in ("transactions", "unpublished_records", "streams", "status", "counter_drift"))):
        raise RuntimeError(f"offline fsck failed: {row}")
