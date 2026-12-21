"""Merge complete trial windows. Never average rates or percentile values across SDK processes."""
import argparse
import json
import math
from collections import defaultdict
from html import escape
from pathlib import Path

LABEL = {"seed": "Prepare", "randread": "Random read", "seqread": "Sequential read", "randwrite": "Random write",
         "seqwrite": "Sequential write", "ingest": "IngestFiles"}
UNIT = {"randread": 4096, "randwrite": 4096, "seqread": 1 << 20, "seqwrite": 1 << 20, "ingest": 16384}


def validate(r):
    phase = r["phase"]
    unit = UNIT.get(phase, r["size_mib"] << 20)
    if phase in ("randread", "randwrite"):
        unit = r.get("io_bytes", 4096)
        if type(unit) is not int or unit not in (4096, 65536):
            raise ValueError("invalid random IO size")
    if (phase not in LABEL or r["calls"] <= 0 or r["ops"] < r["calls"] or r["elapsed_us"] <= 0 or
            len(r["hist"]) != 512 or min(r["hist"]) < 0 or sum(r["hist"]) != r["calls"] or
            r["bytes"] != r["ops"] * unit or r["direct_errors"] or
            r["queue_rejected"] or (phase != "ingest" and r["ops"] != r["calls"])):
        raise ValueError(f"invalid or incomplete window {phase}")
    barrier = r.get("final_fsync_us", 0)
    if not 0 <= barrier <= r["elapsed_us"] or (barrier and phase not in ("randwrite", "seqwrite")):
        raise ValueError(f"invalid final fsync duration {phase}")
    queued, groups = r.get("async_writes", 0), r.get("write_groups", 0)
    if r.get("write_rejected") or ((queued or groups) and (
            phase != "randwrite" or queued != r["ops"] or not 0 < groups <= queued)):
        raise ValueError(f"incomplete async writes {phase}")
    if phase in ("seqread", "randread"):
        if r["data_blob_bytes"] != r["bytes"] or not r["data_blob_reads"]:
            raise ValueError(f"missing direct reads {phase}")
    # Several CS appends can share one MS sync. A multipart publication
    # can also cover several synced Blobs, but never an unsynced prefix.
    elif (not 0 < r["direct_publishes"] <= r["direct_syncs"] <= r["direct_appends"] or
          (phase not in ("randwrite", "seqwrite") and r["direct_syncs"] != r["direct_appends"]) or
          not r["direct_write_bytes"] >= r["bytes"] > r["direct_metadata_bytes"] > 0):
        raise ValueError(f"missing direct publication {phase}")


def percentile(hist, percent):
    remaining = math.ceil(sum(hist) * percent / 100)
    for i, count in enumerate(hist):
        remaining -= count
        if remaining <= 0:
            # Upper microsecond bound for this bin (16 bins per power of two).
            return i if i < 32 else ((17 + i % 16) << (i // 16 - 1)) - 1
    raise ValueError("empty histogram")


def summarize(rows, expected):
    groups = defaultdict(list)
    for r in rows:
        validate(r)
        groups[r["phase"]].append(r)
    if len({r.get("io_bytes", 4096) for r in rows if r["phase"] in ("randread", "randwrite")}) > 1:
        raise ValueError("mixed random IO sizes")
    if not set(UNIT).issubset(groups) or len({r.get("run") for r in rows}) != 1:
        raise ValueError("mixed runs or missing phase")
    result = []
    participants = None
    for phase, title in LABEL.items():
        window = groups[phase]
        if phase == "seed" and not window:
            continue
        identities = {(r.get("client", 0), r.get("worker", 0)) for r in window}
        if len(identities) != expected or len(window) != expected or (participants and identities != participants):
            raise ValueError(f"missing, repeated or mismatched workers for {phase}")
        participants = identities
        if len({(r["jobs"], r["depth"], r["size_mib"], r["ops"] / r["calls"], bool(r.get("async_writes"))) for r in window}) != 1:
            raise ValueError(f"mixed geometry in {phase}")
        start = min(r["start_ms"] for r in window)
        if phase != "seed" and max(r["start_ms"] for r in window) - start > 500:
            raise ValueError(f"clock or start skew in {phase}")
        elapsed = max((r["start_ms"] - start) * 1000 + r["elapsed_us"] for r in window)
        hist = list(map(sum, zip(*(r["hist"] for r in window))))
        def total(field):
            return sum(r[field] for r in window)
        # The single NM observer reports cluster-wide deltas. Never add
        # measurements of the same shards from different clients.
        owners = [r for r in window if "nm_appends" in r]
        if len(owners) > 1:
            raise ValueError(f"duplicate NM counters for {phase}")
        nm = {k: v for k, v in owners[0].items() if k.startswith("nm_")} if owners else {}
        n = total("ops")
        size = total("bytes") // n // 1024
        result.append(dict(phase=phase, label=title, kib=size, ops=n, elapsed_us=elapsed, qps=n * 1e6 / elapsed,
                           mib_s=total("bytes") * 1e6 / elapsed / 2**20, batch=n // total("calls"),
                           mean_ms=total("total_us") / total("calls") / 1000,
                           p50_ms=percentile(hist, 50) / 1000, p95_ms=percentile(hist, 95) / 1000,
                           p99_ms=percentile(hist, 99) / 1000, max_ms=max(r["max_us"] for r in window) / 1000,
                           async_writes=sum(r.get("async_writes", 0) for r in window),
                           write_groups=sum(r.get("write_groups", 0) for r in window),
                           **nm,
                           **{key: total(key) for key in ("read_rpcs", "grouped_reads", "read_groups",
                               "data_blob_opens", "data_blob_retries") if all(key in r for r in window)},
                           **{key: total(key) for key in ("direct_appends", "direct_publishes", "direct_write_bytes", "direct_syncs",
                               "direct_metadata_bytes", "direct_append_us", "direct_sync_us", "direct_publish_us",
                               "peer_rpcs", "data_blob_reads", "extent_cache_hits", "extent_cache_misses")}))
    return result


def report(summary, local):
    header = ["Workload", "KiB", "Ops/s", "MiB/s", "Mean", "P50", "P95", "P99"]
    rows = [[r["label"], str(r["kib"]), f'{r["qps"]:,.0f}', f'{r["mib_s"]:,.1f}',
             *(f'{r[key]:,.2f}' for key in ("mean_ms", "p50_ms", "p95_ms", "p99_ms"))]
            for r in summary if r["phase"] != "seed"]
    title = "NeoFS · local verification" if local else "NeoFS · distributed trial"
    n = next(r["batch"] for r in summary if r["phase"] == "ingest")
    note = f"Latency in ms · IngestFiles counts files/s and times {n} files per call · Percentiles use bin ceilings"
    print(title)
    print("\n".join(" | ".join(row) for row in [header, *rows]))
    print(note)
    cells = "".join("<tr>" + "".join(f"<td>{escape(v)}</td>" for v in row) + "</tr>" for row in [header, *rows])
    return f"""<!DOCTYPE html><meta charset="utf-8"><title>{title}</title>
<style>body{{margin:36px;background:#0d1d2b;color:#ebf5ff;font:16px system-ui}}
main{{max-width:940px}}h2{{font-weight:500}}table{{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}}
td{{text-align:right;padding:12px;border-bottom:1px solid #36536c}}td:first-child{{text-align:left}}
tr:first-child{{color:#90e6cf;background:#163145}}p{{color:#b2c7da;font-size:14px}}</style>
<main><h2>{title}</h2><table>{cells}</table><p>{note}</p></main>"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--workers", type=int, default=32)
    args = parser.parse_args()
    records = [json.loads(line) for f in args.root.rglob("results.jsonl") for line in f.read_text().splitlines()]
    output = summarize(records, args.workers)
    (args.root / "summary.json").write_text(json.dumps(output, indent=2) + "\n")
    (args.root / "summary.html").write_text(report(output, args.workers == 1))
