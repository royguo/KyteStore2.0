"""Render comparable, timestamped SDK reports from validated cloud benchmark receipts."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from statistics import mean

from topology import NET_END, NET_START, PROFILES, labels


def percentile(bins, pct):
    rank = (sum(bins) * pct + 99) // 100
    total = 0
    for i, n in enumerate(bins):
        total += n
        if rank and total >= rank:
            return 1 << i
    return None


def summary(rows, clients, phase):
    if set(rows) != set(clients):
        raise ValueError("a rate needs every participating client")
    values = list(rows.values())
    epoch = values[0]["epoch"]
    if any((v["epoch"], v["seconds"], v["phase"], v["io_bytes"]) !=
           (epoch, phase.seconds, phase.operation, phase.io_bytes) for v in values):
        raise ValueError("cannot aggregate different workloads or client windows")
    ops = sum(x["ops"] for x in values)
    if not ops or any(x["errors"] or not x["ops"] for x in values):
        raise ValueError("cannot publish a phase with failed or zero SDK operations")
    if any(len(x["bins_us"]) != 32 or len(x["interval_ops"]) != 30 or
           sum(x["bins_us"]) != x["ops"] or sum(x["interval_ops"]) != x["ops"] for x in values):
        raise ValueError("inconsistent latency or time bins")
    bins = list(map(sum, zip(*(x["bins_us"] for x in values))))
    return dict(ops=ops, late=sum(x["late"] for x in values), gib_s=ops*phase.io_bytes/2**30/phase.seconds,
                p50=percentile(bins, 50), p99=percentile(bins, 99))


def scenario(phase):
    return "Sequential append" if phase.operation == "append" else "Random PRead"


def rate_pair(rows, keys, scale):
    return " / ".join(f"{sum(r[k] for r in rows)*scale:.2f}" for k in keys)


def stage_table(telemetry, profile):
    storage = labels(profile.storage)
    hosts = tuple(dict.fromkeys((storage[0], storage[-1])))
    if not any(telemetry[h][phase.name].get("stages") for h in hosts for phase in profile.phases):
        return ["## ChunkServer stages", "", "No CS stage samples were available from the selected storage hosts."]
    columns = [f"{scenario(phase)} {phase.io_bytes >> 10} KiB" for phase in profile.phases]
    lines = ["## ChunkServer stages", "",
             "| Sample-weighted mean (µs) | " + " | ".join(columns) + " |",
             "|---|---:|---:|---:|"]
    for key, name in (("receive", "Receive payload"), ("request_crc", "Request CRC"), ("page_work", "Page processing"),
                      ("backend_io", "SPDK submit to completion"), ("io_resume", "Resume RTC"),
                      ("response_crc", "Response CRC"), ("send", "Send response")):
        cells = []
        for phase in profile.phases:
            samples = [telemetry[h][phase.name].get("stages", {}).get(key, {}) for h in hosts]
            count = sum(s.get("samples", 0) for s in samples)
            cells.append(f"{sum(s['mean_us']*s['samples'] for s in samples if s)/count:.2f}" if count else "—")
        if any(cell != "—" for cell in cells):
            lines.append(f"| {name} | " + " | ".join(cells) + " |")
    lines += ["", f"- Physical Chunk request samples from {', '.join(hosts)}. A dash indicates no samples."]
    return lines


def render(p, result):
    workload = result["workload"]
    profile = PROFILES[workload["mode"]]
    tuning = workload["tuning"]
    started = datetime.fromisoformat(result["started"].replace("Z", "+00:00")).astimezone(timezone(timedelta(hours=8)))
    env, telemetry = result["environment"], result["telemetry"]
    clients, storage = labels(profile.load), labels(profile.storage)
    cs_memory = (f"{tuning['cs_memory_percent']}% host/cgroup memory envelope"
                 if "cs_memory_percent" in tuning else "2 GiB managed memory")
    lines = [f"# {profile.mode} benchmark · {started:%Y-%m-%d %H:%M:%S UTC+8}", "",
             f"- Revision `{p['commit']}` · {env['zone']} · `{env['image']}` · Clang/libc++.",
             f"- {profile.protection}, 64 MiB Chunks, 4 GiB Blobs. "
             f"{len(clients)} client host(s) × {workload['sdks_per_client']} SDK(s), {tuning['lanes_per_client']} lanes per host.",
             f"- {tuning['sdk_workers']} I/O workers per SDK, {tuning['connections_per_disk'] or 'automatic'} connections per SDK/disk. "
             f"SPDK AIO {tuning['aio_completion']}, depth {tuning['io_depth']} per CS, {cs_memory}. "
             f"Each SDK has {tuning.get('sdk_rpc_depth', 64)} RPC permits and {tuning.get('sdk_memory_mib', 512)} MiB.",
             f"- ext4 + {profile.image_gib} GiB SPDK AIO image per disk. PostgreSQL and WAL on tmpfs.", "",
             "| Deployment | Hosts × SKU | vCPU / GiB per host | NIC Gbit/s | Local NVMe per host |",
             "|---|---|---:|---:|---|"]
    for role in profile.roles:
        purpose = {"cs": "CS", "client": "SDK", "control": "Coordinator + MS + PG", "single": "Coordinator + MS + PG + CS + SDK"}[role.name]
        disk = f"1 × {role.local_nvme_gib} GiB" if role.local_nvme_gib else "—"
        lines.append(f"| {purpose} | {role.count} × `{role.sku}` | {role.vcpu} / {role.memory_gib} | {role.network_gbps} | {disk} |")
    lines += ["", "## SDK results", "",
              "| Operation | I/O KiB | Seconds | Calls/s | Logical GiB/s | P50 / P99 (ms) | Late calls |",
              "|---|---:|---:|---:|---:|---:|---:|"]
    stats = {}
    for phase in profile.phases:
        s = stats[phase.name] = summary(result["phases"][phase.name], clients, phase)
        lines.append(f"| {scenario(phase)} | {phase.io_bytes >> 10} | {phase.seconds} | {s['ops']/phase.seconds:,.0f} | "
                     f"{s['gib_s']:.3f} | {s['p50']/1000:.3f} / {s['p99']/1000:.3f} | {s['late']} |")
    lines += ["", "- Logical rate counts validated bytes completed inside the shared window. Late calls count towards published EOF only.",
              "- PRead verifies every byte at a random, I/O-size-aligned offset in the closed Blobs. P50/P99 are histogram upper bounds."]
    if profile.network:
        net = result["network"]
        if (set(net) != set(clients) or len({r["epoch"] for r in net.values()}) != 1 or
                any(r["seconds"] != NET_END-NET_START or r["bytes"] <= 0 for r in net.values())):
            raise ValueError("incomplete TCP calibration")
        gbps = 8*sum(r["bytes"] for r in net.values()) / ((NET_END-NET_START)*1e9)
        lines.append(f"- Client-to-CS TCP calibration: {gbps:.2f} Gbit/s. Reads use the next client host's writer lanes.")
    else:
        lines.append("- SDK and CS communicate over local TCP. NIC calibration and physical NIC load are inapplicable.")
    lines += ["", "## Resource use", "",
              "| Operation / KiB | Client RX/TX Gbit/s | CS RX/TX Gbit/s | Disk read/write GiB/s | Disk read/write kIOPS | "
              "Disk busy / queue | RTC owner / softirq % | Host CPU-s/GiB | Peak SDK / CS RSS MiB |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for phase in profile.phases:
        disks = [telemetry[h][phase.name] for h in storage]
        load = [telemetry[h][phase.name] for h in clients]
        cores = sum(role.vcpu*telemetry[h][phase.name]["cpu_busy_pct"]/100 for role in profile.roles for h in labels(role))
        owners = [r["rtc_owner"] for r in disks if r.get("rtc_owner")]
        owner = " / ".join(f"{mean(r[k] for r in owners):.1f}" for k in ("thread_pct", "softirq_pct")) if owners else "—"
        def peak(rows, name):
            values = [r["rss_peak_mib"][name] for r in rows if name in r.get("rss_peak_mib", {})]
            return str(max(values)) if values else "—"
        lines.append(f"| {scenario(phase)} / {phase.io_bytes >> 10} | "
                     f"{rate_pair(load, ('rx', 'tx'), 8e-9) if profile.network else '—'} | "
                     f"{rate_pair(disks, ('rx', 'tx'), 8e-9) if profile.network else '—'} | "
                     f"{rate_pair(disks, ('read_bytes', 'write_bytes'), 2**-30)} | {rate_pair(disks, ('reads', 'writes'), .001)} | "
                     f"{mean(r['io_busy_pct'] for r in disks):.1f}% / {mean(r['avg_queue'] for r in disks):.2f} | "
                     f"{owner} | {cores/stats[phase.name]['gib_s']:.2f} | {peak(load, 'mini_cluster_bench')} / {peak(disks, 'kytestore_chunkserver')} |")
    lines += ["", "- Disk rates sum local data disks. Busy and queue are averages per disk. RTC columns average owner-thread CPU and softirq time on its pinned core. CPU counts each physical host once.",
              "- Peak RSS is the highest sampled process RSS on any participating host in the window.", ""]
    lines += stage_table(telemetry, profile)
    return started.strftime("%Y-%m-%d-%H%M%S-CST.md"), "\n".join(lines) + "\n"


def write(directory, p, result):
    if result.get("status") != "complete" or (PROFILES[p["layout"]["mode"]].network and not result.get("network")):
        return None
    name, body = render(p, result)
    path = Path(directory) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    return path


def compare(baseline, current):
    for key in ("workload", "environment"):
        if not baseline.get(key) or baseline[key] != current.get(key):
            raise ValueError("different or missing benchmark " + key)
    if any(r.get("status") != "complete" for r in (baseline, current)):
        raise ValueError("compare two successfully verified complete rounds")
    profile = PROFILES[current["workload"]["mode"]]
    if baseline["workload"].get("phases") != [vars(p) for p in profile.phases]:
        raise ValueError("receipt uses a different workload schedule")
    lines = ["| Phase | Baseline GiB/s | Current GiB/s | Change | P99 before / after (µs) |", "|---|---:|---:|---:|---:|"]
    for phase in profile.phases:
        a, b = (summary(r["phases"][phase.name], labels(profile.load), phase) for r in (baseline, current))
        lines.append(f"| {scenario(phase)} {phase.io_bytes >> 10} KiB | {a['gib_s']:.3f} | {b['gib_s']:.3f} | "
                     f"{100*(b['gib_s']/a['gib_s']-1):+.2f}% | {a['p99']} / {b['p99']} |")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compare two complete, matching benchmark receipts.")
    parser.add_argument("baseline", type=Path)
    parser.add_argument("current", type=Path)
    args = parser.parse_args()
    print(compare(json.loads(args.baseline.read_text()), json.loads(args.current.read_text())))
