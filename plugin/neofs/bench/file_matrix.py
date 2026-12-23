#!/usr/bin/env python3
"""Run a multi-file matrix against an explicitly selected, disposable lab filesystem."""

import argparse
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from statistics import median

FILE_MIB = 256
BLOCKS = (4096, 65536)
CASES = ("append", "sequential", "random", "overwrite")
ENGINES = ("neofs", "kytestore")


def require(test, reason):
    if not test:
        raise ValueError(reason)


def percentile(hist, percent):
    require(sum(hist) > 0 and 0 < percent <= 100, "empty histogram or invalid percentile")
    n = math.ceil(sum(hist) * percent / 100)
    for i, count in enumerate(hist):
        n -= count
        if n <= 0:
            return i if i < 32 else ((17 + i % 16) << (i // 16 - 1)) - 1
    raise ValueError("empty histogram")


def validate(p):
    engine, mode = p["engine"], p["mode"]
    require(engine in ENGINES and mode in (*CASES, "verify", "seed"), "invalid case")
    require(engine != "kytestore" or mode not in ("overwrite", "verify"), "Blob has no random overwrite")
    require(re.fullmatch(r"[a-zA-Z0-9_-]{1,48}", p["dataset"]), "private dataset name required")
    require(p["block"] in BLOCKS and 0 < p["mib"] <= FILE_MIB, "invalid IO or file size")
    n, clients, depth = p["files"], p["clients"], p["depth"]
    require(1 <= clients <= 32 and 1 <= n <= 256 and n % clients == 0, "uneven process split")
    jobs = n // clients
    require(0 < jobs <= 64 and 0 < depth <= 128 and jobs * depth <= 4096, "queue capacity")
    require(0 < p["seconds"] <= 120 and 0 < p["cores"] <= 256, "time or CPU budget")
    require(p["replicas"] == 3 or (engine == "kytestore" and p["replicas"] == 1), "replicas")
    pack = p.get("pack", 1)
    require(1 <= pack <= 32 and depth % pack == 0, "batch does not divide depth")
    require(pack == 1 or (engine == "kytestore" and mode in ("random", "sequential")), "invalid packing")
    require(p["mib"] * 1048576 % (p["block"] * pack) == 0, "partial last batch")


def command(p, binary, co, ip, index, epoch):
    validate(p)
    mode, engine, b = p["mode"], p["engine"], p["block"]
    jobs = p["files"] // p["clients"]
    require(0 <= index < p["clients"], "invalid client")
    blocks = (p["mib"] << 20) // b
    depth = p["depth"]
    name = f'trial-{p["dataset"]}-p{index}'
    settings = dict(SDK_CPUS=p["cores"], SDK_MEMORY_MIB=p["cores"] * 2048, SDK_IP=ip, IO_BYTES=b,
                    RANDOM_SEED=7289 + index * jobs, READ_WORKERS=p.get("workers", 0), NM_STATS=0,
                    WRITE_WORKERS=p.get("write_workers", 0), IO_THREADS=p.get("io_threads", 0),
                    INFLIGHT=p.get("rpcs", 0), ASYNC_WRITES=1, AUTO_DEPTH=0, EXTENT_CACHE=1,
                    DISK_CONNECTIONS=p.get("connections", 0), STAMP_WRITES=1, VERIFY_ALL=int(mode == "verify"),
                    WRITES_PER_FILE=blocks, AFTER_WRITES=blocks if mode == "verify" else 0,
                    READS_PER_FILE=blocks if mode == "verify" else 0)
    env = {k: v for k, v in os.environ.items() if not k.startswith("NEOFS_BENCH_")}
    env.update({"NEOFS_BENCH_" + k: str(v) for k, v in settings.items()})
    if engine == "kytestore":
        phase = {"append": "file-append", "random": "file-random", "sequential": "file-read",
                 "seed": "file-seed"}[mode]
        args = [binary / "neofs_blob_read_trial", co, name, jobs * p["mib"], p["seconds"], b,
                jobs * depth, p.get("pack", 1), 0, jobs, jobs, p["replicas"], phase, epoch]
    else:
        phase = {"append": "file-append", "random": "randread", "sequential": "file-read",
                 "overwrite": "randwrite", "verify": "randread", "seed": "seed"}[mode]
        args = [binary / "neofs_trial", co, "/" + name, phase, jobs, depth, p["mib"], p["seconds"], 1, epoch]
    return list(map(str, args)), env


def combine(p, rows):
    validate(p)
    require(len(rows) == p["clients"], "missing process")
    if p["mode"] == "seed":
        return dict(case=p, results=rows)
    n = p["files"] // p["clients"]
    expected = (p["mib"] << 20) * n // p["block"]
    for r in rows:
        require(r["io_bytes"] == p["block"] and r["ops"] > 0 and r["elapsed_us"] > 0, "bad measurement")
        require(not any(r.get(k) for k in ("direct_errors", "write_rejected", "queue_rejected")), "SDK errors")
        require(len(r["hist"]) == 512 and min(r["hist"]) >= 0
                and sum(r["hist"]) * p.get("pack", 1) == r["ops"], "bad histogram")
        calls = r.get("calls", r.get("requests"))
        if calls is not None:
            require(calls == sum(r["hist"]), "incomplete callbacks")
        if "bytes" in r:
            require(r["bytes"] == r["ops"] * p["block"], "short IO")
        if p["mode"] != "random":
            require(r["ops"] == expected, "incomplete file pass")
        else:
            require(r["elapsed_us"] >= p["seconds"] * 1_000_000, "short random window")
        if p["mode"] == "verify":
            require(r["full_readback"] and r["ordered_stamps"], "missing verification")
        if p["engine"] == "neofs" and p["mode"] in ("append", "overwrite"):
            require(r["async_writes"] == expected, "missing write")
        if p["mode"] in ("overwrite", "verify"):
            require(r["ordered_stamps"], "unversioned trace")
    # Include stragglers and final barriers. Never add independent peak rates.
    starts = [r["start_ms"] * 1000 for r in rows]
    skew = max(starts) - min(starts)
    require(skew <= 100000, "start skew above 100 ms")
    elapsed = max(t + r["elapsed_us"] for t, r in zip(starts, rows)) - min(starts)
    ops = sum(r["ops"] for r in rows)
    hist = list(map(sum, zip(*(r["hist"] for r in rows))))
    return dict(case=p, ops=ops, bytes=ops * p["block"], elapsed_us=elapsed, skew_us=skew,
                start_ms=min(starts) // 1000, iops=round(ops * 1e6 / elapsed),
                mib_s=round((ops * p["block"] / 1048576) * 1e6 / elapsed, 3),
                cpu_cores=round(sum(r["client_cpu_us"] for r in rows) / elapsed, 3),
                p50_us=percentile(hist, 50), p99_us=percentile(hist, 99), results=rows)


def run(p, binary, co, ip, output):
    validate(p)
    output.mkdir(parents=True, exist_ok=False)
    (output / "plan.json").write_text(json.dumps(p, indent=2))
    epoch = 0
    if p["clients"] > 1 and p["mode"] != "seed":
        epoch = int(time.time() * 1000) + 1600 + 70 * (p["files"] // p["clients"])

    def job(i):
        args, env = command(p, binary, co, ip, i, epoch)
        with (output / f"client-{i}.log").open("w") as log:
            proc = subprocess.run(args, env=env, timeout=420, stdout=subprocess.PIPE, stderr=log, text=True)
        if proc.returncode:
            raise RuntimeError(f'{p["mode"]} failed in client {i}. See {log.name}')
        row = json.loads(proc.stdout.strip().splitlines()[-1])
        (output / f"client-{i}.json").write_text(json.dumps(row))
        return row

    with ThreadPoolExecutor(p["clients"]) as pool:
        result = combine(p, list(pool.map(job, range(p["clients"]))))
    (output / "result.json").write_text(json.dumps(result))
    return result


# Per-file queue depth, ranges per call, connections per disk (zero uses SDK sizing).
# Each range is one IO. The two batched KyteStore cases time the complete call.
PROFILES = {
    ("neofs", 4096): {"append": (32, 1, 0), "sequential": (16, 1, 0), "random": (64, 1, 12),
                      "overwrite": (32, 1, 0), "verify": (16, 1, 0)},
    ("kytestore", 4096): {"append": (32, 1, 0), "sequential": (32, 4, 0), "random": (48, 8, 0)},
    ("neofs", 65536): {"append": (8, 1, 0), "sequential": (2, 1, 6), "random": (4, 1, 12),
                       "overwrite": (8, 1, 0), "verify": (2, 1, 0)},
    ("kytestore", 65536): {"append": (8, 1, 0), "sequential": (2, 1, 6), "random": (1, 1, 6)},
}


def cpu_selection(allowed, count):
    """Spread the shared client CPU mask across physical cores before using SMT siblings."""
    require(len(allowed) >= count > 0, "not enough allowed client CPUs")
    groups = {}
    for cpu in sorted(allowed):
        siblings = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        key = siblings.read_text().strip() if siblings.exists() else str(cpu)
        groups.setdefault(key, []).append(cpu)
    # Containers can expose incomplete sibling groups.
    return [cpu for _, cpu in sorted((i, cpu) for group in groups.values()
                                     for i, cpu in enumerate(group))][:count]


def matrix(files, clients, cores, seconds, prefix, rounds, engines=ENGINES):
    for r in range(rounds):
        for b in BLOCKS:
            for e in (engines if r % 2 == 0 else reversed(engines)):
                dataset = f"{prefix}-{e}-{b}-r{r + 1}"
                for mode in (*CASES, "verify"):
                    if e == "kytestore" and mode in ("overwrite", "verify"):
                        continue
                    depth, pack, connections = PROFILES[e, b][mode]
                    p = dict(engine=e, mode=mode, files=files, clients=clients, cores=cores, seconds=seconds,
                             mib=FILE_MIB, block=b, depth=depth, replicas=3, dataset=dataset,
                             pack=pack, connections=connections)
                    validate(p)
                    yield p


def summarize(rows, rounds):
    """Give each complete round equal weight, including its slowest process."""
    groups = {}
    verified = set()
    for row in rows:
        p = row["case"]
        if p["mode"] == "verify":
            verified.add(p["dataset"])
        else:
            key = (p["engine"], p["block"], p["mode"])
            groups.setdefault(key, []).append(row)
    required = {(e, b, mode) for (e, b), profile in PROFILES.items()
                for mode in profile if mode != "verify"}
    require(set(groups) == required, "missing workload")
    summary = []
    for (engine, block, mode), samples in groups.items():
        names = {r["case"]["dataset"] for r in samples}
        require(len(samples) == len(names) == rounds, "missing or repeated round")
        if engine == "neofs":
            require(names <= verified, "unverified dataset")
        rates = [r["iops"] for r in samples]
        summary.append(dict(engine=engine, block=block, mode=mode, rounds=rounds,
                            iops=median(rates), min_iops=min(rates), max_iops=max(rates),
                            mib_s=median(r["mib_s"] for r in samples),
                            p99_us=median(r["p99_us"] for r in samples)))
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--coordinator", required=True)
    parser.add_argument("--ip", required=True)
    parser.add_argument("--bin", type=Path, required=True, help="NeoFS benchmark build directory")
    parser.add_argument("--output", type=Path, required=True, help="New directory for raw logs")
    parser.add_argument("--files", type=int, default=48)
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--cores", type=int, default=8, help="Per SDK process")
    parser.add_argument("--seconds", type=int, default=10, help="Random read duration per round")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--run", required=True, help="Unique lab dataset prefix, up to 20 letters or digits")
    parser.add_argument("--plan", action="store_true")
    args = parser.parse_args()
    require(re.fullmatch("[a-zA-Z0-9]{1,20}", args.run) and 1 <= args.rounds <= 10, "run or rounds")
    plans = list(matrix(args.files, args.clients, args.cores, args.seconds, args.run, args.rounds))
    if args.plan:
        print(json.dumps(plans, indent=2))
        return
    mask = cpu_selection(os.sched_getaffinity(0), args.clients * args.cores)
    os.sched_setaffinity(0, mask)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "cpus.json").write_text(json.dumps(mask))
    rows = []
    for p in plans:
        path = args.output / (p["dataset"] + "-" + p["mode"])
        result = run(p, args.bin.resolve(), args.coordinator, args.ip, path)
        rows.append({k: v for k, v in result.items() if k != "results"})
        print(json.dumps(rows[-1]), flush=True)
    summary = summarize(rows, args.rounds)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
