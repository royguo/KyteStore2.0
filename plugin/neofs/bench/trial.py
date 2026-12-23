"""Local plan by default. The two explicit client actions require an existing lab cluster."""
import argparse
import ipaddress
import json
import os
import re
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

from trial_report import validate
from trial_metrics import snapshot

PROFILE = Path(__file__).with_suffix(".json")


def plan(profile):
    clients = profile["client_hosts"]
    workers = profile["processes"]
    sdk = profile["sdk"]
    slot = profile["slot_seconds"]
    phases = profile["phases"]
    measurement = profile["measure_seconds"]
    jobs = phases[0]["jobs"]
    for key in ("READ_WORKERS", "WRITE_WORKERS", "BATCH_PARALLELISM"):
        value = sdk.get(key, 0)
        maximum = 16 if key == "BATCH_PARALLELISM" else 32
        if type(value) is not int or not 0 <= value <= maximum:
            raise ValueError(f"{key} must be 0 (automatic) or 1..{maximum}")
    auto_depth = sdk.get("AUTO_DEPTH", 0)
    if type(auto_depth) is not int or auto_depth not in (0, 1):
        raise ValueError("AUTO_DEPTH must be 0 or 1")
    io_bytes = sdk.get("IO_BYTES", 4096)
    if type(io_bytes) is not int or io_bytes not in (4096, 65536):
        raise ValueError("IO_BYTES must be 4096 or 65536")
    async_writes = str(sdk.get("ASYNC_WRITES", 0))
    # The NM shard count is fixed at format time. A single CS disk can
    # serve data from many metadata shards on both short and full trials.
    geometry = (profile["storage_hosts"], profile["disks_per_host"], profile["shards"])
    if (async_writes not in ("0", "1") or type(slot) is not int or type(measurement) is not int or
            not 0 < measurement < slot <= 180 or
            [p["phase"] for p in phases] != ["randread", "seqread", "randwrite", "seqwrite", "ingest"] or
            not 1 <= clients <= 64 or not 1 <= workers <= 64 or profile["file_mib"] != 2048 or
            any(type(n) is not int or n < 1 for n in geometry) or profile["shards"] > 65535 or
            f'--shards={profile["shards"]}' not in profile["format"] or
            workers * sdk["SDK_CPUS"] > profile["vcpu"] or
            workers * sdk["SDK_MEMORY_MIB"] > profile["memory_mib"]):
        raise ValueError("invalid timing, topology or CPU/memory plan")
    out = []
    for i, p in enumerate(phases):
        phase = p["phase"]
        # Only blocking writes consume a synchronous admission slot per request.
        queued = phase == "randread" or (phase == "randwrite" and async_writes == "1")
        limit = 4096 if queued else min(32, max(16, sdk["SDK_CPUS"] * 8))
        max_depth = limit if phase == "randread" else (512 if queued else 64)
        if (not 1 <= p["depth"] <= max_depth or not 1 <= p["jobs"] <= 32 or p["depth"] * p["jobs"] > limit or
                (phase != "ingest" and p["jobs"] != jobs) or (not phase.startswith("rand") and p["depth"] != 1)
                or not 1 <= p.get("batch", 1) <= 4096):
            raise ValueError(f"invalid SDK admission for {phase}")
        out.append({**p, "offset_s": i * slot, "seconds": measurement,
                    "outstanding_per_host": workers * p["jobs"] * p["depth"]})
    return dict(random_io_bytes=io_bytes, seed_gib=clients * workers * jobs * profile["file_mib"] // 1024,
                processes=workers * clients, seconds=len(out) * slot, windows=out)


def launch(args, profile, phase, epoch):
    name = phase["phase"]
    root = args.report / f"client-{args.client}" / name
    root.mkdir(parents=True, exist_ok=False)
    environment = {**os.environ, **{"NEOFS_BENCH_" + k: str(v) for k, v in profile["sdk"].items()},
                   "NEOFS_BENCH_SDK_IP": str(args.ip), "NEOFS_BENCH_SHARDS": str(profile["shards"]),
                   "NEOFS_DIRECT_TRACE_EVERY": str(profile["trace_every"])}
    # One observer per run. NM counters are shared across all SDKs.
    observe = environment.pop("NEOFS_BENCH_NM_STATS", "0")
    group = []
    # A failed worker invalidates the whole window. Always reap its siblings.
    with ExitStack() as stack:
        def reap():
            for _, proc in group:
                if proc.poll() is None:
                    proc.kill()
            for _, proc in group:
                proc.wait()
        stack.callback(reap)
        for worker in range(profile["processes"]):
            environment["NEOFS_BENCH_NM_STATS"] = observe if worker == 0 and args.client == 0 else "0"
            path = f"/trial-{args.run}-{args.client}-{worker}" + ("-small" if name == "ingest" else "")
            stdout = root / f"{worker}.out"
            log = root / f"{worker}.log"
            cmd = [args.binary, args.coordinator, path, name, str(phase["jobs"]), str(phase["depth"]),
                   str(profile["file_mib"]), str(phase["seconds"]), str(phase.get("batch", 1)), str(epoch)]
            with stdout.open("w") as out, log.open("w") as err:
                group.append((stdout, subprocess.Popen(cmd, stdout=out, stderr=err, env=environment)))
        deadline = epoch / 1000 + profile["slot_seconds"] if epoch else time.time() + 600
        stream = stack.enter_context((root / "host.jsonl").open("w"))
        last = 0
        while any(p.poll() is None for _, p in group):
            if any(p.poll() not in (0, None) for _, p in group) or time.time() > deadline:
                raise RuntimeError(f"failed or late {name}, inspect {root}")
            if time.monotonic() - last >= 1:
                last = time.monotonic()
                sample = snapshot({str(i): p.pid for i, (_, p) in enumerate(group)})
                print(json.dumps(sample, separators=(",", ":")), file=stream, flush=True)
            time.sleep(.1)
        rows = []
        for worker, (output, p) in enumerate(group):
            if p.returncode:
                raise RuntimeError(f"failed {output}")
            lines = [line for line in output.read_text().splitlines() if line.startswith('{"phase":')]
            if len(lines) != 1:
                raise ValueError(f"incomplete output in {output}")
            row = json.loads(lines[0])
            if (row["phase"] != name or row["jobs"] != phase["jobs"] or row["depth"] != phase["depth"] or
                    (epoch and (abs(row["start_ms"] - epoch) > 250 or
                                row["elapsed_us"] < phase["seconds"] * 1_000_000))):
                raise ValueError(f"invalid window in {output}")
            row.update(client=args.client, worker=worker, run=args.run)
            validate(row)
            rows.append(json.dumps(row, separators=(",", ":")))
        (root / "results.jsonl").write_text("\n".join(rows) + "\n")
        print(f"verified {name}, client {args.client}, {len(rows)} processes", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "prepare", "measure"), nargs="?", default="plan")
    parser.add_argument("--profile", type=Path, default=PROFILE)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--coordinator")
    parser.add_argument("--ip", type=ipaddress.IPv4Address)
    parser.add_argument("--run")
    parser.add_argument("--client", type=int)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--start-ms", type=int, help="UTC epoch of the first measured window, common to every host")
    args = parser.parse_args()
    profile = json.loads(args.profile.read_text())
    resolved = plan(profile)
    if args.action == "plan":
        print(json.dumps(resolved, indent=2))
        return
    if (args.client not in range(profile["client_hosts"]) or not args.ip or not args.coordinator or
            not args.report or not args.binary or not re.fullmatch("[A-Za-z0-9-]{1,40}", args.run or "")):
        parser.error("specify client, IP, coordinator, binary, report and a unique run identifier")
    if args.action == "prepare":
        launch(args, profile, dict(phase="seed", jobs=profile["phases"][0]["jobs"], depth=1, seconds=1), 0)
    else:
        if not args.start_ms or not 10_000 <= args.start_ms - time.time() * 1000 <= 180_000:
            parser.error("schedule one common start 10 to 180 seconds ahead, after every seed completes")
        for phase in resolved["windows"]:
            launch(args, profile, phase, args.start_ms + 1000 * phase["offset_s"])


if __name__ == "__main__":
    main()
