#!/usr/bin/env python3
"""Seeded chaos runner; retains all evidence and returns nonzero on any invariant failure."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
import traceback


def run_module(args):
    build = args.build_dir.resolve(strict=True)
    if "KYTE_ENABLE_FAULT_INJECTION:BOOL=ON" not in (build / "CMakeCache.txt").read_text():
        raise ValueError("module chaos requires KYTE_ENABLE_FAULT_INJECTION=ON")
    meta = args.suite == "metaserver"
    binary = build / (args.suite + "_chaos_driver")
    manifest = {"suite": args.suite, "backend": "transactional memory store and mock Coordinator/CS" if meta else "SDK and scripted wire peers",
                "seed": args.seed, "trials_per_round": args.trials,
                "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(), "runs": []}
    manifest["passed"] = False
    if not meta:
        manifest["library_sha256"] = {name: hashlib.sha256((build / name).read_bytes()).hexdigest()
                                      for name in ("libkytestore_sdk.so", "libkytestore_client.so")}
    if meta:
        manifest["fault_ppm"] = args.fault_ppm
    args.output.mkdir(parents=True, exist_ok=False)
    evidence = args.output / "manifest.json"
    for n in range(args.rounds):
        seed = args.seed + n
        row = {"seed": seed, "exit": 1}
        manifest["runs"].append(row)
        start = time.monotonic()
        try:
            with (args.output / f"round-{n}.log").open("w") as log:
                command = [str(binary), str(seed), str(args.trials)]
                if meta:
                    command.append(str(args.fault_ppm))
                result = subprocess.run(command,
                                        stdout=subprocess.PIPE, stderr=log, text=True,
                                        timeout=max(60, args.trials * 4))
            if result.returncode:
                raise RuntimeError(f"{args.suite} chaos exited with {result.returncode}")
            row.update(json.loads(result.stdout), exit=0)
        except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
            row["error"] = str(error)
            print(f"FAIL seed={seed}, see {args.output}/round-{n}.log", file=sys.stderr)
        finally:
            row["seconds"] = round(time.monotonic() - start, 3)
            evidence.write_text(json.dumps(manifest, indent=2) + "\n")
        if row["exit"]:
            return 1
        print(f"PASS seed={seed} trials={row['trials']}", flush=True)
    runs = manifest["runs"]
    manifest["site_hits"] = {site: sum(run["sites"][site]["hits"] for run in runs) for site in runs[0]["sites"]}
    uncovered = [site for site, hits in manifest["site_hits"].items() if not hits]
    if args.require_fault_coverage and (uncovered or not manifest["site_hits"]):
        manifest["coverage_error"] = uncovered or ["fault registry is empty"]
        evidence.write_text(json.dumps(manifest, indent=2) + "\n")
        print(f"FAIL missing injected faults: {manifest['coverage_error']}", file=sys.stderr)
        return 1
    manifest["passed"] = True
    evidence.write_text(json.dumps(manifest, indent=2) + "\n")
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__)
    suites = p.add_subparsers(dest="suite", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--build-dir", type=Path, required=True)
    common.add_argument("--output", type=Path, required=True)
    common.add_argument("--seed", type=int, default=17001)
    common.add_argument("--trials", type=int, default=20)
    common.add_argument("--rounds", type=int, default=3)
    for suite in ("sdk", "metaserver"):
        module = suites.add_parser(suite, parents=[common])
        module.add_argument("--require-fault-coverage", action="store_true", help="require every module fault site to fire")
        if suite == "metaserver":
            module.add_argument("--fault-ppm", type=int, default=50000, help="fault probability per call, in millionths")
    for suite in ("coordinator", "cluster"):
        suites.add_parser(suite, help=f"run {suite} --help for process and database options")
    chunk = suites.add_parser("chunkserver", parents=[common])
    chunk.add_argument("--backend", choices=("spdk-aio", "file"), default="spdk-aio")
    chunk.add_argument("--data-dir", type=Path, help="existing scratch directory for exclusive AIO images")
    group = chunk.add_mutually_exclusive_group()
    group.add_argument("--smoke-only", action="store_true", help="bounded SPDK AIO fault, crash and page-repair checks")
    group.add_argument("--replica-faults-only", action="store_true",
                       help="run the SPDK AIO repair, publication and reclamation fault matrix only")
    group.add_argument("--scrub-only", action="store_true",
                       help="exercise automatic repair past 300 seconds and foreground pressure on production SPDK AIO")
    group.add_argument("--create-scale", type=int, nargs=4, metavar=("BLOBS", "CONNECTIONS", "IO_DEPTH", "OPEN_HANDLES"),
                       help="run only the concurrent Create and crash/reopen test on kytestore_chunkserver")
    a = p.parse_args()
    if a.seed < 0 or a.seed + a.rounds > 2**64 or not 0 < a.trials <= 100000 or not 0 < a.rounds <= 1000:
        p.error("invalid seed/trials/rounds")
    if a.suite in ("metaserver", "sdk"):
        if a.suite == "metaserver" and not 0 <= a.fault_ppm <= 300000:
            p.error("MetaServer --fault-ppm must be in [0, 300000]")
        return run_module(a)
    if (a.replica_faults_only or a.scrub_only or a.smoke_only) and a.backend != "spdk-aio":
        p.error("smoke, replica and scrub scenarios require --backend spdk-aio")
    build = a.build_dir.resolve(strict=True)
    config = (build / "CMakeCache.txt").read_text()
    if a.create_scale:
        blobs, connections, depth, handles = a.create_scale
        if (a.backend != "spdk-aio" or blobs < 3 or not 2 <= connections <= min(blobs, 65532)
                or not 2 <= depth <= 256 or not 2 <= handles <= 131072):
            p.error("create-scale needs SPDK AIO, at least 3 blobs, 2..min(blobs, 65532) connections, "
                    "2..256 IO depth and 2..131072 open handles")
    elif not a.scrub_only and "KYTE_ENABLE_FAULT_INJECTION:BOOL=ON" not in config:
        p.error("chaos requires a dedicated KYTE_ENABLE_FAULT_INJECTION=ON build")
    if a.backend == "spdk-aio":
        if "KYTE_ENABLE_SPDK:BOOL=ON" not in config:
            p.error("AIO chaos requires KYTE_ENABLE_SPDK=ON")
        if a.data_dir is None or not a.data_dir.is_dir():
            p.error("AIO chaos requires --data-dir pointing to an existing scratch directory")
        from aio import replica_probe, run
        binary = build / ("kytestore_chunkserver" if a.create_scale or a.scrub_only else "chunkserver_chaos")
        manifest = {"backend": "spdk-aio", "seed": a.seed, "trials": a.trials, "rounds": [], "command": sys.argv,
                    "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                    "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest()}
        if a.create_scale:
            manifest["create_scale"] = dict(blobs=blobs, connections=connections, io_depth=depth, open_handles=handles)
        else:
            manifest["scope"] = ("smoke" if a.smoke_only else "scrub" if a.scrub_only else
                                 "replica" if a.replica_faults_only else "full")
            manifest["client_sha256"] = {name: hashlib.sha256((build/name).read_bytes()).hexdigest()
                                         for name in (replica_probe(build).name, "kytestore_chunkserver", "libkytestore_client.so")}
            fixtures = ("chaos/run.py", "chaos/aio.py", "chaos/append_decision.py", "chaos/crash.py",
                        "chaos/rpc_trace.py", "chaos/recovery_receipts.py", "chaos/replica_faults.py", "chaos/replica_lifecycle.py", "chaos/target_binding.py",
                        "../tools/bench_tool/replica_repair.py", "chaos/chunk_client.py")
            tests = Path(__file__).resolve().parents[1]
            manifest["fixture_sha256"] = {name: hashlib.sha256((tests/name).read_bytes()).hexdigest() for name in fixtures}
        a.output.mkdir(parents=True, exist_ok=False)
        failed = False
        try:
            for n in range(a.rounds):
                output = a.output.resolve() / f"round-{n}"
                output.mkdir()
                started = time.monotonic()
                row = {"seed": a.seed+n, "exit": 1}
                manifest["rounds"].append(row)
                try:
                    result = run(binary, output, a.data_dir.resolve(), a.seed+n, a.trials,
                                 create_scale=a.create_scale, replica_only=a.replica_faults_only, scrub_only=a.scrub_only,
                                 smoke_only=a.smoke_only)
                except Exception as error:
                    row["error"] = str(error)
                    traceback.print_exc()
                    result = 1
                row.update(exit=result, seconds=round(time.monotonic()-started, 3))
                (a.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
                if result != 0:
                    failed = True
                    break
        finally:
            manifest["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            (a.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        return int(failed)
    binary = build / "chunkserver_chaos"
    a.output.mkdir(parents=True, exist_ok=False)
    output = a.output.resolve()
    manifest = {"suite": a.suite, "seed": a.seed, "trials": a.trials, "rounds": a.rounds,
                "backend": "Photon native AIO files", "schema": 1,
                "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(), "runs": []}
    try:
        for n in range(a.rounds):
            disk = output / f"round-{n}"; disk.mkdir()
            command = [str(binary), str(a.seed + n), str(a.trials), str(disk)]
            with (output / f"round-{n}.log").open("w") as log:
                result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=max(60, a.trials * 2))
            manifest["runs"].append({"seed": a.seed + n, "command": command, "exit": result.returncode})
            if result.returncode:
                raise RuntimeError(f"chaos failed: round {n}; artifacts retained at {output}")
            print(f"PASS seed={a.seed + n} trials={a.trials}", flush=True)
        manifest["status"] = "passed"
    finally:
        (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return 0

if __name__ == "__main__":
    if sys.argv[1:2] == ["cluster"]:
        del sys.argv[1]
        from cluster_chaos import main as cluster_main
        raise SystemExit(cluster_main())
    if sys.argv[1:2] == ["coordinator"]:
        del sys.argv[1]
        from coordinator_chaos import main as coordinator_main
        raise SystemExit(coordinator_main())
    raise SystemExit(main())
