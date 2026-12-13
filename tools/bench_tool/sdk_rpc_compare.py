"""Run alternating builds against one disposable live cluster and preserve each completed or failed sample."""
import argparse
import csv
from pathlib import Path
import os
import subprocess
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--coordinator", required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--prefix", required=True, help="unique Blob name prefix on a disposable cluster")
    parser.add_argument("--mixed-only", action="store_true", help="only run mixed asynchronous writes and concurrent reads")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    args.output.mkdir(parents=True, exist_ok=False)
    failures = 0
    with (args.output / "runs.csv").open("w") as log:
        manifest = csv.writer(log)
        manifest.writerow(["round", "build", "workload", "exit", "seconds"])
        for round_id in range(args.rounds):
            variants = [("old", args.baseline.resolve()), ("new", args.candidate.resolve())]
            if round_id % 2:
                variants.reverse()
            for tag, build in variants:
                env = dict(os.environ, LD_LIBRARY_PATH=str(build) + ":" + os.environ.get("LD_LIBRARY_PATH", ""))
                jobs = [("disk1", "sdk_disk_read_bench", [args.prefix + "-hot", "1"]),
                        ("append", "blob_append_bench", [f"{args.prefix}-write-{round_id}-{tag}"])]
                if tag == "new":
                    jobs.append(("disk2", "sdk_disk_read_bench", [args.prefix + "-hot", "2"]))
                for layout in ("replica3", "aw8+3", "uaw8+3"):
                    jobs.append((layout, "blob_read_bench", [args.prefix, "--compare", layout]))
                mixed = ("mixed", "sdk_disk_read_bench", [f"{args.prefix}-mixed-{tag}-{round_id}", "1", "--mixed"])
                jobs = [mixed] if args.mixed_only else [*jobs, mixed]
                for workload, executable, argv in jobs:
                    key = f"{round_id}-{tag}-{workload}"
                    start = time.monotonic()
                    with (args.output / (key + ".csv")).open("w") as out, (args.output / (key + ".log")).open("w") as err:
                        try:
                            result = subprocess.run([build / executable, args.coordinator, *argv], env=env, stdout=out,
                                                    stderr=err, timeout=120).returncode
                        except subprocess.TimeoutExpired:
                            result = 124
                    manifest.writerow([round_id, tag, workload, result, round(time.monotonic() - start, 3)])
                    log.flush()
                    print(key, result, flush=True)
                    failures += bool(result)
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
