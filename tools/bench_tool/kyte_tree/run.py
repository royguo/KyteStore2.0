#!/usr/bin/env python3
"""Run the NeoFS metadata workloads on an existing, writable local filesystem."""

import argparse
import csv
import json
from pathlib import Path
from statistics import median
import subprocess


# Each trial opens its own temporary subdirectory on the requested mount.
# Keep the offset sequence fixed so repeated tests cover the same extent splits.
CASES = {
    "random": [],
    "sequential": ["--workload=sequential"],
    "hot_16m": ["--window-blocks=4096"],
    "names": ["--workload=names", "--operations=65536"],
    "batch_64": ["--batch-blocks=64"],
    "cache16": ["--memory-bytes=16777216"],
    "pressure": ["--memory-bytes=1048576", "--operations=32768", "--max-segments=8", "--cpus=1"],
}
# Compare batching and WAL length independently before combining them.
# The long case crosses multiple checkpoints even at the larger threshold.
THROUGHPUT = {
    "random": [],
    "random_wal32": ["--checkpoint-bytes=33554432"],
    "random_batch4096": ["--batch-blocks=4096"],
    "random_bulk": ["--batch-blocks=4096", "--checkpoint-bytes=33554432"],
    "random_sustained": ["--batch-blocks=4096", "--checkpoint-bytes=33554432", "--operations=1048576"],
    "random_flush4m": [
        "--batch-blocks=4096", "--checkpoint-bytes=33554432", "--operations=1048576", "--flush-bytes=4194304",
    ],
    "sequential_bulk": ["--workload=sequential", "--batch-blocks=2048"],
    "names_bulk": ["--workload=names", "--operations=65536", "--batch-blocks=2048"],
}
FIELDS = [
    "ops_per_s", "batch_p50_us", "batch_p99_us", "batch_max_us", "final_checkpoint_us",
    "bytes_per_op", "wal_suffix_bytes", "page_bytes", "base_reads", "delta_reads", "checkpoints",
]


def trial(binary, directory, output, case, settings, repeat):
    name = f"{case}-{repeat}"
    args = [binary, f"--directory={directory}", *settings]
    config = subprocess.check_output([*args, "--dump-config=json"], text=True)
    (output / f"{case}.config.json").write_text(config)
    with (output / f"{name}.jsonl").open("w") as data, (output / f"{name}.log").open("w") as log:
        subprocess.run(args, stdout=data, stderr=log, check=True)
    rows = [json.loads(line) for line in (output / f"{name}.jsonl").read_text().splitlines()]
    if not rows or rows[-1]["phase"] != "verified" or rows[-1]["verified"] <= 0:
        raise RuntimeError(f"Incomplete verification for {name}")
    for row in rows[:-1]:
        if row["phase"] == "window":
            continue
        size = sum(row[k] for k in ("wal_bytes", "wal_suffix_bytes", "page_bytes", "manifest_bytes"))
        row["bytes_per_op"] = round(size / row["operations"], 2)
        yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Path to kyte_tree_bench")
    parser.add_argument("directory", type=Path, help="Existing local scratch directory")
    parser.add_argument("output", type=Path, help="New results directory")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--throughput", action="store_true", help="Run the durable batch and checkpoint sweep")
    args = parser.parse_args()
    cases = THROUGHPUT if args.throughput else CASES
    if args.repeats < 1 or not args.directory.is_dir() or not args.binary.is_file():
        parser.error("Supply a binary, a scratch directory and a positive repeat count")
    args.output.mkdir(parents=True)
    samples = {}
    for repeat in range(1, args.repeats + 1):
        for case, settings in cases.items():
            for row in trial(args.binary.resolve(), args.directory.resolve(), args.output, case, settings, repeat):
                samples.setdefault((case, row["phase"]), []).append(row)
                print(repeat, case, row["phase"], row["ops_per_s"], flush=True)
    with (args.output / "medians.csv").open("w", newline="") as out:
        table = csv.writer(out)
        table.writerow(["case", "phase", "operations", "runs", *FIELDS])
        for key, rows in samples.items():
            values = [median(row[field] for row in rows) for field in FIELDS]
            table.writerow([*key, rows[0]["operations"], len(rows), *values])


if __name__ == "__main__":
    main()
