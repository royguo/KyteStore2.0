"""Compare native exclusive PWrite with the same offsets through Linux FUSE."""

import argparse
import itertools
import json
from pathlib import Path
import statistics
import subprocess
import sys


def compare(binary, options, mount, baseline=None, full=False):
    targets = {"sdk": ["--engine=sdk", "--writer-mode=exclusive"],
               "mount": ["--engine=fuse", f"--mount-target={mount}"]}
    if baseline:
        targets["previous"] = ["--engine=fuse", f"--mount-target={baseline}"]
    print("workload   KiB files      SDK    mount    ratio   previous", file=sys.stderr)
    for index, (rw, bs, count) in enumerate(itertools.product(("randwrite", "write"), (4096, 65536), (1, 8))):
        # Rotate the starting engine. All engines share the same address
        # permutation on fresh files with a barrier on every pass.
        total = 512 if bs == 4096 else 128
        if full:
            total *= 8
        mib = total * bs // (1 << 20) if full else 8
        engines = list(targets)
        first = index % len(engines)
        medians = {}
        for name in engines[first:] + engines[:first]:
            command = [binary, *options, *targets[name], "--jobs=8", "--passes=3", "--seed=42",
                       f"--rw={rw}", f"--bs={bs}", f"--files={count}", f"--file-mib={mib // count}",
                       f"--operations={total // count}"]
            result = subprocess.run(command, text=True, capture_output=True)
            if result.returncode:
                sys.stderr.write(result.stderr)
                raise SystemExit(result.returncode)
            rows = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{"engine":')]
            if [row["pass"] for row in rows] != [1, 2, 3]:
                raise RuntimeError(f"Missing verified passes for {command}")
            for row in rows:
                if (row["ops"] != total or row["files"] != count or row["jobs"] != 8 or row["bs"] != bs
                        or row["file_mib"] != mib // count or row["seed"] != 42
                        or row["rw"] != rw or row["engine"] != ("sdk" if name == "sdk" else "fuse")
                        or (name == "sdk" and row["writer_mode"] != "exclusive")):
                    raise RuntimeError(f"Unexpected benchmark result {row}")
                print(json.dumps(dict(target=name, **row)), flush=True)
            medians[name] = statistics.median(row["iops"] for row in rows)
        previous = f"{medians['previous']:>10.1f}" if baseline else "         -"
        print(f"{rw:<10} {bs // 1024:>3} {count:>5} {medians['sdk']:>8.1f} {medians['mount']:>8.1f}"
              f" {medians['mount'] / medians['sdk']:>8.1%} {previous}", file=sys.stderr, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--mount-target", required=True, type=Path)
    parser.add_argument("--baseline-mount", type=Path)
    parser.add_argument("--full", action="store_true", help="Overwrite 16 MiB at 4 KiB and 64 MiB at 64 KiB per pass")
    args, settings = parser.parse_known_args()
    compare(args.binary.resolve(), settings, args.mount_target.resolve(),
            args.baseline_mount.resolve() if args.baseline_mount else None, args.full)
