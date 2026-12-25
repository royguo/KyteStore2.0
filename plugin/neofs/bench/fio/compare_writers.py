"""Run paired SDK overwrites. Emit JSON lines on stdout and medians on stderr."""
import itertools
import json
import statistics
import subprocess
import sys


def compare(binary, options):
    cases = list(itertools.product(("randwrite", "write"), (4096, 65536), (1, 8)))
    samples = {case: {"shared": [], "exclusive": []} for case in cases}
    for seed in range(42, 46):
        # Reverse both case and lease order to distribute warm-up effects.
        for rw, bs, files in reversed(cases) if seed % 2 else cases:
            total = 1536 if bs == 4096 else 256
            command = [binary, *options, "--engine=sdk", "--writer-mode=both", "--jobs=8", "--passes=1",
                       f"--seed={seed}", f"--rw={rw}", f"--bs={bs}", f"--files={files}",
                       f"--file-mib={32 // files}", f"--operations={total // files}"]
            result = subprocess.run(command, text=True, capture_output=True)
            if result.returncode:
                sys.stderr.write(result.stderr)
                raise SystemExit(result.returncode)
            rows = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{"engine":')]
            modes = ["exclusive", "shared"] if seed % 2 else ["shared", "exclusive"]
            if [row["writer_mode"] for row in rows] != modes:
                raise RuntimeError(f"Expected a verified pair in order {modes}, got {rows}")
            for row in rows:
                if (row["ops"] != total or row["sdk_syncs"] < 1 or row["sdk_publishes"] < 1
                        or row["files"] * row["file_mib"] != 32):
                    raise RuntimeError(f"Incomplete writer measurement {row}")
                samples[rw, bs, files][row["writer_mode"]].append(row["iops"])
                print(json.dumps(row), flush=True)

    print("workload   KiB files  shared IOPS  exclusive IOPS  ratio", file=sys.stderr)
    for (rw, bs, files), group in samples.items():
        shared = statistics.median(group["shared"])
        exclusive = statistics.median(group["exclusive"])
        print(f"{rw:<10} {bs // 1024:>3} {files:>5} {shared:>12,.1f} {exclusive:>15,.1f}"
              f" {exclusive / shared:>5.2f}x", file=sys.stderr)


if __name__ == "__main__":
    if len(sys.argv) < 3:
        raise SystemExit("Usage: compare_writers.py PATH_TO_NEOFS_FIO --coordinator=HOST:PORT --cpus=N --memory-mib=N")
    compare(sys.argv[1], sys.argv[2:])
