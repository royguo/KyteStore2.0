"""Run neofs_training with one --nm=IPv4:port per owner on a dedicated filesystem."""

import argparse
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time

import kernel_trace
import nm_metrics


def records(pipe):
    # Setup and reads can take arbitrarily long. Once a JSON line starts, require its terminator.
    pending = b""
    while True:
        if pending and not select.select([pipe], [], [], 5)[0]:
            raise ValueError("stalled partial benchmark record")
        data = os.read(pipe.fileno(), 65536)
        if not data:
            if pending:
                raise ValueError("truncated benchmark record")
            return
        *lines, pending = (pending + data).split(b"\n")
        if len(pending) > 1 << 20:
            raise ValueError("oversized benchmark record")
        for i, line in enumerate(lines):
            item = json.loads(line)
            if not isinstance(item, dict):
                raise ValueError("expected JSON object from benchmark")
            if "event" in item and (i + 1 < len(lines) or pending):
                raise ValueError("benchmark wrote past a barrier before acknowledgement")
            yield item


def finish(endpoints, before, expected):
    # Linux can deliver FUSE RELEASE after close returns. Never advance to the next
    # stats query until each individual pin is acknowledged, including batched closes.
    deadline = time.monotonic() + 5
    while True:
        diff = nm_metrics.delta(before, nm_metrics.snapshot(endpoints))
        if diff["rpc_errors"] or diff["rpc_faults"] or diff["nm_publish_failures"]:
            raise ValueError(f"NM errors or faults during benchmark {diff}")
        calls = diff["rpc_requests_by_op"]
        opened, closed = calls.get("open", 0), diff["nm_closed_tokens"]
        if opened == closed == expected:
            return diff
        if opened != expected or closed > expected or time.monotonic() >= deadline:
            raise ValueError(f"expected {expected} opens and closes, observed {opened} opens and {closed} closes")
        time.sleep(0.05)


def mount_cpu(pid):
    # neofs_mount runs its single dispatcher on the thread group leader.
    # /proc/PID/stat includes SDK workers, /proc/PID/task/PID/stat does not.
    def ticks(path):
        # comm can contain whitespace and parentheses. Fields 14, 15 and 22
        # are user ticks, system ticks and process start time since boot.
        fields = path.read_bytes().rpartition(b")")[2].split()
        if len(fields) < 20:
            raise ValueError(f"truncated CPU accounting in {path}")
        return int(fields[19]), int(fields[11]) + int(fields[12])

    root = Path("/proc") / str(pid)
    identity, process = ticks(root / "stat")
    leader, dispatcher = ticks(root / "task" / str(pid) / "stat")
    if identity != leader:
        raise ValueError("mount process changed during CPU sampling")
    return identity, process, dispatcher, time.monotonic_ns()


def cpu_delta(before, after):
    if after[0] != before[0] or after[1] < before[1] or after[2] < before[2] or after[3] <= before[3]:
        raise ValueError("mount process changed or CPU counters regressed")
    hz = os.sysconf("SC_CLK_TCK")
    return dict(window_ns=after[3] - before[3], ticks_per_second=hz,
                process_ticks=after[1] - before[1], dispatcher_ticks=after[2] - before[2])


def collect(child, endpoints, mount_pid=None, kernel=None):
    messages = records(child.stdout)
    rows = []
    epochs = {}
    dataset = None
    for start in messages:
        engine, files = start.get("engine"), start.get("files")
        if (start.get("event") != "start" or engine not in ("sdk", "fuse", "named")
                or type(files) is not int or files <= 0):
            raise ValueError("expected benchmark start with engine and file count")
        before = nm_metrics.snapshot(endpoints)
        labels = next(iter(before.values()))["labels"]
        for key in ("cluster_id", "namespace_id", "filesystem_id"):
            if start.get(key) != labels[key]:
                raise ValueError(f"benchmark and NM disagree on {key}")
        current = (start["cluster_id"], start["namespace_id"], start["filesystem_id"], files)
        if dataset is not None and current != dataset:
            raise ValueError("filesystem or file count changed between passes")
        dataset = current
        if kernel and (engine != "fuse" or rows):
            raise ValueError("kernel tracing requires one FUSE epoch")
        with kernel_trace.capture(kernel, child.pid, mount_pid) as stop_trace:
            cpu = mount_cpu(mount_pid) if mount_pid is not None and engine == "fuse" else None
            child.stdin.write(b"go\n")
            if next(messages, None) != {"event": "stop"}:
                raise ValueError("expected benchmark stop")
            usage = cpu_delta(cpu, mount_cpu(mount_pid)) if cpu is not None else None
            stop_trace()
            diff = finish(endpoints, before, 0 if engine == "named" else files)
        child.stdin.write(b"go\n")
        result = next(messages, None)
        if (not result or "event" in result or "nm" in result or "mount_cpu" in result
                or result.get("engine") != engine
                or type(result.get("files")) is not int or result["files"] != files
                or type(result.get("epoch")) is not int or result["epoch"] != epochs.get(engine, 0) + 1
                or not isinstance(result.get("wal"), dict)):
            raise ValueError("missing or mismatched benchmark result")
        epochs[engine] = result["epoch"]
        if usage is not None:
            result["mount_cpu"] = usage
        rows.append(json.dumps(dict(result, nm=diff), separators=(",", ":"), allow_nan=False))
    if len(set(epochs.values())) != 1:
        raise ValueError("missing or uneven benchmark epochs")
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--binary", required=True, help="neofs_training executable")
    parser.add_argument("--nm", action="append", required=True, help="NM metrics endpoint (repeat for all NMs)")
    parser.add_argument("--mount-pid", type=int, help="Linux neofs_mount PID for per-pass CPU accounting")
    parser.add_argument("--kernel-trace", help="New private file for one Linux FUSE epoch. Requires tracefs access.")
    args, flags = parser.parse_known_args(argv)
    if args.kernel_trace is not None:
        if not args.kernel_trace or not args.mount_pid:
            parser.error("--kernel-trace requires a new output path and --mount-pid")
        # Reject unsupported combinations before the child creates a dataset.
        workload = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
        for key in ("engine", "epochs", "lookup"):
            workload.add_argument("--" + key)
        case, _ = workload.parse_known_args(flags)
        if case.engine != "fuse" or case.epochs != "1" or case.lookup not in ("false", "0"):
            parser.error("--kernel-trace requires --engine=fuse --epochs=1 --lookup=false")
    if args.mount_pid is not None and args.mount_pid <= 0:
        parser.error("--mount-pid requires a positive PID")
    if any(flag.split("=", 1)[0] == "--metrics-barrier" for flag in flags):
        parser.error("--metrics-barrier is set by this runner")
    command = [args.binary, *flags, "--metrics-barrier=true"]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as child:
        try:
            rows = collect(child, args.nm, args.mount_pid, args.kernel_trace)
        finally:
            # EOF cancels a barrier and lets the benchmark remove its private dataset.
            try:
                child.communicate(timeout=180)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise
        if child.returncode:
            raise ValueError(f"benchmark exited with status {child.returncode}")
    # Do not expose earlier epochs if verification or cleanup failed later.
    print("\n".join(rows))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        sys.exit(f"Training benchmark failed: {error}")
