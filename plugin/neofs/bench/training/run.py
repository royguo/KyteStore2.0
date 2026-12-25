"""Run neofs_training with one --nm=IPv4:port per owner on a dedicated filesystem."""

import argparse
import json
import os
import select
import subprocess
import sys
import time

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


def collect(child, endpoints):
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
        child.stdin.write(b"go\n")
        if next(messages, None) != {"event": "stop"}:
            raise ValueError("expected benchmark stop")
        diff = finish(endpoints, before, 0 if engine == "named" else files)
        child.stdin.write(b"go\n")
        result = next(messages, None)
        if (not result or "event" in result or "nm" in result or result.get("engine") != engine
                or type(result.get("files")) is not int or result["files"] != files
                or type(result.get("epoch")) is not int or result["epoch"] != epochs.get(engine, 0) + 1
                or not isinstance(result.get("wal"), dict)):
            raise ValueError("missing or mismatched benchmark result")
        epochs[engine] = result["epoch"]
        rows.append(json.dumps(dict(result, nm=diff), separators=(",", ":"), allow_nan=False))
    if len(set(epochs.values())) != 1:
        raise ValueError("missing or uneven benchmark epochs")
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--binary", required=True, help="neofs_training executable")
    parser.add_argument("--nm", action="append", required=True, help="NM metrics endpoint (repeat for all NMs)")
    args, flags = parser.parse_known_args(argv)
    if any(flag.split("=", 1)[0] == "--metrics-barrier" for flag in flags):
        parser.error("--metrics-barrier is set by this runner")
    command = [args.binary, *flags, "--metrics-barrier=true"]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as child:
        try:
            rows = collect(child, args.nm)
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
