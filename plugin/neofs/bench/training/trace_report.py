"""Join a cold, direct-open training pass to a dedicated mount's request log."""

import argparse
import bisect
from collections import Counter, defaultdict, namedtuple
import csv
import json
import math
from pathlib import Path
import statistics
import sys

from kernel_trace import MARKERS

Request = namedtuple("Request", "unique inode tid op received processed submit post start ready retire end ordered worker")
LOOKUP, GETATTR, OPEN, READ, FLUSH = 1, 3, 14, 15, 25
OPS = {LOOKUP: "lookup", GETATTR: "getattr", OPEN: "open", READ: "read", FLUSH: "flush"}
RESOLUTION = 1000  # tracefs text is rounded to microseconds, the mount records nanoseconds.


class Ranges:
    """Disjoint intervals in monotonic nanoseconds. Never add nested wait shares."""

    def __init__(self, spans):
        self.spans = sorted(spans)
        self.starts = [a for a, _ in self.spans]
        last = 0
        for a, b in self.spans:
            if not last <= a <= b:
                raise ValueError("overlapping or inverted intervals")
            last = b

    def intersect(self, other):
        """Intersect sorted ranges once per mount, outside the per-request loop."""
        i, spans = 0, []
        for a, b in self.spans:
            while i < len(other.spans) and other.spans[i][1] <= a:
                i += 1
            j = i
            while j < len(other.spans) and other.spans[j][0] < b:
                left, right = other.spans[j]
                spans.append((max(a, left), min(b, right)))
                j += 1
        return Ranges(spans)

    def overlap(self, begin, end):
        i = max(0, bisect.bisect_right(self.starts, begin) - 1)
        total = 0
        while i < len(self.spans):
            left, right = self.spans[i]
            if left >= end:
                break
            total += max(0, min(right, end) - max(left, begin))
            i += 1
        return total


def mount_capture(lines):
    rows, pauses, ids, footer = defaultdict(list), [], set(), []
    last = 0
    for line in lines:
        if line.startswith("NeoFS request "):
            r = Request(*map(int, line.split()[2:]))
            if (not r.unique or r.unique in ids or r.op not in OPS or
                    not r.received or not last <= r.received <= r.processed):
                raise ValueError("invalid or duplicate mount record")
            last = r.processed
            ids.add(r.unique)
            rows[r.tid].append(r)
        elif line.startswith("NeoFS pause "):
            _, _, start, end = line.split()
            pauses.append((int(start), int(end)))
        elif line.startswith("NeoFS trace "):
            footer.append(line.strip())
    if footer != [f"NeoFS trace v1 requests={len(ids)} pauses={len(pauses)} lost=0"]:
        raise ValueError("incomplete mount trace, use a fresh mount and increase --trace-requests")
    return rows, Ranges(pauses)


def kernel_capture(lines):
    head, *events, tail = [line.strip() for line in lines if line.strip()]
    version, marker, _, dispatcher = head.split()
    if version != "v1" or marker not in MARKERS or tail != f"end {len(events)}":
        raise ValueError("incomplete kernel trace")
    calls, ready, pending, runs = defaultdict(list), {}, {}, defaultdict(list)
    cpu_start, on_cpu = None, []
    dispatcher = int(dispatcher)
    last = 0
    for line in events:
        tick, pid, kind = line.split()
        t, tid = int(tick), int(pid)
        if t < last:
            raise ValueError("nonmonotonic kernel clock")
        last = t
        if tid == dispatcher:
            if kind == "run":
                cpu_start = t
            elif kind in ("preempt", "sleep"):
                if cpu_start is not None:
                    on_cpu.append((cpu_start, t))
                cpu_start = None
        if kind in ("wake", "preempt"):
            ready[tid] = t
        elif kind == "sleep":
            ready.pop(tid, None)
        elif kind == "run":
            start = ready.pop(tid, t)
            if start < t:
                runs[tid].append((start, t))
        elif kind.startswith("in_"):
            if tid in pending:
                raise ValueError("overlapping syscalls on one thread")
            pending[tid] = (kind[3:], t, [])
        elif kind == "queue":
            if tid in pending:
                pending[tid][2].append(t)
        elif kind.startswith("out_") and tid in pending:
            op, begin, markers = pending.pop(tid)
            if op != kind[4:] or t < begin:
                raise ValueError("unpaired syscall")
            calls[tid].append((op, begin, t, markers))
    # Require both switch edges. Unobserved boundary intervals stay unattributed.
    return marker, calls, Ranges(runs[dispatcher]), Ranges(on_cpu), runs


def stages(call, requests, waits, caller, arrivals):
    """Split one syscall into disjoint elapsed stages and nested diagnostics."""
    op, begin, end, markers = call
    wanted = OPEN if op == "openat" else READ
    if len(requests) != len(markers) or not requests or requests[-1].op != wanted:
        raise ValueError("unmatched FUSE queue or request")
    if wanted == OPEN and ([r.op for r in requests if r.op != GETATTR] != [LOOKUP, OPEN]):
        raise ValueError("expected one cold LOOKUP then OPEN")
    if wanted == READ and len(requests) != 1:
        raise ValueError("expected one cold READ")
    v = Counter(total=end-begin, first_receive=requests[0].received-begin, before_queue=markers[0]-begin,
                caller_runnable=caller.overlap(begin, end))
    last = begin
    for i, (r, queued) in enumerate(zip(requests, markers)):
        if not last <= queued <= r.received + RESOLUTION:
            raise ValueError("out-of-order queue marker")
        # A caller can resume before the replying thread returns from writev.
        # Stop at the next kernel marker or syscall exit to avoid double counting.
        until = markers[i+1] if i+1 < len(markers) else end
        done = r.end or r.processed
        if not r.received <= done or until + RESOLUTION < r.received:
            raise ValueError("invalid request interval")
        stop = max(r.received, min(until, done))
        v["handoff"] += max(0, r.received - queued)
        if not i:
            # Only operations included in the mount capture count here.
            v["preceding"] = max(0, bisect.bisect_left(arrivals, r.received) - bisect.bisect_left(arrivals, queued))
        for name, intervals in waits.items():
            overlap = intervals.overlap(queued, r.received)
            v[name] += overlap
            if i == 0:
                v["first_" + name] = overlap
        v[OPS[r.op] + "_handoff"] += max(0, r.received - queued)
        if i:
            v["between"] += queued - last
        if r.op == LOOKUP:
            v["lookup_receive"] = r.received - begin
        if r.op == GETATTR:
            v["attr_count"] += 1
            v["attr"] += stop - r.received
        elif r.op == READ:
            if not r.received <= r.submit <= r.ready <= until + RESOLUTION or r.ready > r.end:
                raise ValueError("missing read callback")
            v["prepare"] += r.submit - r.received
            v["execute"] += r.ready - r.submit
            # The SDK may complete inline, even before process_buf returns.
            v["after_dispatch"] = max(0, r.ready - r.processed)
            v["reply"] += max(0, stop - r.ready)
        else:
            if not (r.received <= r.submit <= r.post <= r.start <= r.ready <= r.retire <= r.end
                    and r.retire <= until + RESOLUTION and r.ordered <= r.retire - r.ready):
                raise ValueError("invalid metadata job")
            v["prepare"] += r.submit - r.received
            v["admission"] += r.post - r.submit
            v["runtime"] += r.start - r.post
            v["execute"] += r.ready - r.start
            v[OPS[r.op] + "_execute"] += r.ready - r.start
            v["completed"] += r.retire - r.ready
            v["ordered_min"] += r.ordered
            v["reply"] += max(0, stop - r.retire)
        last = min(until, done)
    v["to_return"] = end - last
    # The possible sub-microsecond skew is bounded per kernel timestamp.
    accounted = sum(v[k] for k in PARTS)
    if abs(v["total"] - accounted) > 2 * len(requests) * RESOLUTION:
        raise ValueError("unaccounted time")
    return v


PARTS = ("before_queue", "handoff", "prepare", "admission", "runtime", "execute", "completed", "reply",
         "attr", "between", "to_return")
NESTED = ("first_receive", "lookup_receive", "lookup_handoff", "getattr_handoff", "open_handoff", "read_handoff",
          "caller_runnable", "lookup_execute", "open_execute", "ordered_min")


def join(kernel, mount, expected):
    requests, pauses = mount_capture(mount)
    marker, threads, runnable, cpu, runs = kernel_capture(kernel)
    # The dispatcher can be runnable or on CPU while still inside a full-window poll.
    # Report intersections explicitly so the caller can subtract them before adding.
    waits = dict(capacity=pauses, dispatcher_runnable=runnable, dispatcher_cpu=cpu,
                 capacity_runnable=pauses.intersect(runnable), capacity_cpu=pauses.intersect(cpu))
    captured = [r for stream in requests.values() for r in stream]
    arrivals = sorted(r.received for r in captured)
    # A dispatcher can install completed metadata during process_buf, so
    # expose both subsets of scheduled time without summing them.
    waits["processing_cpu"] = cpu.intersect(Ranges((r.received, r.processed) for r in captured))
    waits["reply_cpu"] = cpu.intersect(Ranges((r.retire, r.end) for r in captured if r.retire))
    diagnostics = [*waits, *("first_" + name for name in waits)]
    rows, rejected = [], Counter()
    for tid, calls in threads.items():
        if not any(call[0] == "pread64" for call in calls):
            continue
        stream = requests[tid]
        times = [r.received for r in stream]
        caller = Ranges(runs[tid])
        for i, read in enumerate(calls):
            if read[0] != "pread64":
                continue
            if not i or calls[i-1][0] != "openat" or i+1 == len(calls) or calls[i+1][0] != "close":
                rejected["incomplete open/read/close"] += 1
                continue
            opening, close = calls[i-1], calls[i+1]
            row = dict(tid=tid, start=opening[1], file=close[2]-opening[1], close=close[2]-close[1])
            try:
                for key, call in (("open", opening), ("read", read)):
                    lo = bisect.bisect_left(times, call[1]-RESOLUTION)
                    hi = bisect.bisect_right(times, call[2]+RESOLUTION)
                    records = [r for r in stream[lo:hi] if r.op != FLUSH]
                    v = stages(call, records, waits, caller, arrivals)
                    row[key + "_ids"] = "/".join(str(r.unique) for r in records)
                    row[key + "_attrs"] = v["attr_count"]
                    row[key + "_preceding"] = v["preceding"]
                    if key == "open":
                        row["inode"] = records[-1].inode
                        row["worker"] = records[-1].worker
                    elif row["inode"] != records[-1].inode:
                        raise ValueError("open/read inode mismatch")
                    if key == "read":
                        row["read_after_dispatch"] = v["after_dispatch"]
                    for field in ("total", *PARTS, *NESTED, *diagnostics):
                        row[key + "_" + field] = v[field]
            except ValueError as e:
                rejected[str(e)] += 1
                continue
            rows.append(row)
    if not rows or len(rows) + sum(rejected.values()) != expected:
        raise ValueError(f"expected {expected} reads, matched {len(rows)}, rejected {dict(rejected)}")
    if len({r["inode"] for r in rows}) != len(rows):
        raise ValueError("expected independent files in one epoch")
    return marker, rows, rejected


def summary(marker, rows, rejected):
    order = sorted(rows, key=lambda r: r["file"])
    tail = order[-math.ceil(len(order)/100):]
    result = dict(marker=marker, matched=len(rows), excluded=dict(rejected),
                  workers=dict(Counter(r["worker"] for r in rows)))
    for key in rows[0]:
        if key.endswith(("_attrs", "_preceding")):
            result[key + "_mean_count"] = round(statistics.mean(r[key] for r in rows), 3)
            continue
        if key in ("tid", "start", "inode", "worker") or key.endswith("_ids"):
            continue
        values = sorted(r[key] for r in rows)
        result[key] = [round(statistics.mean(values)/1000, 3),
                       round(values[math.ceil(len(values)*.99)-1]/1000, 3),
                       round(statistics.mean(r[key] for r in tail)/1000, 3)]
    result["units"] = ["mean_us", "p99_us", "mean_us_among_slowest_1pct_files"]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--kernel", type=Path, required=True)
    parser.add_argument("--mount-log", type=Path, required=True)
    parser.add_argument("--files", type=int, required=True)
    parser.add_argument("--csv", type=Path, help="Per-file nanoseconds in a new CSV")
    args = parser.parse_args()
    with args.kernel.open() as kernel, args.mount_log.open() as log:
        marker, rows, rejected = join(kernel, log, args.files)
    if args.csv:
        with args.csv.open("x", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    print(json.dumps(summary(marker, rows, rejected), indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TypeError) as error:
        sys.exit(f"Trace analysis failed: {error}")
