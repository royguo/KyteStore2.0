"""Capture a single training epoch in a private Linux tracefs instance.

Only syscall boundaries, scheduling transitions and the FUSE queue marker
are exported. Never retain syscall arguments, paths or a system-wide trace.
"""

from contextlib import contextmanager
import os
from pathlib import Path
import re
import uuid

ROOT = Path("/sys/kernel/tracing")
CALLS = ("openat", "pread64", "close")
# Older kernels call the first function with the queue lock held after insertion.
# On newer kernels the second is the start of insertion, before taking the lock.
MARKERS = ("fuse_dev_wake_and_unlock", "fuse_dev_queue_req")
LINE = re.compile(r"-(\d+)\s+\[\d+\].*?\s(\d+)\.(\d+):\s+(.*)")
SYSCALL = re.compile(r"sys_(openat|pread64|close)(\(| ->)")


def events(lines, marker):
    for line in lines:
        if "LOST EVENTS" in line:
            raise ValueError("kernel trace lost events")
        match = LINE.search(line)
        if not match:
            continue
        pid, sec, frac, text = match.groups()
        tick = int(sec) * 10**9 + int(frac.ljust(9, "0")[:9])
        call = SYSCALL.match(text)
        if call:
            yield tick, int(pid), ("in_" if call[2] == "(" else "out_") + call[1]
        elif text.split() and text.split()[0] == marker:
            yield tick, int(pid), "queue"
        elif text.startswith("sched_wakeup:"):
            task = re.search(r" pid=(\d+)", text)
            if not task:
                raise ValueError("unsupported sched_wakeup record")
            yield tick, int(task[1]), "wake"
        elif text.startswith("sched_switch:"):
            switch = re.search(r" prev_pid=(\d+).* prev_state=(\S+).* next_pid=(\d+)", text)
            if not switch:
                raise ValueError("unsupported sched_switch record")
            prev, state, next_pid = switch.groups()
            yield tick, int(prev), "preempt" if state.startswith("R") else "sleep"
            yield tick, int(next_pid), "run"


@contextmanager
def capture(path, pid, dispatcher):
    """Arm just before the benchmark creates reader threads, stop before export."""
    if not path:
        yield lambda: None
        return
    if not dispatcher or not pid:
        raise ValueError("kernel trace requires --mount-pid and a live training child")
    folder = ROOT / "instances" / ("neofs-" + uuid.uuid4().hex)
    with open(path, "x", encoding="ascii", opener=lambda p, flags: os.open(p, flags, 0o600)) as out:
        folder.mkdir()
        try:
            def put(key, value):
                (folder / key).write_text(str(value) + "\n")

            put("tracing_on", 0)
            put("trace_clock", "mono")
            # A bounded, per-CPU ring. Overrun invalidates the whole pass.
            put("buffer_size_kb", 4096)
            available = set()
            with (ROOT / "available_filter_functions").open() as symbols:
                for line in symbols:
                    if line.split() and line.split()[0] in MARKERS:
                        available.add(line.split()[0])
            marker = next((name for name in MARKERS if name in available), None)
            if not marker:
                raise ValueError("no supported FUSE queue marker in this kernel")
            put("options/event-fork", 1)
            put("options/function-fork", 1)
            put("set_event_pid", f"{pid} {dispatcher}")
            put("set_ftrace_pid", pid)
            put("set_ftrace_filter", marker)
            put("current_tracer", "function")
            for call in CALLS:
                for edge in ("enter", "exit"):
                    put(f"events/syscalls/sys_{edge}_{call}/enable", 1)
            for name in ("sched_wakeup", "sched_switch"):
                put(f"events/sched/{name}/enable", 1)
            put("tracing_on", 1)
            try:
                yield lambda: put("tracing_on", 0)
            finally:
                put("tracing_on", 0)
            for stats in (folder / "per_cpu").glob("cpu*/stats"):
                if re.search(r"(?m)^(?:commit )?overrun:\s*[1-9]|^dropped events:\s*[1-9]", stats.read_text()):
                    raise ValueError("tracefs buffer overrun, use fewer files")
            out.write(f"v1 {marker} {pid} {dispatcher}\n")
            count = 0
            with (folder / "trace").open(errors="replace") as lines:
                for tick, tid, kind in events(lines, marker):
                    out.write(f"{tick} {tid} {kind}\n")
                    count += 1
            out.write(f"end {count}\n")
        finally:
            folder.rmdir()
