"""Check the trace contract without requiring FUSE or tracefs access."""

from contextlib import redirect_stderr
import io
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench" / "training"))
import kernel_trace
import run as runner
import trace_report as report


# The OPEN reply returns to the dispatcher *after* the caller resumes.
KERNEL = """v1 fuse_dev_queue_req 41 7
10000 42 in_openat
20000 42 queue
22000 7 wake
25000 7 run
40000 42 queue
60000 42 queue
80000 42 out_openat
90000 42 in_pread64
92000 42 queue
94000 7 preempt
97000 7 run
120000 42 out_pread64
130000 42 in_close
150000 42 out_close
end 14
"""
MOUNT = """NeoFS request 10 1 42 3 30000 36000 0 0 0 0 0 0 0 0
NeoFS request 11 1 42 1 44000 45000 45000 46000 47000 51000 55000 58000 3000 1
NeoFS request 12 9 42 14 62000 63000 63000 64000 65000 70000 73000 82000 0 0
NeoFS request 13 9 42 15 98000 99000 99000 0 0 115000 0 117000 0 0
NeoFS pause 11000 24000
NeoFS trace v1 requests=4 pauses=1 lost=0
"""


def join(kernel=KERNEL, mount=MOUNT):
    return report.join(io.StringIO(kernel), io.StringIO(mount), 1)


class TrainingTrace(unittest.TestCase):
    def test_export(self):
        for marker in kernel_trace.MARKERS:
            data = f"""# ignored
    trial-42 [001] ...1. 10.123456: sys_openat(dfd: 0, filename: 0xabc)
    trial-42 [001] ...1. 10.123457: {marker} [fuse] <- caller
    trial-42 [001] ...1. 10.123458: sched_wakeup: comm=other pid=7 prio=120 target_cpu=002
     idle-0  [002] d..2. 10.123459: sched_switch: prev_pid=0 prev_state=R+ ==> next_comm=test next_pid=7
    trial-42 [001] ...1. 10.123460: sys_openat -> 0x3
"""
            output = list(kernel_trace.events(io.StringIO(data), marker))
            self.assertEqual(output, [(10123456000, 42, "in_openat"), (10123457000, 42, "queue"),
                                      (10123458000, 7, "wake"), (10123459000, 0, "preempt"),
                                      (10123459000, 7, "run"), (10123460000, 42, "out_openat")])

    def test_intervals(self):
        marker, rows, excluded = join()
        self.assertFalse(excluded)
        row, = rows
        self.assertEqual(row["open_ids"], "10/11/12")
        self.assertEqual(row["read_ids"], "13")
        self.assertEqual(row["open_first_receive"], 20000)
        self.assertEqual(row["open_lookup_receive"], 34000)
        self.assertEqual(row["open_handoff"], 16000)
        self.assertEqual(row["open_capacity"], 4000)
        self.assertEqual(row["open_capacity_runnable"], 2000)
        self.assertEqual(row["open_first_dispatcher_cpu"], 5000)
        self.assertEqual(row["open_dispatcher_cpu"], 11000)
        self.assertEqual(row["open_attr"], 6000)
        self.assertEqual(row["open_ordered_min"], 3000)
        self.assertEqual(row["open_dispatcher_runnable"], 3000)
        self.assertEqual(row["read_dispatcher_runnable"], 3000)
        self.assertEqual(row["read_to_return"], 3000)
        self.assertEqual(row["read_after_dispatch"], 16000)
        self.assertEqual(row["open_first_reply_cpu"], 0)
        self.assertEqual(row["open_preceding"], 0)
        self.assertEqual(row["read_preceding"], 0)
        for prefix in ("open_", "read_"):
            self.assertEqual(row[prefix + "total"], sum(row[prefix + field] for field in report.PARTS))
        summary = report.summary(marker, rows, excluded)
        self.assertEqual(summary["open_total"], [70, 70, 70])
        self.assertEqual(summary["file"], [140, 140, 140])

    def test_incomplete_input(self):
        with self.assertRaises(ValueError):
            list(kernel_trace.events(["CPU:3 [LOST EVENTS]"], kernel_trace.MARKERS[0]))
        for kernel in (KERNEL[:-5], KERNEL.replace("in_close", "out_close"),
                       KERNEL.replace("60000 42 queue", "60000 71 queue"),
                       KERNEL.replace("in_pread64", "in_openat")):
            with self.subTest(kernel=kernel), self.assertRaises(ValueError):
                join(kernel=kernel)
        for mount in (MOUNT[:-5], MOUNT.replace("lost=0", "lost=1"),
                      MOUNT.replace("13 9", "12 9"), MOUNT.replace("13 9", "13 8"),
                      MOUNT.replace("62000", "58000"),
                      MOUNT.replace("115000", "0")):
            with self.subTest(mount=mount), self.assertRaises(ValueError):
                join(mount=mount)

    def test_range_overlap(self):
        busy = report.Ranges([(10, 40), (60, 70)])
        pauses = report.Ranges([(3, 13), (15, 25), (27, 65), (72, 90)])
        shared = busy.intersect(pauses)
        self.assertEqual(shared.overlap(0, 100), 31)
        self.assertEqual(shared.overlap(12, 62), 26)
        self.assertEqual(shared.overlap(41, 60), 0)
        with self.assertRaises(ValueError):
            report.Ranges([(10, 40), (20, 30)])

    def test_preceding_requests_and_inline_read(self):
        logs = MOUNT.replace("NeoFS request 10", "NeoFS request 9 3 51 25 26000 29000 0 0 0 0 0 0 0 0\nNeoFS request 10")
        logs = logs.replace("requests=4", "requests=5").replace("98000 99000", "98000 118000")
        _, rows, _ = join(mount=logs)
        self.assertEqual(rows[0]["open_preceding"], 1)
        self.assertEqual(rows[0]["open_first_processing_cpu"], 3000)
        self.assertEqual(rows[0]["read_after_dispatch"], 0)

    def test_invalid_shape_never_creates_a_dataset(self):
        base = ["--binary=neofs_training", "--nm=127.0.0.1:9101", "--kernel-trace=sample"]
        for flags in ([], ["--mount-pid=3", "--engine=sdk", "--lookup=false", "--epochs=1"],
                      ["--mount-pid=3", "--engine=fuse", "--lookup=true", "--epochs=1"],
                      ["--mount-pid=3", "--engine=fuse", "--lookup=false", "--epochs=2"]):
            with patch.object(runner.subprocess, "Popen") as spawn, redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    runner.main(base + flags)
                spawn.assert_not_called()

    def test_disabled(self):
        with kernel_trace.capture(None, None, None) as stop:
            stop()


if __name__ == "__main__":
    unittest.main()
