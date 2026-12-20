"""Exercise the packaged CS workload entry points without a running cluster."""

import csv
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut/integration"))
from aio_image import physical_cpus


def verify(program):
    def execute(*args, ok=True):
        result = subprocess.run([program, *map(str, args)], capture_output=True, text=True, timeout=60,
                                env=environment)
        assert (result.returncode == 0 if ok else result.returncode > 0), (args, result.returncode,
                                                                          result.stderr[-1400:])
        return result

    with tempfile.TemporaryDirectory(dir=os.environ.get("KYTE_TEST_DATA")) as parent:
        root = Path(parent)
        scratch = root / "empty disk"
        scratch.mkdir()
        # Even inherited production flags must never select a device or a network service.
        environment = dict(os.environ, KYTE_DISK_DATA_DIR=str(root), KYTE_COORDINATOR_ENDPOINTS="invalid",
                           KYTE_DASHBOARD_PORT="invalid", KYTE_RTC_WORKERS="999")
        local = ("local", "--directory", scratch)
        assert "loopback" in execute("--help").stdout
        assert "--rtc-workers" in execute("local", "--help").stdout
        settings = json.loads(execute(*local, "--rtc-workers=12", "--dump-config=json").stdout)
        by_key = {s["name"]: s for s in settings["settings"]}
        assert by_key["partition-count"]["value"] == "12"
        assert by_key["concurrency"]["value"] == "192"
        assert by_key["io-depth"]["value"] == "240"
        assert by_key["io-depth"]["source"] == "derived"
        for cpus, memory, rtc, spdk, depth in ((4, 4096, 3, 768, 96), (7, 8192, 6, 1536, 120),
                                                 (13, 16384, 12, 3072, 240)):
            report = json.loads(execute(*local, "--cpus", cpus, "--memory-limit-mib", memory,
                                        "--dump-config=json").stdout)
            actual = {s["name"]: s["value"] for s in report["settings"]}
            assert actual["rtc-workers"] == actual["partition-count"] == str(rtc)
            assert actual["spdk-memory-mib"] == str(spdk) and actual["request-dma-mib"] == str(spdk // 2)
            assert actual["io-depth"] == str(depth) and actual["spdk-aio-interrupts"] == "true"
        report = json.loads(execute(*local, "--cpus=7", "--memory-limit-mib=8192", "--partition-count=2",
                                    "--spdk-aio-interrupts=false", "--io-depth=14", "--dump-config=json").stdout)
        actual = {s["name"]: s["value"] for s in report["settings"]}
        assert actual["rtc-workers"] == "2" and actual["spdk-aio-interrupts"] == "false" and actual["io-depth"] == "14"
        # Enough DMA for a single caller, too little after dividing it across all RTCs.
        assert not execute(*local, "--cpus=7", "--request-dma-mib=16", "--dump-config=json", ok=False).stdout
        for invalid in (("--cpus=2", "--rtc-workers=2"), ("--rtc-workers=2", "--partition-count=1"), ("--rtc-workers=0",),
                        ("--rtc-workers=2", "--concurrency=1"), ("--duration-ms=20", "--iterations=2"),
                        ("--operation=append", "--chunks-per-partition=1", "--concurrency=2"),
                        ("--bytes=8388609",), ("--bytes=0",), ("--bytes=3",), ("--threads=2", "--concurrency=2"),
                        ("--seed=1", "--seed=0"), ("--io-depth=0",), ("--endpoint=127.0.0.1:9",)):
            assert not execute(*local, *invalid, ok=False).stdout
        assert not list(scratch.iterdir())
        sentinel = scratch / "device.img"
        sentinel.write_bytes(b"existing disk")
        assert "empty" in execute(*local, ok=False).stderr
        assert sentinel.read_bytes() == b"existing disk"
        sentinel.unlink()
        cores = len(physical_cpus())
        if cores >= 2:
            workers = min(2, cores - 1)
            partitions = 2 * workers - 1
            for operation, args, expected in (
                    ("pread", ["--threads=3", "--iterations=24", "--warmup-ms=0"], 72),
                    ("append", ["--concurrency=2"], 2 * partitions * 256)):
                result = execute(*local, "--rtc-workers", workers, "--partition-count", partitions,
                                 "--chunks-per-partition=2", "--chunk-mib=1", "--operation", operation, *args)
                sample = json.loads(result.stdout)
                assert sample["mode"] == "local" and sample["operation"] == operation
                assert sample["errors"] == 0 and sample["successful"] == expected, sample
                assert sample["bytes"] == expected * 4096 and sample["pages_per_io"] >= 2
                assert sample["rtc_workers"] == workers and sample["partitions"] == partitions
                assert sample["direct_io"] and result.stderr.count("direct_io=1") == partitions
                assert "listening " not in result.stderr and "registered node=" not in result.stderr
                assert not list(scratch.iterdir())
            timed = json.loads(execute(*local, "--concurrency=1", "--bytes=8388608", "--chunk-mib=8",
                                       "--chunks-per-partition=1", "--iterations=2", "--warmup-ms=10").stdout)
            assert timed["successful"] == 2 and timed["working_set_bytes"] == 8388608
            assert timed["bytes"] == 16777216 and timed["pages_per_io"] > 2048
            # Terminate with work in flight. The owning worker must drain its loans before unmount.
            with tempfile.TemporaryFile() as log:
                child = subprocess.Popen([program, *local, "--chunk-mib=1", "--chunks-per-partition=1",
                                          "--rtc-workers", str(workers), "--duration-ms=60000", "--warmup-ms=0"],
                                         env=environment, stdout=subprocess.PIPE, stderr=log)
                try:
                    deadline = time.monotonic() + 40
                    while b"direct_io=1" not in os.pread(log.fileno(), 1 << 20, 0):
                        assert child.poll() is None and time.monotonic() < deadline
                        time.sleep(0.02)
                    child.terminate()
                    output, _ = child.communicate(timeout=15)
                    assert child.returncode > 0 and not output, (child.returncode, output)
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.wait()
            assert not list(scratch.iterdir())
        # Fixed 16 MiB headroom hit the 90% write watermark at Chunk 47, even for two small appends.
        loop = execute("loopback", "--directory", scratch, "--threads", 48, "--iterations", 2, "--bytes", 4096,
                       "--channels", 4, "--spdk-aio-interrupts", 1)
        assert not list(scratch.iterdir())
        rows = list(csv.DictReader(io.StringIO(loop.stdout)))
        assert [(r["op"], int(r["operations"])) for r in rows] == [("append", 96), ("read", 96)]


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())
