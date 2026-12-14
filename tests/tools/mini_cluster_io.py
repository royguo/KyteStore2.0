"""Run the exact cloud read-back probe on real loopback Coordinator/MS/CS instances and a private Postgres database."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/ut/integration"))
sys.path.insert(0, str(ROOT / "deploy/aliyun"))
from topology import MINI, SINGLE, STANDARD
from run_coordinator import TEST_CLUSTER_ID, membership_cs, running, wait_placement_disks


def main(build, packaged_driver=None):
    coordinator, ms, cs = (build / ("kytestore_" + s) for s in ("coordinator", "metaserver", "chunkserver"))
    with ExitStack() as stack:
        driver = packaged_driver or build / "mini_cluster_bench"
        subprocess.run([coordinator, "schema", "apply", f"--cluster-id={TEST_CLUSTER_ID}"], check=True)
        port = stack.enter_context(running(str(coordinator)))
        addr = f"127.0.0.1:{port}"
        seeds = "--coordinator-endpoints=" + addr
        subprocess.run([ms, "schema", "apply", seeds], check=True)
        meta = subprocess.Popen([ms, "serve", "--port=0", "--unit-capacity-bytes=4194304", seeds])
        def stop_ms():
            meta.terminate()
            meta.wait(timeout=15)
        stack.callback(stop_ms)
        disks = set()
        env = dict(os.environ, LD_LIBRARY_PATH=str(build) + ":" + os.environ.get("LD_LIBRARY_PATH", ""))
        # Run the one-copy path with exactly one registered CS before expanding to eight for UAW.
        for profile in (SINGLE, STANDARD, MINI):
            while len(disks) < len(profile.storage_hosts):
                _, logged = stack.enter_context(membership_cs(str(cs), addr))
                disks.add(logged(r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})"))
            wait_placement_disks(port, disks, lambda: None)
            acknowledged = 0
            for phase in profile.phases:
                epoch = int(time.time()) + 2
                limits = ["16" if phase.operation == "append" else "0"]
                tuning = profile.tuning
                limits += list(map(str, (tuning.sdk_workers, tuning.connections_per_disk, tuning.sdk_rpc_depth,
                                         tuning.sdk_memory_mib)))
                proc = subprocess.run([driver, phase.operation, addr, profile.mode, str(epoch), "2", "1", "1",
                                       str(phase.io_bytes), profile.protection, *limits, profile.transport],
                                      env=env, capture_output=True, text=True, timeout=45)
                assert proc.returncode == 0, (proc.stdout, proc.stderr)
                receipt = json.loads(proc.stdout)
                assert (receipt["phase"], receipt["io_bytes"]) == (phase.operation, phase.io_bytes)
                assert receipt["ops"] > 0 and receipt["errors"] == 0
                assert sum(receipt["bins_us"]) == sum(receipt["interval_ops"]) == receipt["ops"]
                if phase.operation == "append":
                    acknowledged = receipt["ops"] + receipt["late"]
                else:
                    assert receipt["published_blocks"] == acknowledged
                print(profile.mode, json.dumps(receipt), flush=True)


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
