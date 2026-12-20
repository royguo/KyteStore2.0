"""Run the public SDK against real Coordinator, MS, a SQL primary and 16 private SPDK AIO disks across 15 node identities."""
from contextlib import ExitStack
from pathlib import Path
import os
import re
import select
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time

from aio_image import create_image, physical_cpus, simulated_cpu_pool
from run_coordinator import TEST_CLUSTER_ID, call, wait_placement_disks, wait_ready


def main(ut, coordinator, ms, cs, scenario="full"):
    disk_policy = scenario == "disk-policy"
    # The unified runner gives single-node cases a shared identity path. Here each simulated node owns its YAML path.
    os.environ.pop("KYTE_NODE_CONFIG_DIR", None)
    os.environ.pop("KYTE_CPU_LOCK_FILE", None)
    with tempfile.TemporaryDirectory(prefix="blob-cluster.") as tmp, ExitStack() as resources:
        path = Path(tmp)

        def start(name, args, pipe=False):
            log = resources.enter_context((path / (name + ".log")).open("w+"))
            proc = subprocess.Popen(args, stdin=subprocess.PIPE if pipe else None,
                                    stdout=subprocess.PIPE if pipe else log, stderr=log, text=True)
            def stop():
                if proc.poll() is None:
                    proc.send_signal(signal.SIGCONT)
                    proc.terminate()
                    try:
                        proc.wait(10)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
            resources.callback(stop)
            return proc

        def watch(name, proc, expression):
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline:
                log = (path / (name + ".log")).read_text()
                if match := re.search(expression, log):
                    return match[1]
                if proc.poll() is not None:
                    raise RuntimeError(f"{name} exited {proc.returncode}: {log[-4000:]}")
                time.sleep(0.05)
            raise TimeoutError(f"{name}: {log[-4000:]}")

        subprocess.run([coordinator, "schema", "apply", f"--cluster-id={TEST_CLUSTER_ID}"], check=True)
        admin_token = path / "disk-admin"
        admin_token.write_text(secrets.token_hex(16) + "\n")
        coordinator_process = start("coordinator", [coordinator, "serve", "--port=0", f"--cluster-id={TEST_CLUSTER_ID}",
                            f"--disk-admin-token-file={admin_token}"])
        port = int(watch("coordinator", coordinator_process, r"listening (?:127\.0\.0\.1|0\.0\.0\.0) (\d+)"))
        wait_ready(port)
        addr = f"127.0.0.1:{port}"
        seeds = "--coordinator-endpoints=" + addr
        # A disconnected stderr collector must preserve the ordinary missing-schema status.
        read_end, write_end = os.pipe()
        os.close(read_end)
        with os.fdopen(write_end, "wb") as disconnected:
            check = subprocess.run([ms, "schema", "check", seeds], stderr=disconnected, timeout=10)
        assert check.returncode == 1, check.returncode
        # Exercise seed failover separately from the long writer recovery scenario.
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            offline = unused.getsockname()[1]
        seed_yaml = f"coordinator-endpoints:\n  - 127.0.0.1:{offline}\n  - {addr}\n"
        ms_config = path / "ms.yml"
        ms_config.write_text(f"coordinator-endpoints: [{addr}]\nlisten: 0.0.0.0\nadvertise-address: 127.0.0.1\nport: 0\n")
        subprocess.run([ms, "schema", "apply", "--config", ms_config, f"--coordinator-endpoints=127.0.0.1:{offline},{addr}"], check=True)
        for value in ("0", "257"):
            invalid = subprocess.run([ms, "serve", seeds, "--physical-max-inflight=" + value],
                                     capture_output=True, text=True, timeout=5)
            assert invalid.returncode == 2 and "physical-max-inflight" in invalid.stderr, invalid
        for value in ("0", "17"):
            invalid = subprocess.run([ms, "serve", seeds, "--physical-claim-workers=" + value],
                                     capture_output=True, text=True, timeout=5)
            assert invalid.returncode == 2 and "physical-claim-workers" in invalid.stderr, invalid
        for value in ("0", "86400001"):
            invalid = subprocess.run([ms, "serve", seeds, "--physical-claim-lease-ms=" + value],
                                     capture_output=True, text=True, timeout=5)
            assert invalid.returncode == 2, invalid
        for key, value in (("rpc-workers", "0"), ("rpc-workers", "129"), ("rpc-workers", "4294967304"),
                           ("metrics-log-interval-seconds", "86401")):
            invalid = subprocess.run([ms, "serve", seeds, f"--{key}={value}"], capture_output=True, text=True, timeout=5)
            assert invalid.returncode == 2 and key in invalid.stderr, invalid
        # The takeover driver waits 30 s for a writer. Allow several physical grants after a worker or disk is stopped.
        ms_args = [ms, "serve", f"--config={ms_config}", "--writer-group-window=0", "--session-lease-ms=6000",
                   "--physical-claim-lease-ms=2000",
                   "--unit-capacity-bytes=131072", "--redo-capacity-bytes=131250", "--missing-chunk-grace-ms=1200"]
        if disk_policy:
            ms_args.append("--placement-refresh-ms=100")
        # Keep the queue-based handoff and the disk-census handoff independently observable.
        # The private-grant phase starts the census on the same disks after the forced outages end.
        takeover_args = [*ms_args, "--inventory-interval-seconds=0", "--metrics-log-interval-seconds=1"]
        meta = start("ms", takeover_args)
        meta_port = watch("ms", meta, r"listening (?:127\.0\.0\.1|0\.0\.0\.0) (\d+)")
        deadline = time.monotonic() + 15
        while not call(port, ["DISCOVER", "", 0, 64])[7]:
            assert time.monotonic() < deadline and meta.poll() is None
            time.sleep(0.05)

        sdk_config = path / "sdk.yml"
        sdk_config.write_text(seed_yaml + "request-timeout-ms: 3000\n")
        subprocess.run([ut, "--case", "configured_sdk_probe", sdk_config], check=True, timeout=10)

        def check_summary(name, proc, workers):
            line = watch(name, proc, r"(event=ms_performance[^\n]*)")
            assert re.search(r"\binstance_id=[0-9a-f]{32}\b", line), line
            assert f"rpc_workers={workers}" in line.split(), line

        def check_depth(observed, expected_depth, claim_workers=1):
            assert f"kytestore_metaserver_physical_claim_workers {claim_workers}\n" in observed
            assert f"kytestore_metaserver_physical_inflight_limit {expected_depth}\n" in observed
            assert "kytestore_metaserver_physical_cached_disk_limit 128\n" in observed

        check_depth(subprocess.check_output([ms, "metrics", seeds, f"--endpoint=127.0.0.1:{meta_port}"],
                                            text=True), 128)
        driver = start("sdk", [ut, "--case", "blob_cluster_driver", addr, *(["disk-policy"] if disk_policy else [])], True)
        disks = {}

        disk_names = {}

        def check_live():
            for proc in (coordinator_process, meta, *disks.values()):
                if proc.poll() is not None:
                    raise RuntimeError(f"service {proc.args[0]} exited with {proc.returncode}")

        while True:
            assert select.select([driver.stdout], [], [], 60)[0], (path/"sdk.log").read_text()[-3000:]
            line = driver.stdout.readline().strip()
            if not line:
                code = driver.wait(10)
                if code:
                    log = (path/"sdk.log").read_text()
                    lines = [line for line in log.splitlines() if "photon:0" not in line]
                    for role in ("ms", "successor-ms", "coordinator"):
                        service_log = path / (role + ".log")
                        if service_log.exists():
                            lines.extend([role, *[msg for msg in service_log.read_text().splitlines()
                                                  if "photon:0" not in msg][-12:]])
                    raise AssertionError((code, "\n".join(lines[-65:])))
                if disk_policy:
                    metrics = subprocess.check_output([ms, "metrics", seeds], text=True)
                    assert re.search(r"kytestore_metaserver_offline_disk_checks_total [1-9]\d*", metrics)
                    return
                metrics = subprocess.check_output([ms, "metrics", seeds, f"--endpoint=127.0.0.1:{meta_port}"], text=True)
                sample = 'kytestore_metaserver_physical_work_attempts_total{operation="inspect_creation",outcome="complete"}'
                # The successor reports its own process counters after MS replacement.
                assert sample in metrics and metrics.endswith("# EOF\n")
                check_depth(metrics, 8, claim_workers=3)
                check_summary("successor-ms", meta, 3)
                break
            if line == "EMPTY":
                expected = set()
                disk_count = 4 if disk_policy else 16
                cpus = physical_cpus()
                for i in range(disk_count):
                    node = path / f"node{i % (3 if disk_policy else 15)}"
                    data = path / f"d{i}" / "data"
                    # Exercise the unmodified Blob API and the MS physical scheduler
                    # against both layouts. Nodes 1 and 2 have just one disk each.
                    multiple = len(cpus) >= 3 and i in (1, 2)
                    create_image(data, 128 if multiple else 64)
                    name = f"cs{i}"
                    config = path / f"{name}.yml"
                    # Emulated hosts have independent CPU reservations, including after restart.
                    node.mkdir(exist_ok=True)
                    # Spread independent hosts across the runner. CS chooses the extra disk's CPU on node 0.
                    owner = cpus[i % len(cpus)] if i < disk_count - 1 else "auto"
                    config.write_text(f"cpu-lock-file: {simulated_cpu_pool(node, name)}\ncpu: {owner}\n"
                                      f"coordinator-endpoints: [{addr}]\nport: 0\ndisk-data-dir: {data}\n"
                                      f"disk-meta-dir: {data.parent / 'data.meta'}\nnode-config-dir: {node / 'identity'}\n"
                                      f"spdk-memory-mib: {256 if multiple else 128}\n"
                                      f"heartbeat-interval-seconds: {1 if disk_policy else 10}\n")
                    args = [cs, "--config", config, "--format-spdk"]
                    if multiple:
                        args.extend(["--partition-count=3", "--rtc-workers=2"])
                    proc = start(name, args)
                    registered = watch(name, proc, r"registered (node=[0-9a-f]{32} disk=[0-9a-f]{32})")
                    node_id, disk = (field.split("=")[1] for field in registered.split())
                    expected.add((node_id, disk))
                    disk_names[disk] = name
                    disks[disk] = proc
                assert len(disks) == disk_count and len({node for node, _ in expected}) == disk_count - 1
                wait_placement_disks(port, expected, check_live)
            elif line.startswith("POLICY "):
                _, disk, mode = line.split()
                args = [str(Path(coordinator).with_name("admin_tool")), "disk-policy", "--coordinator", addr, "--disk", disk,
                        "--ip", "127.0.0.1", "--token-file", str(admin_token)]
                get = subprocess.check_output([*args, "--mode", mode], text=True, timeout=10)
                rev = re.search(r"revision=(\d+)", get)[1]
                assert f"mode={mode} " in subprocess.check_output(args, text=True, timeout=10)
                watch(disk_names[disk], disks[disk], rf"(event=disk_policy_applied disk={disk} mode={mode} revision={rev}\b)")
            elif line in ("PAUSE_CONTROL", "RESUME_CONTROL"):
                sig = signal.SIGSTOP if line == "PAUSE_CONTROL" else signal.SIGCONT
                for proc in (meta, coordinator_process):
                    proc.send_signal(sig)
            elif line == "STOP_ALL_UNITS" or line.startswith(("STOP_UNIT ", "STOP_UNITS ")):
                damaged = list(disks.values()) if line == "STOP_ALL_UNITS" else [disks[disk] for disk in line.split()[1:]]
                for proc in damaged:
                    proc.send_signal(signal.SIGSTOP)
            elif line.startswith("RESUME_EXCEPT "):
                held = disks[line.split()[1]]
                assert held in damaged
                for proc in damaged:
                    if proc is not held:
                        proc.send_signal(signal.SIGCONT)
                damaged = [held]
            elif line == "RESUME_UNIT":
                for proc in damaged:
                    proc.send_signal(signal.SIGCONT)
            elif line == "START_CREATING":
                creating = start("creating-writer", [ut, "--case", "blob_cluster_driver", addr, "creating-writer"])
            elif line == "STOP_CREATING":
                assert creating.poll() is None
                creating.kill()
                creating.wait(5)
            elif line == "LOSE_WRITER":
                # EC 8+3 with redo needs enough distinct eligible nodes again after the previous outage.
                wait_placement_disks(port, expected, check_live)
                writer = start("lost-writer", [ut, "--case", "blob_cluster_driver", addr, "lost-writer"], True)
                writer_log = path / "lost-writer.log"
                assert select.select([writer.stdout], [], [], 35)[0], writer_log.read_text()[-4000:]
                arm = writer.stdout.readline().strip().split()
                assert len(arm) == 2 and arm[0] == "ARM", (arm, writer_log.read_text()[-4000:])
                missing = disks[arm[1]]
                meta.send_signal(signal.SIGSTOP)
                writer.stdin.write("continue\n")
                writer.stdin.flush()
                assert select.select([writer.stdout], [], [], 15)[0]
                assert writer.stdout.readline().strip() == "ACK", (path / "lost-writer.log").read_text()[-1000:]
                writer.kill()
                writer.wait(5)
                missing.send_signal(signal.SIGSTOP)
                meta.send_signal(signal.SIGCONT)
            elif line == "REPLACE_MS":
                observed = subprocess.check_output([ms, "metrics", seeds, f"--endpoint=127.0.0.1:{meta_port}"], text=True)
                assert re.search(r'inspect_creation",outcome="complete"\} [1-9]\d*', observed)
                assert re.search(r'inspect_creation",outcome="retry"\} [1-9]\d*', observed)
                check_summary("ms", meta, 8)
                meta.kill()
                meta.wait(5)
                meta = start("successor-ms", [*takeover_args, "--physical-max-inflight=8",
                                               "--physical-claim-workers=3", "--rpc-workers=3"])
                meta_port = watch("successor-ms", meta, r"listening (?:127\.0\.0\.1|0\.0\.0\.0) (\d+)")
                watch("successor-ms", meta, r"MetaServer bound cluster_id=(\d+)")
            elif line == "RETURN_FROZEN_DISK":
                missing.send_signal(signal.SIGCONT)
            else:
                raise AssertionError(line)
            print(line, flush=True)
            driver.stdin.write("continue\n")
            driver.stdin.flush()

        # Exercise the default adaptive-grant path on the same real disks and PostgreSQL catalog. Fix the MS endpoint so
        # an existing Coordinator membership entry leads to the new process immediately.
        meta.terminate()
        meta.wait(10)
        private_args = [arg for arg in ms_args if not arg.startswith("--writer-group-window=")] + [f"--port={meta_port}"]
        # A returning disk can have a failed page from the previous, longer inventory cadence.
        meta = start("private-ms", [*private_args, "--writer-group-disk-reuse=1", "--inventory-interval-seconds=1",
                                    "--metrics-log-interval-seconds=0"])
        watch("private-ms", meta, r"MetaServer bound cluster_id=(\d+)")
        for mode in ("private-groups", "private-writer", "private-takeover", "private-writer-empty",
                     "private-takeover-empty"):
            child = start(mode, [ut, "--case", "blob_cluster_driver", addr, mode], mode != "private-groups")
            if mode.startswith("private-writer"):
                assert select.select([child.stdout], [], [], 35)[0]
                ack = child.stdout.readline().strip().split()
                assert len(ack) == 2 and ack[0] == "ACK_PRIVATE", (path / (mode + ".log")).read_text()[-4000:]
                child.kill()
                child.wait(5)
                missing = disks[ack[1]]
                missing.send_signal(signal.SIGSTOP)
                continue
            if mode.startswith("private-takeover"):
                # The old disk stays paused across both checks. First prove autonomous MS publication,
                # then independently acquire a writer and verify every acknowledged byte through the SDK.
                for expected in ("FENCED_PRIVATE", "RECOVERED_PRIVATE"):
                    ready = select.select([child.stdout], [], [], 50)[0]
                    observed = child.stdout.readline().strip() if ready else None
                    assert observed == expected, (expected, observed, (path / (mode + ".log")).read_text()[-4000:],
                                                  (path / "private-ms.log").read_text()[-4000:])
                    if expected == "FENCED_PRIVATE":
                        child.stdin.write("continue\n")
                        child.stdin.flush()
                missing.send_signal(signal.SIGCONT)
                child.stdin.write("continue\n")
                child.stdin.flush()
            # Private Groups checks two complete inventories for each of three layouts. Each walk owns its deadline.
            if child.wait(150 if mode == "private-groups" else 45):
                raise AssertionError((mode, (path / (mode + ".log")).read_text()[-4000:],
                                      (path / "private-ms.log").read_text()[-4000:]))

        metrics = subprocess.check_output([ms, "metrics", seeds, f"--endpoint=127.0.0.1:{meta_port}"], text=True)
        check_depth(metrics, 128)
        assert "event=ms_performance" not in (path / "private-ms.log").read_text()


if __name__ == "__main__":
    main(*sys.argv[1:])
