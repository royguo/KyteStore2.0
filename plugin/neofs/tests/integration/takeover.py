"""Check stale NM eviction, colocated transactions, failback and a second loss."""
from pathlib import Path
import json
import os
import signal
import subprocess
import time


def exercise_takeover(stack, stop, base, build, cluster, env, work, metrics_port, metrics):
    def wait(condition, description, seconds=50):
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            if condition():
                return
            time.sleep(0.1)
        raise AssertionError(f"timeout waiting for {description}")

    def start(slot, epoch=0):
        log = work / f"neofs-multi-{slot}-{epoch}.log"
        # Deliberately let the old MS grant outlive its CO ticket to test split ownership.
        ttl = 27000 if slot == 0 and not epoch else 5000
        placement = [f"--shard={slot},{slot+3}"] if slot == 2 else [f"--nm-id={slot}", "--nm-count=3"]
        # Leave only one Photon worker on the eventual sole owner. Local
        # participants and FIFO leaders must progress on that same worker.
        args = [*base, *placement, f"--lease-ms={ttl}", "--verify-on-open=on", "--cache-pages=0"]
        if slot == 1:
            args = ["--cpus=1" if str(a).startswith("--cpus=") else a for a in args]
            args.append(f"--metrics-port={metrics_port}")
        with log.open("w") as output:
            p = subprocess.Popen(args, env=env, stdout=output, stderr=output)
        stack.callback(stop, p)

        def joined():
            assert p.poll() is None, f"NM {slot} exited during join"
            return log.read_text(errors="replace").count("role=preferred") == 2

        wait(joined, f"NM {slot} recovery")
        return p, log

    primary, first_log = start(0)
    second, second_log = start(1)
    third, third_log = start(2)
    conflict = subprocess.run([*base, "--shard=3,4"], env=env, timeout=15, capture_output=True)
    assert conflict.returncode == 1 and b"NeoFS ready" not in conflict.stdout
    # Ensure every NM's cached view includes peers started after itself.
    time.sleep(3.5)
    client = subprocess.Popen([build / "neofs_takeover_cluster", cluster.address, work], env=env)
    stack.callback(stop, client)

    def until(phase):
        def active():
            assert client.poll() is None, f"client exited before {phase}"
            return (work / phase).exists()
        wait(active, phase)

    def resume(phase):
        (work / (phase + ".continue")).touch()

    # Measure the same surviving process after each round of mixed reads
    # and directory transactions. Include all OS threads, even unnamed ones.
    tasks = Path(f"/proc/{second.pid}/task")
    counts = []
    last_ticks = last_requests = 0
    budget = next(int(str(arg).split("=")[1]) for arg in base if str(arg).startswith("--cpus="))
    allowed = os.sched_getaffinity(second.pid)
    assert 0 < len(allowed) <= budget

    def sample(shards):
        nonlocal last_ticks, last_requests
        assert second.poll() is None
        snapshot = metrics()
        assert snapshot["kytestore_neofs_assigned_shards"] == shards
        assert snapshot["kytestore_neofs_nm_blob_io_threads"] == 1
        assert snapshot["kytestore_neofs_nm_blob_plugin_rejections_total"] == 0
        # The ownership coroutine stays live until shutdown. Count its
        # actual passes and maintenance calls, not coroutine destruction.
        ticks = snapshot["kytestore_neofs_nm_runtime_ticks_total"]
        assert ticks > last_ticks and snapshot["kytestore_neofs_nm_blob_plugin_tasks"] > 0
        assert snapshot["kytestore_neofs_nm_runtime_maintenance_total"] > 0
        last_ticks = ticks
        requests = snapshot["kytestore_neofs_nm_peer_runtime_requests_total"]
        assert requests > last_requests, "no incoming Peer requests reached the NM runtime"
        last_requests = requests
        controls = snapshot["kytestore_neofs_nm_blob_control_threads"]
        get = lambda name: snapshot["kytestore_neofs_nm_" + name]
        assert 0 < get("fifo_groups_total") <= get("fifo_requests_total")
        assert get("fifo_wait_us_total") >= 0 and get("publish_failures_total") == 0
        assert get("blob_inflight_rpcs_peak") <= get("blob_inflight_rpcs_limit")
        assert 0 < get("blob_memory_reserved_bytes") <= get("blob_memory_limit_bytes")
        handlers = snapshot["kytestore_neofs_nm_peer_workers"]
        assert snapshot["kytestore_neofs_nm_peer_callback_threads"] == 0
        assert 0 < snapshot["kytestore_neofs_nm_peer_peak_exchanges"] <= handlers
        assert snapshot["kytestore_neofs_nm_peer_dispatch_total"] > 0
        assert snapshot["kytestore_neofs_nm_peer_rejections_total"] == 0
        assert controls == 0 and handlers > 0 and snapshot["kytestore_neofs_nm_peer_active"] <= handlers
        threads = list(tasks.iterdir())
        # The CPU budget constrains aggregate execution. Management
        # and the monitoring threads can legitimately outnumber the CPUs.
        assert all(os.sched_getaffinity(int(t.name)) <= allowed for t in threads)
        counts.append(len(threads))
        print(f"NM pid={second.pid} shards={shards} threads={counts[-1]} cpus={len(allowed)} handlers={handlers} controls={controls} requests={requests} ticks={ticks}", flush=True)
        assert counts[-1] == counts[0], f"NM thread counts changed with ownership 2/3/2/6: {counts}"

    until("pause")
    sample(2)

    def diagnose():
        tool = Path(__file__).resolve().parents[2] / "tools/neofs_doctor.py"
        result = subprocess.run([tool, "--json", f"127.0.0.1:{metrics_port}"], capture_output=True,
                                text=True, timeout=6, env=env)
        assert result.returncode in (0, 1), (result.stdout, result.stderr)
        return json.loads(result.stdout)

    # A single scrape covers only two of six shards before takeover.
    partial = diagnose()
    assert partial["status"] == "degraded" and len(partial["missing"]) == 4
    primary.send_signal(signal.SIGSTOP)
    start_time = time.monotonic()

    def both(message):
        assert second.poll() is None and third.poll() is None
        return all(message in log.read_text(errors="replace") for log in (second_log, third_log))

    wait(lambda: both("NeoFS mount deferred"), "MS exclusion after CO expiration")
    for log in (second_log, third_log):
        assert "role=takeover" not in log.read_text(errors="replace")
    wait(lambda: both("role=takeover"), "temporary owners")
    print(f"two vacant shards recovered after {time.monotonic() - start_time:.2f}s with a 27s MS lease")
    resume("pause")
    until("revive")
    sample(3)
    primary.send_signal(signal.SIGCONT)
    assert primary.wait(timeout=15) == 1
    assert "NeoFS ownership lost" in first_log.read_text(errors="replace")
    resume("revive")
    until("replace")
    replacement, _ = start(0, 1)
    wait(lambda: both("NeoFS retiring"), "handoff to preferred NM")
    resume("replace")
    until("kill")
    sample(2)
    for proc in (replacement, third):
        proc.kill()
        proc.wait(timeout=10)
    resume("kill")
    until("alone")
    sample(6)
    # After the same NM acquires every lease, its shard-zero report must
    # converge without restarting the monitoring endpoint.
    # This fixture deliberately writes much more than its 4 KiB soft target.
    # It must report the overage independently of a successful handoff.
    wait(lambda: "space" in diagnose(), "complete diagnostics after takeover", 12)
    full = diagnose()
    assert full["issues"] == ["above soft capacity"], full
    assert full["space"]["user_bytes"] > full["space"]["capacity_bytes"] == 4096
    assert full["space"]["space_reported_shards"] == 6 and not full["failures"]
    print("Full diagnostics after takeover with only the expected capacity warning", flush=True)
    resume("alone")
    assert client.wait(timeout=65) == 0
