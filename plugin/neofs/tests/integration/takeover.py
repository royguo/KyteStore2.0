"""Check stale NM eviction, colocated transactions, failback and a second loss."""
import signal
import subprocess
import time


def exercise_takeover(stack, stop, base, build, cluster, env, work):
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
        args = [*base, *placement, f"--lease-ms={ttl}", "--verify-on-open=on"]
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

    until("pause")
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
    primary.send_signal(signal.SIGCONT)
    assert primary.wait(timeout=15) == 1
    assert "NeoFS ownership lost" in first_log.read_text(errors="replace")
    resume("revive")
    until("replace")
    replacement, _ = start(0, 1)
    wait(lambda: both("NeoFS retiring"), "handoff to preferred NM")
    resume("replace")
    until("kill")
    for proc in (replacement, third):
        proc.kill()
        proc.wait(timeout=10)
    resume("kill")
    assert client.wait(timeout=65) == 0
