"""Inject faults at the boundary between a CS acknowledgement and NM publication."""
from contextlib import ExitStack
import os
import signal
import subprocess
import time

from chaos_checks import OUTAGE_SECONDS


def exercise_writers(args, work, env, cluster, owners, start, event, diagnostics, inspect):
    binary = args.build.resolve() / "neofs_writer_chaos"
    serial = 0
    verified = []

    def launch(stack, task, seed, shard):
        nonlocal serial
        serial += 1
        control = work / f"writer-{serial}"
        control.mkdir()
        with (work / f"writer-{serial}-{task}.log").open("w") as log:
            p = subprocess.Popen([binary, cluster.address, control, task, str(seed), str(shard)], env=env,
                                 stdout=log, stderr=log)

        def cleanup():
            if p.poll() is None:
                p.kill()
                p.wait(5)

        stack.callback(cleanup)
        return p, control

    def wait_marker(workers, name, seconds):
        until = time.monotonic() + seconds
        while not all((d / name).exists() for _, d in workers):
            for p, d in workers:
                if p.poll() is not None or time.monotonic() > until:
                    raise RuntimeError(f"{d.name} failed waiting for {name}, exit={p.poll()}")
            time.sleep(.005)

    def complete(workers, timeout=100):
        for p, d in workers:
            if p.wait(timeout) != 0:
                raise RuntimeError(f"{d.name} failed, exit={p.returncode}")

    def run(mode, seed, victim, count=1):
        with ExitStack() as stack:
            clients = [launch(stack, mode, seed + i, victim) for i in range(count)]
            complete(clients)
        cluster.check_live()
        diagnostics()

    def restart(shards, point="before_restart"):
        diagnostics()
        for shard in shards:
            owners[shard].kill()
            owners[shard].wait(5)
        time.sleep(OUTAGE_SECONDS)
        if len(shards) == 2:
            inspect(point)
        for shard in shards:
            start(shard)

    for cycle in range(args.writer_rounds):
        shard = cycle % 2
        base = args.seed + 16 * cycle
        for index, action in enumerate(("barrier", "sdk", "lost", "both", "ms")):
            count = 2 if action in ("sdk", "both") else 1
            seed = base + index * 3
            mode = "kill" if count == 2 else action
            with ExitStack() as stack:
                writers = [launch(stack, mode, seed + i, shard) for i in range(count)]
                wait_marker(writers, "ready", 30)
                # With the append lease and CS placement already warm, a paused MS
                # should hold the length sync, not the preceding data append.
                owner = cluster.live["ms"] if action == "ms" else owners[shard]
                owner.send_signal(signal.SIGSTOP)
                if not os.WIFSTOPPED(os.waitpid(owner.pid, os.WUNTRACED)[1]):
                    raise RuntimeError("service exited before the publication boundary")
                try:
                    for _, d in writers:
                        (d / "go").touch()
                    wait_marker(writers, "appended", 4)
                    event("cs_ack", shard=shard, cycle=cycle, action=action, writers=count)
                    if mode == "kill":
                        for p, _ in writers:
                            p.kill()
                            if p.wait(5) != -signal.SIGKILL:
                                raise RuntimeError("writer escaped the crash point")
                    else:
                        if action in ("barrier", "lost"):
                            wait_marker(writers, "overlapped", 3)
                            event("append_during_publish", shard=shard, cycle=cycle, action=action)
                        wait_marker(writers, "syncing", 3)
                        time.sleep(.05)
                        if any((d / "returned").exists() for _, d in writers):
                            raise RuntimeError("barrier completed while the metadata service was stopped")
                        if action == "barrier":
                            wait_marker(writers, "independent", 1)
                            wait_marker(writers, "neighbor", 3)
                            event("append_during_fsync", shard=shard, cycle=cycle)
                    if action == "both":
                        # No SDK or owner remains. The checker must see both
                        # grants before normal recovery gets to fence them.
                        restart([0, 1], "abandoned")
                    elif action == "lost":
                        restart([shard])
                        for _, d in writers:
                            (d / "replaced").touch()
                finally:
                    if owner.poll() is None:
                        owner.send_signal(signal.SIGCONT)
                if mode != "kill":
                    complete(writers, 45)
            run("recover", seed, shard, count)
            verified.extend((seed + i, shard, "cold") for i in range(count))
            if action == "barrier":
                run("cold", seed, 1 - shard)
                verified.append((seed, 1 - shard, "cold"))
            event("writer_verified", action=action, shard=shard, writers=count, cycle=cycle)
        run("rollover", base + 15, shard)
        verified.append((base + 15, shard, "rollover-check"))
        event("rollover", shard=shard, cycle=cycle)
    # Check all generations again after losing both NM processes. Successful
    # reads from the original SDK or an in-memory NM index are insufficient.
    restart([0, 1])
    for seed, shard, task in verified:
        run(task, seed, shard)
    return len(verified)
