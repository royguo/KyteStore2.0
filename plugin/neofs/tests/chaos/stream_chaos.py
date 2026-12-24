"""Crash a stream producer and an NM at known acknowledged offsets, then drain GC."""
import subprocess
import time

from chaos_checks import OUTAGE_SECONDS


def exercise_streams(args, work, env, cluster, owners, start, event, diagnostics, inspect):
    def run(mode, timeout=120):
        path = work / f"client-{mode}.log"
        argv = [args.build.resolve() / "neofs_stream_soak", cluster.address, mode, str(args.stream_rounds),
                "limited" if args.limited else "normal"]
        with path.open("w") as trace, subprocess.Popen(argv, env=env, stdin=subprocess.PIPE, stdout=trace) as p:
            try:
                deadline = time.monotonic() + timeout
                paused = False
                while p.poll() is None:
                    if time.monotonic() > deadline:
                        raise RuntimeError(f"timed out during {mode}")
                    cluster.check_live()
                    if any(owner.poll() is not None for owner in owners.values()):
                        raise RuntimeError(f"unexpected owner exit during {mode}")
                    if mode in ("abandon", "resume", "interrupt", "retire") and not paused:
                        for line in path.read_text().splitlines():
                            if not line.startswith("paused "):
                                continue
                            paused = True
                            shard = int(line.split()[1])
                            if mode == "retire":
                                owners[shard].kill()
                                p.kill()
                                owners[shard].wait(timeout=5)
                                p.wait(timeout=5)
                                event(mode, shard=shard, released_bytes=int(line.split()[2]))
                                return
                            event(mode, shard=shard, uploaded_bytes=2 << 20)
                            if mode == "abandon":
                                p.kill()
                                p.wait(timeout=5)
                                return
                            owner = owners[shard]
                            owner.kill()
                            owner.wait(timeout=5)
                            if mode == "interrupt":
                                p.stdin.write(b"\n")  # Let the final range encounter the missing owner.
                                p.stdin.flush()
                            # Let both the Coordinator ticket and writer lease expire.
                            time.sleep(OUTAGE_SECONDS)
                            start(shard)
                            # The paused SDK checks its own cached route before resuming.
                            p.stdin.write(b"\n")
                            p.stdin.flush()
                    time.sleep(0.005 if mode in ("interrupt", "retire") and not paused else 0.1)
                if p.returncode != 0 or (mode in ("abandon", "resume", "interrupt", "retire") and not paused):
                    raise RuntimeError(f"{mode} failed, exit={p.returncode}, trace={path.read_text()[-400:]}")
                diagnostics()
                for line in path.read_text().splitlines():
                    parts = line.split()
                    if parts and parts[0] == "reconciled":
                        event("stream-reconciled", items=int(parts[1]), confirmed=int(parts[2]),
                              unknown=int(parts[3]), retried_missing=int(parts[4]))
                    if parts and parts[0] == "range-checks":
                        event("range-checks", verified=int(parts[1]))
                    if parts and parts[0] == "mix":
                        event("stream-mixed", ingested=int(parts[1]), concurrent_reads=int(parts[2]))
                    if parts and parts[0] == "drain":
                        event(mode, live=int(parts[1]), storage=int(parts[2]), pending=int(parts[3]),
                              skipped=int(parts[4]), fetched=int(parts[5]), copied=int(parts[6]),
                              sample_ms=int(parts[7]))
            finally:
                if p.poll() is None:
                    p.kill()
                    p.wait(timeout=10)

    run("abandon")
    run("resume")
    if args.interrupt_ingest:
        run("interrupt")
    run("mix", max(120, 12 * args.stream_rounds))
    run("drain", 200)
    if args.interrupt_reap:
        run("retire")
    # No open clients or in-memory catalog may be needed for verification.
    for owner in owners.values():
        if owner.poll() is None:
            owner.kill()
            owner.wait(timeout=5)
    time.sleep(OUTAGE_SECONDS)
    inspect("during_reap" if args.interrupt_reap else "before_restart")
    for shard in (0, 1):
        start(shard)
    if args.interrupt_reap:
        run("survivors", 200)
    run("verify")
    event("stream-complete", rounds=args.stream_rounds)
