"""Exercise two SDK clients across repeated writer failures and a cold restart of both shards."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / "tests/chaos"), str(ROOT / "tests/ut/integration")]
from co_link import CoordinatorLink
from cluster_chaos import Cluster
from postgres_fixture import private_database
from temporary_postgres import TemporaryPostgres
from chaos_checks import (OUTAGE_SECONDS, check_fencing, check_gc_sample, check_inspection, check_ms_exit, check_quiet, check_verified,
                          ms_options, progress, schedule)


def stop(p):
    if p.poll() is not None:
        return
    p.send_signal(signal.SIGCONT)
    p.terminate()
    try:
        p.wait(10)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()


def exercise(args, work):
    with ExitStack() as stack:
        env = stack.enter_context(private_database(stack.enter_context(TemporaryPostgres()).env))
        cluster = Cluster(args.core.resolve(), env, work, work, disk_count=4, second_metaserver=False,
                          disk_options=("--dashboard-port=0", "--metrics-interval-seconds=1") if args.discard_gc else (),
                          default_chunks=True, image_mib=args.disk_mib, ms_options=ms_options(args.plan))
        stack.callback(cluster.close)
        cluster.bootstrap()
        budget = ["--cpus=2" if args.limited else "--cpus=4", "--memory-mib=1024"]
        if args.fuse_coherence:
            from fuse_coherence import exercise_fuse
            return exercise_fuse(args, stack, work, env, cluster, budget, stop)
        if args.transactions:
            from transaction_recovery import exercise_transactions
            return exercise_transactions(args, stack, work, env, cluster, budget, stop)
        if args.shard_handoff or args.read_failover:
            from shard_handoff import exercise_handoff
            return exercise_handoff(args, stack, work, env, cluster, budget, stop)
        if args.shard_isolation:
            from shard_isolation import exercise_isolation
            return exercise_isolation(args, stack, work, env, cluster, budget, stop)
        subprocess.run([args.build.resolve() / "neofs_metaserver", "mkfs", "--coordinator=" + cluster.address, *budget,
                        "--shards=2", f"--segment-bytes={args.segment_bytes}",
                        f"--segments={args.segments}"],
                       env=env, check=True, timeout=45, stdout=subprocess.DEVNULL)
        output = stack.enter_context(args.report.open("x")) if args.report else sys.stdout
        origin = time.monotonic()
        owners = {}
        metrics_ports = {}
        logs = {}
        epoch = [0, 0]
        links = {f.shard: None for f in args.plan if f.action in ("co_partition", "co_reply")}
        for shard in links:
            links[shard] = stack.enter_context(CoordinatorLink(cluster.ports["coordinator"]))

        def event(name, **kwargs):
            print(json.dumps(dict(event=name, seconds=round(time.monotonic() - origin, 3), **kwargs)),
                  file=output, flush=True)

        def start(shard):
            log = work / f"neofs-{shard}-{epoch[shard]}.log"
            epoch[shard] += 1
            address = links[shard].address if shard in links else cluster.address
            argv = [args.build.resolve() / "neofs_metaserver", "--coordinator=" + address, *budget,
                    "--shards=2", "--takeover=off", f"--shard={shard}", "--lease-ms=5000", f"--cache-pages={args.cache_pages}",
                    f"--segment-bytes={args.segment_bytes}", f"--segments={args.segments}", f"--deltas={args.deltas}", "--verify-on-open=on"]
            if args.discard_gc:
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    metrics_ports[shard] = sock.getsockname()[1]
                argv.extend(["--space-report-ms=1000", f"--metrics-port={metrics_ports[shard]}"])
            before = time.monotonic()
            with log.open("w") as f:
                p = subprocess.Popen(argv, env=env, stdout=f, stderr=f)
            stack.callback(stop, p)
            logs[p.pid] = log
            while time.monotonic() < before + 30 and p.poll() is None:
                messages = log.read_text(errors="replace")
                if "NeoFS ready" in messages:
                    retries = [line for line in messages.splitlines()
                               if line.startswith(("NeoFS startup namespace=", "NeoFS superblock read namespace="))]
                    if retries:
                        event("discovery_retry", shard=shard, details=retries)
                    owners[shard] = p
                    event("ready", shard=shard, epoch=epoch[shard], startup_ms=round(1000 * (time.monotonic()-before)))
                    return
                time.sleep(0.05)
            raise RuntimeError(f"shard {shard} failed to start, exit {p.poll()}")

        def inspect(point):
            cluster.check_live()
            cmd = [args.build.resolve() / "neofs_fsck", "--coordinator=" + cluster.address, *budget]
            check = subprocess.run(cmd, capture_output=True, text=True, timeout=180, env=env)
            if not check.stdout.strip():
                raise RuntimeError(f"fsck exited {check.returncode}: {check.stderr[-400:]}")
            row = json.loads(check.stdout.strip().splitlines()[-1])
            event("fsck", point=point, code=check.returncode, **row)
            check_inspection(check.returncode, row, point == "live", point == "abandoned")
            if point == "during_reap" and row.get("retired") != 1:
                raise RuntimeError(f"missed interrupted retirement: {row}")
            if point == "offline" and args.interrupt_reap and row.get("retired") != 0:
                raise RuntimeError(f"retirement did not drain after restart: {row}")

        def finish(**summary):
            # Verify refusal with active leases, then check both published
            # images independently of the public SDK and NM's volatile state.
            inspect("live")
            for owner in owners.values():
                if owner.poll() is not None:
                    raise RuntimeError("lost an owner before offline verification")
                stop(owner)
                if owner.returncode:
                    raise RuntimeError("unclean shutdown before offline verification")
            inspect("offline")
            event("passed", **summary)

        client_log = work / "client.jsonl"
        oracle = work / "verified.state"

        def launch(duration):
            with client_log.open("a") as trace:
                p = subprocess.Popen([args.build.resolve() / "neofs_soak", cluster.address, str(duration),
                                      str(args.per_mille), str(args.seed), oracle, "mixed" if args.mixed else "single",
                                      *(["--limited"] if args.limited else [])], env=env, stdout=trace)
            stack.callback(stop, p)
            return p

        # Include recovery evidence without exporting paths, names, payloads or storage logs.
        positions = {}

        def diagnostics():
            for shard, proc in owners.items():
                with logs[proc.pid].open(errors="replace") as log:
                    log.seek(positions.get(proc.pid, 0))
                    while True:
                        line = log.readline()
                        if not line.endswith("\n"):
                            break
                        positions[proc.pid] = log.tell()
                        if line.startswith("NeoFS gc "):
                            check_gc_sample(line, shard)
                        if line.startswith(("NeoFS recovered ", "NeoFS recovering ", "NeoFS lease lost ",
                                            "NeoFS recovery_wait ", "NeoFS recovery_stage ", "NeoFS publish failed ",
                                            "NeoFS gc ", "NeoFS gc_discard ", "NeoFS gc_sweep ", "NeoFS gc_snapshot ")):
                            event("owner", shard=shard, epoch=epoch[shard], diagnostic=line.strip())

        read_offset = 0
        recent = {}

        def consume():
            nonlocal read_offset
            diagnostics()
            with client_log.open() as f:
                f.seek(read_offset)
                while True:
                    line = f.readline()
                    if not line.endswith("\n"):
                        break
                    row = json.loads(line)
                    recent[row["phase"]] = row
                    print(line, end="", file=output, flush=True)
                    read_offset = f.tell()

        def check(up, duration):
            until = time.monotonic() + duration
            while True:
                consume()
                cluster.check_live()
                if load.poll() is not None:
                    raise RuntimeError(f"workload stopped early, exit {load.returncode}")
                for i in up:
                    if owners[i].poll() is not None:
                        raise RuntimeError(f"shard {i} stopped unexpectedly")
                left = until - time.monotonic()
                if left <= 0:
                    return
                time.sleep(min(0.25, left))

        event("parameters", duration=args.seconds, interval=args.interval, seed=args.seed,
              per_mille=args.per_mille, cache_pages=args.cache_pages, segment_bytes=args.segment_bytes,
              segments=args.segments, deltas=args.deltas, mixed=args.mixed, limited=args.limited,
              faults=args.faults, ms_options=cluster.ms_options, outage_seconds=OUTAGE_SECONDS,
              jitter_ms=args.jitter_ms, disk_mib=args.disk_mib)
        start(0)
        start(1)
        if args.discard_gc:
            from discard_chaos import exercise_discard
            exercise_discard(args, env, cluster, owners, start, event, diagnostics, inspect, metrics_ports)
            finish(discard_gc=True)
            return
        if args.writer_rounds:
            from writer_chaos import exercise_writers
            files = exercise_writers(args, work, env, cluster, owners, start, event, diagnostics, inspect)
            finish(writer_rounds=args.writer_rounds, cold_files=files)
            return
        if args.stream_rounds:
            from stream_chaos import exercise_streams
            exercise_streams(args, work, env, cluster, owners, start, event, diagnostics, inspect)
            finish(stream_rounds=args.stream_rounds)
            return
        load = launch(args.seconds)
        timeout = time.monotonic() + 60
        while "ready" not in recent:
            check([0, 1], 0.2)
            if time.monotonic() > timeout:
                raise RuntimeError("initial population timed out")
        begin = time.monotonic()

        def traffic(up, deadline, action):
            # Two fresh progress reports exclude completions from before injection.
            previous = recent.get("progress", {}).get("ms", -1)
            first = None
            while time.monotonic() < deadline:
                check(up, 0.15)
                row = recent.get("progress")
                if not row or row["ms"] <= previous:
                    continue
                if first is None:
                    first = row
                    continue
                gains = progress(first, row, up, args.mixed, args.per_mille)
                if gains:
                    event(action, progress=gains, sample_ms=row["ms"] - first["ms"])
                    return
            raise RuntimeError(f"{action} failed for shards {up}, progress before={first}, after={recent.get('progress')}")

        def expire(unaffected):
            # Wait across both expirations. During this whole interval no replacement
            # exists, so the other shard must advance on its own.
            deadline = time.monotonic() + OUTAGE_SECONDS
            if unaffected:
                traffic(unaffected, deadline, "continued")
            # Sample after the 5 s MS lease plus time for in-flight replies.
            check(unaffected, max(0, deadline - time.monotonic() - 3))
            before = recent.get("progress")
            check(unaffected, max(0, deadline - time.monotonic()))
            after = recent.get("progress")
            offline = sorted({0, 1} - set(unaffected))
            check_quiet(before, after, offline)
            event("quiescent", shards=offline, sample_ms=after["ms"] - before["ms"])

        def crash_owner(shard):
            proc = owners[shard]
            proc.kill()
            if proc.wait(10) != -signal.SIGKILL:
                raise RuntimeError(f"shard {shard} died before injection")

        def check_exit(shard, proc, outage_offset=None):
            if proc.wait(timeout=20) != 1:
                raise RuntimeError(f"expired owner {shard} failed to stop cleanly")
            with logs[proc.pid].open("rb") as log:
                log.seek(outage_offset or 0)
                text = log.read().decode(errors="replace")
            if outage_offset is not None and args.per_mille:
                kind, reason = check_ms_exit(text, shard)
            else:
                kind, reason = "fenced", check_fencing(text, shard)
            event(kind, shard=shard, reason=reason)

        def inject(fault):
            nonlocal disk_index
            shard, action = fault.shard, fault.action
            old = owners[shard]
            if action in ("co_partition", "co_reply"):
                link = links[shard]
                event(action, shard=shard)
                link.cut("request" if action == "co_partition" else "reply")
                # Only this NM loses its CO path. MS and the four CSs stay up.
                # A transient lost reply must be retryable under the same grant.
                if action == "co_reply":
                    if not link.dropped.wait(6):
                        raise RuntimeError("no CO reply within two renewal intervals")
                    link.restore()
                    check([0, 1], OUTAGE_SECONDS)
                else:
                    deadline = time.monotonic() + OUTAGE_SECONDS
                    traffic([1 - shard], deadline, "continued")
                    check([1 - shard], max(0, deadline - time.monotonic()))
                    check_exit(shard, old)
                    before = recent.get("progress")
                    check([1 - shard], 3)
                    check_quiet(before, recent.get("progress"), [shard])
                    link.restore()
                    start(shard)
                event("co_restored", shard=shard)
            elif action == "disk":
                disk = cluster.disks[disk_index % len(cluster.disks)]
                disk_index += 1
                event("disk", victim=disk)
                cluster.crash(disk)
                traffic([0, 1], time.monotonic() + 9, "continued")
                cluster.start(disk)
                cluster.ready(disk)
                event("disk_ready", victim=disk)
            elif action == "ms":
                # The owners must fail closed when they can no longer renew.
                offsets = [logs[owners[i].pid].stat().st_size for i in (0, 1)]
                event("ms")
                cluster.crash("ms")
                expire([])
                cluster.start("ms")
                cluster.ready("ms")
                for i in (0, 1):
                    check_exit(i, owners[i], offsets[i])
                for i in (0, 1):
                    start(i)
            elif action == "both":
                event("both")
                for i in (0, 1):
                    crash_owner(i)
                expire([])
                for i in (0, 1):
                    start(i)
            else:
                event(action, shard=shard)
                if action == "restart":
                    old.terminate()
                    if old.wait(12) != 0:
                        raise RuntimeError(f"graceful stop failed on shard {shard}")
                else:
                    if action == "pause":
                        old.send_signal(signal.SIGSTOP)
                    else:
                        crash_owner(shard)
                    expire([1 - shard])
                start(shard)
                if action == "pause":
                    old.send_signal(signal.SIGCONT)
                    check_exit(shard, old)
            traffic([0, 1], time.monotonic() + 12, "recovered")

        disk_index = 0
        for fault in args.plan:
            check([0, 1], max(0, begin + fault.offset - time.monotonic()))
            inject(fault)
        event("injections_complete", count=len(args.plan))

        while load.poll() is None:
            consume()
            cluster.check_live()
            for shard, proc in owners.items():
                if proc.poll() is not None:
                    raise RuntimeError(f"shard {shard} stopped during final checks")
            if time.monotonic() > begin + args.seconds + 90:
                raise RuntimeError("verification timed out")
            time.sleep(0.25)
        consume()
        if load.returncode or "verified" not in recent:
            raise RuntimeError(f"live verification failed, exit {load.returncode}")
        check_verified(recent["verified"], args.mixed, args.per_mille, bool(args.plan))
        if args.plan:
            for i in (0, 1):
                crash_owner(i)
            event("both_killed")
            time.sleep(OUTAGE_SECONDS)
        else:
            for owner in owners.values():
                stop(owner)
        inspect("before_restart")
        start(0)
        start(1)
        rc = launch(0).wait(timeout=90)
        consume()
        if rc or "reopened" not in recent:
            raise RuntimeError("recovered state differs from the external reference")
        cluster.check_live()
        if any(owner.poll() is not None for owner in owners.values()):
            raise RuntimeError("owner stopped during cold verification")
        finish(faults=len(args.plan))


def main():
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--build", type=Path, default=ROOT / "plugin/neofs/build")
    parser.add_argument("--seconds", type=int, default=75)
    parser.add_argument("--interval", type=int, default=32, help="time between faults, zero for no faults")
    parser.add_argument("--faults", default="kill,pause,pause,kill",
                        help="cycle of kill,pause,both,restart,ms,disk,co_partition,co_reply")
    parser.add_argument("--jitter-ms", type=int, default=0, help="seeded extra delay before each fault, up to 2000 ms")
    parser.add_argument("--limited", action="store_true", help="limit each owner and the SDK process to 2 CPUs and 1 GiB")
    parser.add_argument("--cache-pages", type=int, default=128)
    parser.add_argument("--segment-bytes", type=int, default=8 << 20)
    parser.add_argument("--segments", type=int, default=4)
    parser.add_argument("--disk-mib", type=int, default=1024)
    parser.add_argument("--deltas", choices=("on", "off"), default="on")
    parser.add_argument("--interrupt-reap", action="store_true",
                        help="kill the owner mid-retirement and verify hard links and a reused name after restart")
    parser.add_argument("--interrupt-ingest", action="store_true",
                        help="also kill an owner with concurrent imports pending and reconcile all names")
    parser.add_argument("--read-failover", choices=("off", "on", "healthy"),
                        help="continuous reads with takeover off, on, or without a fault")
    parser.add_argument("--read-reference", type=Path,
                        help="alternate two compatible reader binaries on the same cluster with --read-failover healthy")
    parser.add_argument("--read-workers", type=int, default=0, help="read queue coroutines for --read-failover")
    parser.add_argument("--caller-retry", action="store_true",
                        help="retry transient reads in the test application for up to 15 seconds")
    parser.add_argument("--transactions", choices=("slot", "handoff", "visibility", "acknowledged"),
                        help="isolate an edit participant or crash the coordinator during cross-shard edits")
    parser.add_argument("--fuse-coherence", action="store_true",
                        help="two live Linux mounts across failover and a cold NM restart")
    parser.add_argument("--shard-handoff", action="store_true",
                        help="withdraw one position on two live NMs, verify cold takeover and preferred handback")
    parser.add_argument("--shard-isolation", action="store_true",
                        help="lose individual MS grants while two sibling shards serve IO in the same NM")
    parser.add_argument("--writer-rounds", type=int, default=0,
                        help="exercise asynchronous writers, publication failures, takeover and cold verification")
    parser.add_argument("--discard-gc", action="store_true",
                        help="truncate a shared Data Blob, verify replica UNMAP and cold restart (64 MiB segments)")
    parser.add_argument("--stream-rounds", type=int, default=0,
                        help="run the large-file kill, resume, concurrent read and GC test instead of timed faults")
    parser.add_argument("--mixed", action="store_true", help="include batch reads, creates, ingests, overwrites, renames, deletes and live pagination")
    parser.add_argument("--per-mille", type=int, default=10, help="mutation probability per thousand attempts")
    parser.add_argument("--seed", type=int, default=192)
    parser.add_argument("--report", type=Path, help="new JSON lines report, defaults to stdout")
    args = parser.parse_args()
    if args.read_reference and (args.read_failover != "healthy" or not args.read_reference.is_file()
                                or args.caller_retry or args.read_workers):
        parser.error("read-reference needs an existing driver and --read-failover healthy with default settings")
    if args.read_workers and (not args.read_failover or not 1 <= args.read_workers <= 32):
        parser.error("read-workers requires --read-failover and a value in 1..32")
    if args.caller_retry and args.read_failover not in ("off", "on"):
        parser.error("caller-retry requires --read-failover off or on")
    if args.discard_gc:
        args.segment_bytes = 64 << 20
    dedicated = (args.discard_gc, args.transactions, args.read_failover, args.shard_handoff, args.shard_isolation,
                 args.writer_rounds, args.stream_rounds, args.fuse_coherence)
    if sum(map(bool, dedicated)) > 1:
        parser.error("choose one dedicated fault scenario")
    if not 0 <= args.writer_rounds <= 16 or (args.writer_rounds and
            (args.stream_rounds or not 1 << 20 <= args.segment_bytes <= 4 << 20)):
        parser.error("use 1..16 writer rounds, 1..4 MiB segments and no stream rounds")
    if args.interrupt_reap and not args.stream_rounds:
        parser.error("--interrupt-reap requires --stream-rounds")
    if args.interrupt_ingest and not args.stream_rounds:
        parser.error("--interrupt-ingest requires --stream-rounds")
    if not 0 <= args.stream_rounds <= 10000:
        parser.error("choose --stream-rounds in [0, 10000]")
    if not 0 <= args.per_mille <= 1000:
        parser.error("choose --per-mille in [0, 1000]")
    try:
        args.plan = [] if any(dedicated) else schedule(args.seconds, args.interval, args.faults.split(","),
                                                      args.seed, args.jitter_ms)
    except ValueError as error:
        parser.error(str(error))
    if args.report and args.report.exists():
        parser.error("choose a new report path")
    with tempfile.TemporaryDirectory(prefix="neofs-soak-") as tmp:
        try:
            exercise(args, Path(tmp))
        except BaseException:
            for path in sorted(Path(tmp).glob("*.log")):
                lines = path.read_text(errors="replace").splitlines()
                events = [line for line in lines if "NeoFS " in line or "ERROR" in line or "WARN" in line or "failed" in line]
                if events:
                    print(path.name, "\n".join(events[-12:])[-1400:], file=sys.stderr)
            raise


if __name__ == "__main__":
    main()
