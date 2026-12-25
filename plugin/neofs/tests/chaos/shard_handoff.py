"""Keep three NMs alive as one MS grant fails. Never edit the CO or MS database."""
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
import time

from chaos_checks import check_inspection, check_reads

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import neofs_doctor


def read_rows(path):
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.startswith('{"event":')]
    reads = [row for row in rows if row["event"] == "reads"]
    expected = {(shard, op) for shard in (1, 4) for op in ("ReadFile", "PReadAsync", "PReadBatchAsync")}
    if len(reads) != len(expected) or {(r["shard"], r["api"]) for r in reads} != expected:
        raise RuntimeError(f"missing read results in {path}")
    client, = [row for row in rows if row["event"] == "client"]
    return reads, client


def compare_readers(args, work, cluster, env, event):
    """Keep the same three NMs and files for both SDKs. Alternate order to limit warm-cache bias."""
    current = args.build.resolve() / "neofs_read_failover"
    reference = args.read_reference.resolve()
    duration = 8
    for run, tag in enumerate(("reference", "current", "current", "reference") * 3):
        driver = reference if tag == "reference" else current
        log = work / f"read-{run}.log"
        with log.open("w") as output:
            subprocess.run([driver, cluster.address, "default", str(duration), "reuse" if run else "create"],
                           cwd=work, env=env, stdout=output, stderr=output, timeout=duration + 30, check=True)
        reads, stats = read_rows(log)
        if any(r["errors"] or r.get("sdk_errors") for r in reads):
            raise RuntimeError(f"non-healthy comparison {reads} {stats}")
        event("paired", run=run, sdk=tag, duration=duration, reads=reads, client=stats)
        cluster.check_live()


def exercise_handoff(args, stack, work, env, cluster, budget, stop):
    output = stack.enter_context(args.report.open("x")) if args.report else sys.stdout
    build = args.build.resolve()
    start = time.monotonic()
    common = ["--coordinator=" + cluster.address, *budget]
    geometry = ["--shards=6", f"--segment-bytes={args.segment_bytes}", f"--segments={args.segments}"]
    client = [build / "neofs_handoff_client", cluster.address]
    nodes, endpoints, names = {}, {}, {}

    def event(name, **kwargs):
        print(json.dumps(dict(event=name, seconds=round(time.monotonic() - start, 3), **kwargs)), file=output, flush=True)

    def launch(label, argv):
        with (work / f"{label}.log").open("w") as log:
            proc = subprocess.Popen(argv, cwd=work, env=env, stdout=log, stderr=log)
        stack.callback(stop, proc)
        return proc

    def wait(label, condition, timeout=45):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            if condition():
                return
            for key, p in nodes.items():
                if p.poll() is not None:
                    raise RuntimeError(f"early exit of {key} ({p.returncode}) waiting for {label}")
            time.sleep(0.1)
        raise RuntimeError(f"timeout waiting for {label}")

    def log(i):
        return (work / f"{names[i]}.log").read_text(errors="replace")

    def grants(i, shard):
        return [tuple(map(int, row)) for row in re.findall(
            rf"NeoFS ready namespace=1 shard={shard}/6 peer=(\d+).*? fence=(\d+)", log(i))]

    takeover = "off" if args.read_failover == "off" else "on"

    def mount(i, name):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        endpoints[i] = f"127.0.0.1:{port}"
        names[i] = name
        nodes[i] = launch(name, [build / "neofs_isolation_nm", *common, *geometry, f"--shard={2*i},{2*i+1}",
                                 "--lease-ms=3000", "--verify-on-open=on", f"--cache-pages={args.cache_pages}",
                                 "--space-report-ms=1000", f"--metrics-port={port}", f"--takeover={takeover}",
                                 f"--deltas={args.deltas}"])

    def coverage(target, zero=0):
        assigned = {}
        for index, endpoint in endpoints.items():
            values, ranges = neofs_doctor.scrape(endpoint, 3)
            if index == zero and not values.get("space_complete"):
                return False
            for lo, hi in ranges:
                for shard in range(lo, hi+1):
                    if shard in assigned:
                        raise RuntimeError(f"two serving NMs for {shard}")
                    assigned[shard] = index
        return assigned == {0: zero, 1: target, 2: 1, 3: 1, 4: 2, 5: 2}

    subprocess.run([build / "neofs_metaserver", "mkfs", *common, *geometry],
                   env=env, check=True, timeout=45, stdout=subprocess.DEVNULL)
    for i in range(3):
        mount(i, f"nm-{i}")
    wait("six preferred grants", lambda: all(grants(i//2, i) for i in range(6)))
    wait("all space reports", lambda: coverage(0))

    def measure_reads():
        duration = 12 if args.read_failover == "healthy" else 36
        event("workload", mode=args.read_failover, caller_retry=args.caller_retry, duration=duration)
        policy = "retry" if args.caller_retry else "default"
        command = [build / "neofs_read_failover", cluster.address, policy, str(duration), "create"]
        if args.read_workers:
            command.append(str(args.read_workers))
        nodes["reader"] = launch("reader", command)
        wait("reader startup", lambda: (work / "client-started").exists())
        if args.read_failover != "healthy":
            time.sleep(5)
            tmp = work / "marker"
            tmp.write_text("neofs.shard.1")
            tmp.replace(work / "isolate.request")
            wait("one local withdrawal", lambda: "shard isolated namespace=1 shard=1 " in log(0))
            event("withdrawn", shard=1)
            # Give both configurations the same outage, independent of client progress.
            returning = time.monotonic() + 18
            if takeover == "on":
                wait("backup ready", lambda: grants(1, 1) and coverage(1), 17)
                event("takeover", shard=1, fence=grants(1, 1)[-1][1])
            time.sleep(max(0, returning - time.monotonic()))
            if takeover == "off" and (grants(1, 1) or grants(2, 1)):
                raise RuntimeError("unexpected takeover")
            old = nodes.pop(0)
            stop(old)
            if old.returncode:
                raise RuntimeError("preferred NM did not drain")
            mount(0, "return")
            wait("preferred ready", lambda: grants(0, 1) and coverage(0))
            event("returned", shard=1, fence=grants(0, 1)[-1][1])
        if nodes.pop("reader").wait(duration + 30):
            raise RuntimeError("reader failed")
        reads, client_stats = read_rows(work / "reader.log")
        for row in [*reads, client_stats]:
            print(json.dumps(row), file=output, flush=True)
        check_reads(reads, args.read_failover, args.caller_retry)
        handles, = [r for r in reads if r["api"] == "PReadAsync" and r["shard"] == 1]
        expected = {"healthy": 0, "off": 1, "on": 2}[args.read_failover]
        if handles["closed"] != expected or handles["reopened"] != expected:
            raise RuntimeError(f"wrong number of reader recoveries {handles}")
        return reads

    if args.read_failover:
        if args.read_reference:
            compare_readers(args, work, cluster, env, event)
            reads = []
        else:
            reads = measure_reads()
        for p in nodes.values():
            stop(p)
            if p.returncode:
                raise RuntimeError("NM did not drain")
        check = subprocess.run([build / "neofs_fsck", *common], capture_output=True, text=True, timeout=180, env=env)
        row = json.loads(check.stdout.strip().splitlines()[-1])
        check_inspection(check.returncode, row, False, shards=6)
        event("fsck", code=check.returncode, **row)
        event("complete", errors=sum(r["errors"] for r in reads))
        return
    stable = [grants(i//2, i) for i in range(2, 6)]
    peer, fence = grants(0, 1)[0]
    event("ready", owner=peer, fence=fence, sibling_grants=stable)
    nodes["client"] = launch("client", [*client, "hot"])
    wait("hot caches", lambda: (work / "checked-0").exists())
    owner = 0
    for step, target in enumerate([1, 2, 0, 2, 0], 1):
        prior = grants(target, 1)
        if target:
            # Fail just this owner's MS renewal. Other members cannot see the
            # test marker as a lease request unless they already own the slot.
            if step == 1:
                (work / "skip-withdraw").touch()
                (work / "drop-withdraw").touch()
            if step == 4:
                (work / "drop-ready").touch()
            tmp = work / "marker"
            tmp.write_text("neofs.shard.1")
            tmp.replace(work / "isolate.request")
            wait("one failing MS row", lambda: "MS conflict resource=neofs.shard.1" in log(owner))
            wait("local withdrawal", lambda: "shard isolated namespace=1 shard=1 " in log(owner))
            wait("takeover", lambda: len(grants(target, 1)) > len(prior))
        else:
            old = nodes.pop(0)
            stop(old)
            if old.returncode:
                raise RuntimeError(f"preferred NM did not stop cleanly, code {old.returncode}")
            mount(0, f"return-{step}")
            wait("preferred handback", lambda: grants(0, 1) and grants(0, 0))
        new_peer, new_fence = grants(target, 1)[-1]
        if new_peer == peer or new_fence <= fence:
            raise RuntimeError("owner or grant reused across handoff")
        if step == 1 and ("skipped withdrawal" not in log(owner) or "lost position receipt state=3" not in log(owner)):
            raise RuntimeError("missing withdrawal retry")
        if step == 4 and ("lost position receipt state=1" not in log(target) or new_fence <= fence + 1):
            raise RuntimeError("lost readiness receipt reused a grant")
        wait("exclusive coverage", lambda: coverage(target))
        if stable != [grants(i//2, i) for i in range(2, 6)]:
            raise RuntimeError("unrelated grants changed")
        tmp = work / "next"
        tmp.write_text(str(new_peer))
        tmp.replace(work / f"next-{step}")
        marker = work / f"checked-{step}"
        wait("writer exclusion, route and cached reads", lambda: marker.exists() and marker.stat().st_size)
        event("takeover" if target else "handback", step=step, owner=new_peer, fence=new_fence,
              previous=peer, previous_fence=fence, invalidations=int(marker.read_text().split()[0]))
        if step == 1:
            event("delayed_replies", mutation="outcome_unknown", stale_read=False, late_read="unavailable",
                  caller_retry="closed", fresh_open="ok",
                  withdrawal_failed_before_commit=True, withdrawal_receipt_lost=True)
        if step == 2:
            event("delayed_refill", status="unavailable", preserved_offset=1, caller_retry="closed",
                  fresh_open="ok", retried_offset=4097)
        if step == 4:
            event("same_peer", retired_grant=grants(2, 1)[0][1], new_grant=new_fence, lost_ready_receipt=True)
        owner, peer, fence = target, new_peer, new_fence
        cluster.check_live()

    wait("initial capacity", lambda: (work / "ready-zero").exists())
    prior_peer, prior_fence = grants(0, 0)[-1]
    tmp = work / "marker"
    tmp.write_text("neofs.shard.0")
    tmp.replace(work / "isolate.request")
    wait("zero withdrawn", lambda: "shard isolated namespace=1 shard=0 " in log(0))
    wait("zero takeover", lambda: grants(1, 0) and coverage(0, 1))
    zero_peer, zero_fence = grants(1, 0)[-1]
    if prior_fence >= zero_fence or prior_peer == zero_peer or grants(0, 1)[-1] != (peer, fence):
        raise RuntimeError("shard-zero switch reused its grant or disturbed shard 1")
    (work / "zero-replaced").touch()
    wait("cross-shard rename and capacity check", lambda: (work / "done").exists())
    event("coordinator_takeover", shard=0, owner=zero_peer, fence=zero_fence, previous=prior_peer,
          previous_fence=prior_fence, reported_shards=6, cross_shard_renames=2)
    if nodes.pop("client").wait(15):
        raise RuntimeError("client did not exit cleanly")
    for p in nodes.values():
        stop(p)
        if p.returncode:
            raise RuntimeError(f"NM did not drain, code {p.returncode}")
    nodes.clear()
    # A clean process and a cold reader must agree with all confirmed FSyncs.
    p = launch("cold", [build / "neofs_metaserver", *common, *geometry, "--shard=0,1,2,3,4,5",
                        "--takeover=off", "--verify-on-open=on", "--lease-ms=3000"])
    nodes["cold"] = p
    wait("cold recovery", lambda: (work / "cold.log").read_text(errors="replace").count("NeoFS ready namespace=") == 6)
    subprocess.run([*client, "cold"], cwd=work, env=env, check=True, timeout=45)
    stop(p)
    if p.returncode:
        raise RuntimeError("cold NM did not drain")
    check = subprocess.run([build / "neofs_fsck", *common], capture_output=True, text=True, timeout=180, env=env)
    row = json.loads(check.stdout.strip().splitlines()[-1])
    event("fsck", code=check.returncode, **row)
    check_inspection(check.returncode, row, False, shards=6)
    if row["files"] != 3 or row["extents"] < 2:
        raise RuntimeError("unexpected files or extents")
    invalidations, hits, busy, unavailable = map(int, (work / "done").read_text().split())
    event("complete", cache_hits=hits, invalidations=invalidations, competing_writer_busy=busy,
          competing_writer_unavailable=unavailable, competing_writer_grants=0)
