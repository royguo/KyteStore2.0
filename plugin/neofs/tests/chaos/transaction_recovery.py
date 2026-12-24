"""Cut actual coordinator RPCs without editing CO state, MS leases or Blob contents."""
import json
import re
import signal
import subprocess
import sys
import time

from chaos_checks import check_alias_observation, check_inspection


def exercise_transactions(args, stack, work, env, cluster, budget, stop):
    output = stack.enter_context(args.report.open("x")) if args.report else sys.stdout
    build = args.build.resolve()
    started = time.monotonic()
    common = ["--coordinator=" + cluster.address, *budget]
    geometry = ["--shards=6", f"--segment-bytes={args.segment_bytes}", f"--segments={args.segments}"]
    takeover = args.transactions == "handoff"
    nodes, logs, checks = {}, {}, {}
    generation = 0

    def event(event_type, **data):
        print(json.dumps(dict(event=event_type, seconds=round(time.monotonic() - started, 3), **data)),
              file=output, flush=True)

    def wait(what, condition, timeout=42):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            result = condition()
            if result:
                return result
            for index, proc in nodes.items():
                if proc.poll() is not None:
                    raise RuntimeError(f"unexpected NM {index} exit {proc.returncode} waiting for {what}")
            time.sleep(.1)
        raise RuntimeError(f"timeout waiting for {what}")

    def mount(index, cold=False):
        nonlocal generation
        generation += 1
        shards = "0,1,2,3,4,5" if cold else f"{2 * index},{2 * index + 1}"
        binary = "neofs_metaserver" if cold else "neofs_transaction_nm"
        cmd = [build / binary, *common, *geometry, "--lease-ms=3000", "--verify-on-open=on",
               f"--cache-pages={args.cache_pages}", f"--shard={shards}", f"--deltas={args.deltas}",
               "--takeover=" + ("on" if takeover and not cold else "off")]
        if takeover and not cold:
            cmd.append("--trace-every=1")
        logs[index] = work / f"txn-{index}-{generation}.log"
        with logs[index].open("w") as log:
            proc = subprocess.Popen(cmd, cwd=work, env=env, stdout=log, stderr=log)
        nodes[index] = proc
        stack.callback(stop, proc)

    def drain(index):
        p = nodes.pop(index)
        stop(p)
        if p.returncode:
            raise RuntimeError(f"NM {index} exit {p.returncode}")

    def log(index):
        return logs[index].read_text(errors="replace")

    def grant(index, shard):
        rows = re.findall(rf"NeoFS ready namespace=1 shard={shard}/6 peer=(\d+).*? fence=(\d+)", log(index))
        return tuple(map(int, rows[-1])) if rows else None

    def preferred():
        return all(grant(i // 2, i) for i in range(6))

    anomalies, invalid_routes, ambiguous = [], [], []

    def client(action, case, point="takeover"):
        op, tag, a, b = case
        cmd = [build / "neofs_transaction_client", cluster.address, action, op, tag, str(a), str(b)]
        if action in ("committed", "aborted"):
            cmd.extend(str(x) for x in checks[case][0])
        result = subprocess.run(cmd, cwd=work, env=env, capture_output=True, text=True, timeout=40)
        if result.returncode == 75 and action in ("committed", "aborted"):
            return None
        if result.returncode:
            raise RuntimeError(f"{case} {action} exit {result.returncode}: {result.stderr[-1200:]}")
        row, = [json.loads(x) for x in result.stdout.splitlines() if x.startswith('{"event":')]
        kind = row.pop("event")
        if action == "seed":
            if kind != "seed" or not row["inode"]:
                raise RuntimeError(f"missing seed for {case}")
            checks[case] = [(row["inode"], row["victim"], row["child"]), False]
        elif action in ("issue", "ack"):
            if kind != "result":
                raise RuntimeError(f"missing result for {case}")
            event("issue", tag=tag, op=op, shards=[a, b], **row)
        elif action == "observe" and kind == "observed":
            event("observed", tag=tag, point=point, **row)
            if check_alias_observation(row, checks[case][0][0]):
                anomalies.append(tag)
        elif kind != "verified":
            raise RuntimeError(f"unverified {case}")
        return row or True

    def verify(case):
        action = "committed" if checks[case][1] else "aborted"
        wait(f"{case} {action}", lambda: client(action, case))
        event("verified", tag=case[1], state=action, inode=checks[case][0][0])

    def arm(index, action, phase, remote):
        marker = work / f"txn-{nodes[index].pid}"
        tmp = work / "txn.tmp"
        tmp.write_text(f"{action} {phase} {remote}")
        tmp.replace(marker)
        return marker

    def offline_control():
        # Losing the exact same NM without any unfinished transaction
        # must not interfere with edits between the two healthy nodes.
        case = ("rename", "offline-control", 1, 3)
        client("seed", case)
        drain(2)
        if client("issue", case)["status"] != "ok":
            raise RuntimeError("offline control failed")
        checks[case][1] = True
        verify(case)
        mount(2)
        wait("restore control NM", preferred)

    def slot(cut):
        # During Apply, 2 is still reserved. During Release, 2 is free.
        # Both cuts leave the same durable decision on 0 and lose 4 and 5.
        original = ("rename", cut + "-pending", 2, 4)
        probes = [("rename", "move", 1, 3), ("link", "add", 3, 1), ("replace", "swap", 1, 3),
                  ("unlink", "drop", 3, 1), ("rename", "local", 1, 1), ("read", "get", 3, 3),
                  ("write", "put", 1, 1), ("read", "same-read", 2, 2), ("write", "same-write", 2, 2)]
        probes = [(op, cut + "-" + label, a, b) for op, label, a, b in probes]
        for case in [original, *probes]:
            client("seed", case)
        marker = arm(0, "hold", cut, 4)
        outcome = client("issue", original)
        if outcome["status"] != "outcome_unknown" or f"NeoFS txn fault hold phase={cut} shard=4" not in log(0):
            raise RuntimeError(f"did not hold a committed decision: {outcome}")
        checks[original][1] = True
        drain(2)
        marker.unlink()
        event("participant_offline", phase=cut, shard=4, old_fence=grant(2, 4)[1])
        for trial in range(2):
            if trial:
                previous = grant(0, 0)
                drain(0)
                mount(0)
                wait("coordinator restart", lambda: grant(0, 0) and grant(0, 1))
                if grant(0, 0)[1] <= previous[1]:
                    raise RuntimeError("restart reused the coordinator fence")
                event("coordinator_restart", fence=grant(0, 0)[1])
            for case in probes:
                if checks[case][1]:
                    continue
                row = client("issue", case)
                if row["status"] not in ("ok", "unavailable", "busy"):
                    raise RuntimeError(f"unexpected independent result {case} {row}")
                checks[case][1] = row["status"] == "ok"
                control = case[0] == "unlink" or (case[2] == case[3] and (case[2] != 2 or cut == "release"))
                if control and not checks[case][1]:
                    raise RuntimeError(f"healthy control failed: {case}")
                if case[2] != 2 or control:
                    verify(case)
        mount(2)
        wait("participant restart", preferred)
        verify(original)
        for case in probes:
            verify(case)
            if not checks[case][1]:
                # Verify no partial effect before the application retries.
                if client("issue", case)["status"] != "ok":
                    raise RuntimeError(f"could not resume {case}")
                checks[case][1] = True
                verify(case)

    def lost_receipt():
        # Both NMs are live and the Apply is durable. Lose its reply each
        # time the coordinator attempts recovery, including on a new call.
        original = ("rename", "lost-original", 2, 4)
        other = ("rename", "lost-unrelated", 1, 3)
        for case in (original, other):
            client("seed", case)
        marker = arm(0, "lose", "apply", 4)
        if client("issue", original)["status"] != "outcome_unknown":
            raise RuntimeError("no ambiguous receipt for first rename")
        checks[original][1] = True
        row = client("issue", other)
        if row["status"] not in ("ok", "unavailable", "busy", "outcome_unknown"):
            raise RuntimeError(f"unexpected collateral error {row}")
        proof = re.findall(r"txn fault lose phase=apply shard=4 serial=(\d+) .*?after=1", log(0))
        if len(proof) < 2 or len(set(proof)) != 1:
            raise RuntimeError(f"missing repeated Apply receipts {proof}")
        event("lost_receipts", serial=int(proof[0]), count=len(proof), other=row["status"])
        if row["status"] == "outcome_unknown":
            ambiguous.append(other[1])
        checks[other][1] = row["status"] == "ok"
        verify(other)
        marker.unlink()
        verify(original)
        verify(other)

    def visibility():
        # Keep every NM live. Confirm that the same two statements run in
        # program order in one SDK instance, without a concurrent mutation.
        for i in range(3):
            case = ("unlink", f"visibility-{i}", 2, 4)
            client("seed", case)
            verify(case)
            arm(0, "hold", "apply", 2)
            result = client("issue", case)
            if result["status"] != "outcome_unknown" or "txn fault hold phase=apply shard=2" not in log(0):
                raise RuntimeError("did not suspend inode apply")
            checks[case][1] = True
            for _ in range(3):
                client("observe", case, "held")
            seen = log(0).count("txn fault watch phase=release")
            arm(0, "watch", "release", 4)
            wait("alias count applied", lambda: log(0).count("txn fault watch phase=release") > seen)
            verify(case)

    def acknowledged():
        # One externally observed OK per fault. The oracle survives outside
        # the cluster. It never repairs state by reissuing a failed mutation.
        ops = ("rename", "replace", "link", "unlink", "directory", "rmdir")
        cases = [(op, "ack-" + op, 2, 4) for op in ops]
        for case in cases:
            client("seed", case)
        for i, case in enumerate(cases):
            before = [grant(s // 2, s)[1] for s in range(6)]
            result = client("ack", case)
            if result["status"] != "ok":
                raise RuntimeError(f"no positive acknowledgement for {case}: {result}")
            checks[case][1] = True
            order = [(i + offset) % 3 for offset in range(3)]
            for n in order:
                nodes[n].kill()
            for n in order:
                if nodes.pop(n).wait(timeout=15) != -signal.SIGKILL:
                    raise RuntimeError(f"expected abrupt exit of NM {n}")
            event("ack_crash", tag=case[1], order=order, fences=before)
            for n in reversed(order):
                mount(n)
            # A killed owner cannot release its placement or MS lease.
            # Retry only an explicit pre-admission grant conflict. A replay
            # failure or a crash after admission must fail the test.
            deadline = time.monotonic() + 45
            delay = 0.5
            while not preferred():
                if time.monotonic() > deadline:
                    raise RuntimeError("expired waiting for new owner grants")
                for n in reversed(order):
                    code = nodes[n].poll()
                    if code is None:
                        continue
                    failure = log(n)
                    if code != 1 or "NeoFS ready " in failure or not re.search(
                            r"NeoFS stopped shard=\d+ status=4 cause=0 conflict", failure):
                        raise RuntimeError(f"unexpected restart failure for NM {n}: {failure[-600:]}")
                    event("grant_conflict", nm=n, tag=case[1])
                    mount(n)
                time.sleep(delay)
                delay = min(3, delay * 2)
            after = [grant(s // 2, s)[1] for s in range(6)]
            if any(new <= old for old, new in zip(before, after)):
                raise RuntimeError(f"grant reused after crash: {before} -> {after}")
            # Check earlier successes and untouched future cases as well.
            for known in cases:
                verify(known)
            event("ack_restored", tag=case[1], acknowledgements=i + 1, fences=after)

    def handoff():
        # Root names on 2 and 4 give a stable two-member order. Stop only
        # on a real outbound request, or on the final successful Prepare.
        cases = [
            ("drop-alias", "unlink", "kill", "apply", 2),
            ("striped", "rmdir", "kill", "apply", 2),
            ("old-fence", "rename", "capture", "apply", 4),
            ("preparing", "rename", "kill", "prepare", 2),
            ("one-prepared", "link", "kill", "prepare", 4),
            ("before-decision", "replace", "receipt", "prepare", 4),
            ("committed", "rename", "kill", "apply", 2),
            ("one-applied", "link", "kill", "apply", 4),
            ("one-released", "replace", "kill", "release", 4),
            ("parent", "directory", "kill", "apply", 4),
            ("second-loss", "rename", "kill", "apply", 2),
        ]

        def crash(index, action, phase, shard):
            proc = nodes.pop(index)
            if proc.wait(timeout=35) != -signal.SIGKILL:
                raise RuntimeError(f"expected coordinator death during {phase} on {shard}")
            proof = re.search(rf"NeoFS txn fault {action} phase={phase} shard={shard} "
                              rf"serial=(\d+) source=(\d+) target=(\d+) after=(\d+)", log(index))
            if not proof:
                raise RuntimeError(f"missing evidence for {action} {phase} {shard}")
            serial, source, target, after = map(int, proof.groups())
            if not serial or after != int(action == "receipt") or grant(index, 0)[1] != source:
                raise RuntimeError(f"wrong grant or cut: {proof.group()}")
            event("crash", tag=tag, phase=phase, participant=shard, serial=serial, source=source, target=target,
                  after_receipt=bool(after), slot=serial >> 56)
            return serial

        def replacement(previous):
            for i in nodes:
                g = grant(i, 0)
                if g and g[1] > previous[1] and g[0] != previous[0]:
                    return i, g
            return None

        # Both names exist. A no-replace Rename probes both participants
        # without persisting Preparing or retrying an ambiguous mutation.
        control = ("replace", "readiness", 2, 4)
        client("seed", control)

        def synchronized(tag):
            start = time.monotonic()
            answers = []
            coordinator, fence = grant(0, 0)
            # Only the current coordinator's participant RPCs, on this
            # probe, count as evidence of a stale route.
            offsets = {i: len(log(i)) for i in (1, 2)}

            def ready():
                code = client("issue", ("rename", control[1], 2, 4))["status"]
                answers.append(code)
                if code == "invalid_argument":
                    invalid_routes.append(tag)
                if code not in ("already_exists", "invalid_argument", "unavailable", "busy"):
                    raise RuntimeError(f"unexpected route probe status {code}")
                return code == "already_exists"

            wait("both participants recognize the new coordinator", ready, 16)
            elapsed_ms = round(1000 * (time.monotonic() - start))
            denials = []
            for i, begin in offsets.items():
                denials.extend(int(shard) for shard in re.findall(
                    rf"nm_rpc stage=handle shard=(\d+) peer={coordinator} op=transaction .*?"
                    r"response_bytes=0 .*?result=invalid_argument ", log(i)[begin:]))
            event("route_probe", tag=tag, attempts=len(answers), invalid=answers.count("invalid_argument"),
                  first=answers[0], elapsed_ms=elapsed_ms, peer=coordinator, fence=fence,
                  denials={str(i): denials.count(i) for i in sorted(set(denials))})
            verify(control)

        synchronized("initial")
        for tag, op, action, phase, shard in cases:
            case = (op, tag, 2, 4)
            client("seed", case)
            before = grant(0, 0)
            if tag in ("drop-alias", "striped"):
                arm(1, "watch", "release", 4)
            if action == "capture":
                # The replacement replays a genuine message carrying the
                # retired source grant while the destination remains live.
                arm(1, "replay", "apply", 4)
            if tag == "second-loss":
                arm(1, "kill", "apply", 4)
            arm(0, action, phase, shard)
            result = client("issue", case)
            serial = crash(0, action, phase, shard)
            if result["status"] not in ("outcome_unknown", "io_timeout", "deadline_exceeded", "unavailable"):
                raise RuntimeError(f"unexpected receipt for {tag}: {result}")
            checks[case][1] = phase != "prepare"
            if tag == "second-loss":
                if serial != crash(1, "kill", "apply", 4):
                    raise RuntimeError("wrong decision on repeated failure")
                intermediate = grant(1, 0)
                if intermediate[1] <= before[1]:
                    raise RuntimeError("first takeover reused a grant")
                before = intermediate
            owner, current = wait("higher shard zero fence", lambda: replacement(before))
            event("takeover", tag=tag, nm=owner, fence=current[1], previous=before[1])
            if action == "capture":
                wait("rejection of the delayed command", lambda: "delayed_status=" in log(owner), 12)
                if not re.search(rf"txn fault replay phase=apply shard=4 serial={serial} source={current[1]} "
                                 r"target=\d+ delayed_status=1 cause=0", log(owner)):
                    raise RuntimeError("retired coordinator frame was not explicitly rejected")
                event("rejected", tag=tag, serial=serial)
            if tag == "drop-alias":
                client("observe", case)
            if tag in ("drop-alias", "striped"):
                wait("all applies before release", lambda: f"txn fault watch phase=release shard=4 serial={serial} " in log(owner))
            verify(case)
            if tag == "second-loss":
                mount(1)
                wait("restore participant owner", lambda: grant(1, 2) and grant(1, 3))
            mount(0)
            wait("preferred NM handback", preferred)
            if grant(0, 0)[1] <= current[1]:
                raise RuntimeError("handback reused the MS grant")
            event("handback", tag=tag, fence=grant(0, 0)[1])
            synchronized(tag)
            verify(case)

    def inspect(point):
        p = subprocess.run([build / "neofs_fsck", *common], capture_output=True, text=True, timeout=180, env=env)
        row = json.loads(p.stdout.strip().splitlines()[-1])
        event("fsck", point=point, code=p.returncode, **row)
        check_inspection(p.returncode, row, False, shards=6)

    subprocess.run([build / "neofs_metaserver", "mkfs", *common, *geometry],
                   env=env, check=True, timeout=45, stdout=subprocess.DEVNULL)
    for i in range(3):
        mount(i)
    wait("initial six grants", preferred)
    event("ready", mode=args.transactions)
    if args.transactions == "visibility":
        visibility()
    elif args.transactions == "acknowledged":
        acknowledged()
    elif takeover:
        handoff()
    else:
        offline_control()
        slot("apply")
        slot("release")
        lost_receipt()
    for i in list(nodes):
        drain(i)
    inspect("before_cold")
    mount(0, cold=True)
    wait("cold open", lambda: all(grant(0, i) for i in range(6)))
    for case in checks:
        verify(case)
    drain(0)
    inspect("after_cold")
    event("verified_all", cases=len(checks), visibility_errors=len(anomalies),
          invalid_routes=len(invalid_routes), inherited_unknown=len(ambiguous))
    if anomalies or invalid_routes or ambiguous:
        raise RuntimeError(f"missing name with old nlink: {len(anomalies)}, "
                           f"invalid_argument on valid route probes: {len(invalid_routes)}, "
                           f"inherited unknown outcomes: {len(ambiguous)}")
    event("complete", cases=len(checks))
