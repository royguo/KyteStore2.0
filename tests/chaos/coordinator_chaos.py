#!/usr/bin/env python3
"""Run concurrent membership histories against three real Coordinators on a private PostgreSQL database."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import random
import selectors
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut/integration"))
from postgres_fixture import private_database, psql_command, psql_environment, sql
from temporary_postgres import TemporaryPostgres
from run_coordinator import TEST_CLUSTER_ID, Report, call, expect, wait_ready


def linearizable(events, initial, final):
    """Check every possible serialization consistent with real-time precedence on one disk."""
    predecessors = [sum(1 << j for j, other in enumerate(events) if other["end"] < op["start"]) for op in events]
    complete = (1 << len(events)) - 1

    @lru_cache(None)
    def visit(done, current):
        if done == complete:
            return current == final
        for i, op in enumerate(events):
            if done & (1 << i) or predecessors[i] & ~done:
                continue
            value = op["session"]
            if (op["op"] == "read" and value == current) or (op["op"] == "claim" and value > current):
                if visit(done | (1 << i), value):
                    return True
        return False
    return visit(0, initial)


class Instance:
    def __init__(self, binary, env, directory, i):
        self.binary, self.env = binary, env
        self.log = (directory / f"coordinator-{i}.log").open("ab")
        self.process, self.port = None, 0

    def start(self):
        self.process = subprocess.Popen([self.binary, "serve", f"--port={self.port}"], env=self.env,
                                        stdout=subprocess.PIPE, stderr=self.log, text=True)
        with selectors.DefaultSelector() as sel:
            sel.register(self.process.stdout, selectors.EVENT_READ)
            if not sel.select(10):
                raise TimeoutError("Coordinator did not open its listener")
        line = self.process.stdout.readline().split()
        assert line[:2] == ["listening", "127.0.0.1"], line
        self.port = int(line[2])

    def stop(self, kill=False):
        if self.process is None:
            return
        assert self.process.poll() is None, ("unexpected Coordinator exit", self.process.returncode)
        if kill:
            self.process.kill()
        else:
            self.process.terminate()
        status = self.process.wait(timeout=15)
        self.process.stdout.close()
        self.process = None
        assert status == (-9 if kill else 0), status

    def close(self):
        try:
            self.stop()
        finally:
            self.log.close()


class Chaos:
    def __init__(self, args, env, instances, history, binaries):
        self.args, self.env = args, env
        self.coordinator, self.history, self.binaries = instances, history, binaries
        self.rng = random.Random(args.seed)
        self.counts, self.replies = Counter(), Counter()
        self.lock = threading.Lock()
        self.anchor = Report(self.id(), f"{1:032x}", 31200, self.id(), period=3600)
        self.hot = Report(self.id(), self.id(), 31201, self.id(), period=3600)
        self.token = 0

    def id(self):
        return f"{self.rng.getrandbits(128):032x}"

    def record(self, kind, **fields):
        with self.lock:
            self.counts[kind] += 1
            print(json.dumps(dict(kind=kind, **fields)), file=self.history, flush=True)

    def rpc(self, peer, fields, drop=False):
        start = time.monotonic_ns()
        reply = None
        try:
            reply = call(peer.port, fields, drop=drop)
            return reply
        finally:
            end = time.monotonic_ns()
            code = reply[0] if reply else "unconfirmed"
            with self.lock:
                self.replies[f"{self.coordinator.index(peer)}:{code}"] += 1
            self.record("rpc", coordinator=self.coordinator.index(peer), args=fields, code=code, session=reply[1] if reply else None,
                        start=start, end=end)

    def checked(self, peer, fields, status=0):
        reply = self.rpc(peer, fields)
        assert reply[0] == status, (fields, reply)
        return reply

    def confirm_claim(self, peer, report):
        for attempt in range(4):
            reply = self.rpc(peer, report.fields())
            if reply[0] == 0:
                return reply[1]
            assert reply[0] == 8 and not reply[2], reply
            self.record("contention_retry")
            time.sleep(0.005 * (attempt + 1))
        raise AssertionError("registration did not make progress after bounded retries")

    def live_token(self, peer, report):
        cursor = f"{int(report.disk,16)-1:032x}"
        rows = self.checked(peer, ["LIST", cursor, 1])[7]
        assert len(rows) == 1 and rows[0][:4] == (report.node, report.disk, report.ip, report.port), (report, rows)
        return rows[0][4]

    def probe(self, healthy):
        targets = ",".join(f"localhost:{r.port}" for r in self.coordinator)
        run = subprocess.run([self.binaries / "coordinator_client_probe", targets, self.anchor.node, self.anchor.disk, str(healthy)],
                             capture_output=True, text=True, timeout=30)
        assert run.returncode == 0, (run.stdout, run.stderr)
        self.record("client_balance", healthy=healthy, completed=run.stdout.splitlines())

    def disconnect(self):
        # Only this run's randomly created database is affected. Control commands use the maintenance database.
        sql(self.env, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='" +
            self.env["KYTE_PG_DATABASE"] + "'", database=False)

    def online(self, enabled):
        db = self.env["KYTE_PG_DATABASE"]
        sql(self.env, f"ALTER DATABASE {db} ALLOW_CONNECTIONS {'true' if enabled else 'false'}", database=False)
        if not enabled:
            self.disconnect()

    def bootstrap(self):
        self.online(False)
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1",0))
            self.coordinator[0].port = reserve.getsockname()[1]
        target = f"127.0.0.1:{self.coordinator[0].port}"
        with subprocess.Popen([self.binaries/"coordinator_client_probe","--await-coordinator",target,self.anchor.disk],
                              stdout=subprocess.PIPE,text=True) as ms:
            try:
                with selectors.DefaultSelector() as sel:
                    sel.register(ms.stdout,selectors.EVENT_READ)
                    assert sel.select(5) and ms.stdout.readline().strip()=="waiting", "MS failed to start before Coordinator"
                for r in self.coordinator:
                    r.start()
                    self.checked(r,self.anchor.fields(),11)
                    self.checked(r,["RESOLVE",self.anchor.node,self.anchor.disk],11)
                self.record("coordinator_before_database")
                self.online(True)
                subprocess.run([self.binaries/"kytestore_coordinator","schema","apply"],check=True,env=self.env,timeout=15)
                for r in self.coordinator:
                    wait_ready(r.port)
                self.checked(self.coordinator[0],self.anchor.fields())
                assert ms.wait(timeout=10)==0, "running MS failed to discover registered disk"
                self.record("ms_before_coordinator")
            finally:
                if ms.poll() is None:
                    ms.kill()
        self.token = self.checked(self.coordinator[1], self.hot.fields())[1]
        self.probe(3)

    def history_round(self, pool):
        ops = ["claim", "read", "claim", "read", "read", "claim", "read", "read"]
        self.rng.shuffle(ops)
        barrier = threading.Barrier(len(ops))

        def invoke(kind, peer, claim, delay):
            barrier.wait(timeout=8)
            time.sleep(delay)
            start = time.monotonic_ns()
            session = self.confirm_claim(peer, claim) if kind == "claim" else self.live_token(peer, self.hot)
            return dict(op=kind, session=session, start=start, end=time.monotonic_ns())

        pending = [pool.submit(invoke, op, self.rng.choice(self.coordinator), replace(self.hot, attempt=self.id()),
                               self.rng.randrange(5) / 1000) for op in ops]
        events = [f.result(timeout=12) for f in pending]
        after = [self.live_token(peer, self.hot) for peer in self.coordinator]
        self.record("history", initial=self.token, final=after, ops=events)
        assert len(set(after)) == 1 and linearizable(events, self.token, after[0]), (events, self.token, after)
        self.token = after[0]

    def renew_race(self, pool):
        sequence = [2, 3, 4, 5, 5]
        self.rng.shuffle(sequence)
        jobs = [pool.submit(self.rpc, self.rng.choice(self.coordinator), replace(self.hot,sn=n).fields(self.token)) for n in sequence]
        for n, job in zip(sequence,jobs):
            reply = job.result(timeout=8)
            assert reply[0] in (0, 4) and (n != 5 or reply[0] == 0), (n, reply)
        for coordinator in self.coordinator:
            self.checked(coordinator,replace(self.hot,sn=4).fields(self.token),4)
            self.checked(coordinator,replace(self.hot,sn=5,period=2).fields(self.token),4)
            assert self.checked(coordinator,replace(self.hot,sn=5).fields(self.token))[1] == self.token
        assert sql(self.env,f"SELECT heartbeat_sn FROM rs_disks WHERE disk_id=decode('{self.hot.disk}','hex')") == "5"
        self.record("out_of_order_renewals")

    def locked_transaction(self, pool):
        victim, other = self.rng.sample(self.coordinator,2)
        claim = replace(self.hot,attempt=self.id())
        # Pin one exact route and hold an uncommitted edit while unrelated disks remain available.
        with subprocess.Popen(psql_command(self.env), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              text=True, env=psql_environment(self.env)) as locker:
            try:
                locker.stdin.write("BEGIN ISOLATION LEVEL REPEATABLE READ; "
                                   f"UPDATE rs_disks SET session=session+4294967296 WHERE cluster_id={TEST_CLUSTER_ID} "
                                   f"AND disk_id=decode('{claim.disk}','hex') RETURNING 1;\n")
                locker.stdin.flush()
                with selectors.DefaultSelector() as sel:
                    sel.register(locker.stdout,selectors.EVENT_READ)
                    assert sel.select(5) and locker.stdout.readline().strip()=="1", "expected to lock one disk"
                blocked = pool.submit(self.rpc,victim,claim.fields())
                assert self.live_token(other,self.hot) == self.token
                unrelated = Report(self.id(),self.id(),31205,self.id(),period=3600)
                self.checked(victim,unrelated.fields())
                assert not blocked.done(), "claim bypassed a conflicting row lock"
                victim.stop(kill=True)
                try:
                    blocked.result(timeout=5)
                except (OSError,EOFError):
                    pass
                else:
                    raise AssertionError("blocked registration was acknowledged")
            finally:
                locker.stdin.close()
                locker.wait(timeout=5)
        token = self.checked(other,claim.fields())[1]
        victim.start()
        wait_ready(victim.port)
        assert token > self.token and self.live_token(victim,claim) == token
        assert sql(self.env,f"SELECT COUNT(*) FROM rs_attempts WHERE attempt_id=decode('{claim.attempt}','hex')") == "1"
        self.token = token
        self.record("locked_transaction_crash")

    def expiry_replay(self):
        r = Report(self.id(), self.id(), 31203, self.id(), period=1)
        first = self.checked(self.coordinator[0], r.fields())[1]
        query = f"SELECT renewals,expires_us FROM rs_disks WHERE disk_id=decode('{r.disk}','hex')"
        before = sql(self.env, query)
        time.sleep(0.25)
        for coordinator in self.coordinator:
            duplicate = self.checked(coordinator, r.fields(first))
            assert duplicate[1] == first and 0 < duplicate[6] < 1_900_000, duplicate
        assert sql(self.env, query) == before
        time.sleep(1.85)
        for coordinator in self.coordinator:
            self.checked(coordinator, r.fields(first), 2)
            self.checked(coordinator, ["RESOLVE", r.node, r.disk], 11)
        self.record("expired_replay")

    def placement_after_failover(self):
        # A lost full-disk heartbeat can be replayed on a peer. List and Resolve serve different consumers.
        disk = Report(self.id(), self.id(), 31250, self.id(), period=3600)
        token = self.checked(self.coordinator[0], disk.fields())[1]
        full = replace(disk, sn=disk.sn + 1, accepts_new_groups=False)
        self.rpc(self.coordinator[0], full.fields(token), drop=True)
        self.checked(self.coordinator[1], full.fields(token))
        cursor = f"{int(disk.disk,16)-1:032x}"
        for peer in self.coordinator:
            row, = self.checked(peer, ["LIST", cursor, 1])[7]
            assert row[:6] == (disk.node, disk.disk, disk.ip, disk.port, token, False) and row[6] > 0
            assert self.checked(peer, ["RESOLVE", disk.node, disk.disk])[3:5] == (disk.ip, disk.port)
        self.checked(self.coordinator[2], replace(full, sn=full.sn+1, accepts_new_groups=True).fields(token))
        assert self.checked(self.coordinator[0], ["LIST", cursor, 1])[7][0][5]
        self.record("full_disk_recovered", disk=disk.disk, token=token)

    def lost_reply(self):
        r = replace(self.hot, attempt=self.id())
        self.rpc(self.coordinator[0], r.fields(), drop=True)
        deadline = time.monotonic() + 5
        while self.live_token(self.coordinator[1], r) == self.token:
            assert time.monotonic() < deadline, "lost-reply registration did not commit"
            time.sleep(0.01)
        token = self.checked(self.coordinator[2], r.fields())[1]
        assert token > self.token and self.live_token(self.coordinator[0], r) == token
        self.checked(self.coordinator[1], self.hot.fields(self.token), 4)
        self.token = token
        self.record("committed_reply_lost")

    def kill_under_load(self, pool):
        victim = self.rng.choice(self.coordinator)
        survivors = [coordinator for coordinator in self.coordinator if coordinator != victim]
        barrier = threading.Barrier(7)
        # Each lane keeps one disk and one attempt through disconnects and competing retries.
        def lane(r):
            barrier.wait(timeout=8)
            expected = None
            for coordinator in [victim, *survivors]:
                try:
                    reply = self.rpc(coordinator, r.fields())
                except (OSError, EOFError):
                    if coordinator is not victim:
                        raise
                    continue
                if coordinator is victim and reply[0] in (8, 11, 12):
                    continue
                if reply[0] == 8 and not reply[2]:
                    token = self.confirm_claim(coordinator,r)
                else:
                    assert reply[0] == 0, reply
                    token = reply[1]
                if expected is None:
                    expected = token
                assert token == expected
            assert expected and self.live_token(survivors[0], r) == expected
            return r, expected

        jobs = [pool.submit(lane, Report(self.id(),self.id(),31210+i,self.id(),period=3600)) for i in range(6)]
        barrier.wait(timeout=8)
        time.sleep(self.rng.randrange(4) / 1000)
        victim.stop(kill=True)
        confirmed = [job.result(timeout=15) for job in jobs]
        self.probe(2)
        victim.start()
        wait_ready(victim.port)
        for report, session in confirmed:
            assert self.live_token(victim, report) == session
        self.record("kill_in_flight", victim=self.coordinator.index(victim))

    def endpoint_race(self, pool):
        a = Report(self.id(), self.id(), 31240, self.id(), period=3600)
        b = Report(self.id(), self.id(), a.port, self.id(), period=3600)
        peers = self.rng.sample(self.coordinator, 2)
        jobs = [pool.submit(self.rpc, coordinator, r.fields()) for coordinator,r in zip(peers,(a,b))]
        replies = [job.result(timeout=8) for job in jobs]
        for r, reply in zip((a,b), replies):
            if reply[0] == 8:
                self.confirm_claim(peers[0],r)
            else:
                assert reply[0] == 0, reply
        observations = []
        for coordinator in self.coordinator:
            owners = [self.rpc(coordinator, ["RESOLVE", r.node, r.disk]) for r in (a,b)]
            assert sorted(reply[0] for reply in owners) == [0,11], owners
            assert next(reply for reply in owners if reply[0] == 0)[3:5] == (a.ip,a.port)
            observations.append(tuple(reply[0] for reply in owners))
        assert len(set(observations)) == 1, observations
        self.record("endpoint_race")

    def partition(self):
        self.online(False)
        try:
            for coordinator in self.coordinator:
                self.checked(coordinator, ["LIST","",8], 11)
                self.checked(coordinator, ["RESOLVE",self.hot.node,self.hot.disk], 11)
                self.checked(coordinator, self.hot.fields(self.token), 11)
        finally:
            self.online(True)
        for coordinator in self.coordinator:
            wait_ready(coordinator.port)
            assert self.live_token(coordinator,self.hot) == self.token
        self.record("database_partition")

    def crash_database(self, owned):
        def offline():
            for coordinator in self.coordinator:
                self.checked(coordinator,["LIST","",1],11)
                self.checked(coordinator,["RESOLVE",self.hot.node,self.hot.disk],11)
                self.checked(coordinator,["RESOLVE",self.id(),self.id()],11)
                self.checked(coordinator,self.hot.fields(self.token),11)
        # Only modify the freshly initialized daemon owned by this run.
        db = self.env["KYTE_PG_DATABASE"]
        sql(self.env, f"ALTER DATABASE {db} SET default_transaction_read_only=on", database=False)
        self.disconnect()
        try:
            offline()
        finally:
            sql(self.env, f"ALTER DATABASE {db} RESET default_transaction_read_only", database=False)
            self.disconnect()
        self.record("read_only_primary")
        owned.stop("immediate")
        try:
            offline()
        finally:
            owned.start()
        for coordinator in self.coordinator:
            wait_ready(coordinator.port)
            assert self.live_token(coordinator,self.hot) == self.token
        self.audit()
        self.record("postgres_crash_recovery")

    def restart_all(self):
        for coordinator in self.coordinator:
            coordinator.stop(kill=True)
        for coordinator in reversed(self.coordinator):
            coordinator.start()
            wait_ready(coordinator.port)
            assert self.live_token(coordinator,self.hot) == self.token
        self.record("restart_all")

    def audit(self):
        bad = sql(self.env, "SELECT COUNT(*) FROM rs_disks d LEFT JOIN rs_attempts a ON d.session=a.session "
                            "WHERE d.session<>0 AND (a.session IS NULL OR d.disk_id<>a.disk_id)")
        assert bad == "0", bad
        assert int(sql(self.env,f"SELECT session FROM rs_disks WHERE disk_id=decode('{self.hot.disk}','hex')")) == self.token
        self.record("sql_audit")

    def run(self, owned):
        self.bootstrap()
        self.placement_after_failover()
        self.expiry_replay()
        self.lost_reply()
        if owned:
            self.crash_database(owned)
        self.partition()
        end = time.monotonic() + self.args.duration_seconds
        rounds = 0
        with ThreadPoolExecutor(max_workers=8) as pool:
            self.locked_transaction(pool)
            while rounds < self.args.rounds or time.monotonic() < end:
                self.history_round(pool)
                self.renew_race(pool)
                self.endpoint_race(pool)
                self.kill_under_load(pool)
                if rounds % 3 == 0:
                    self.restart_all()
                    self.partition()
                self.audit()
                rounds += 1
        self.probe(3)
        return rounds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="new directory for logs, operations and summary")
    parser.add_argument("--seed", type=int, default=17001)
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--duration-seconds", type=float, default=0, help="minimum duration of concurrent rounds")
    args = parser.parse_args()
    if args.rounds < 1 or not 0 <= args.duration_seconds < float("inf"):
        parser.error("rounds must be positive and duration finite and nonnegative")
    args.build_dir = args.build_dir.resolve(strict=True)
    args.output.mkdir(parents=True, exist_ok=False)
    result = dict(seed=args.seed, passed=False)
    start = time.monotonic()
    test = None
    try:
        # Make a stale cross-process read fail the same checker used on the real histories.
        late = [dict(op="claim",session=2,start=1,end=2),dict(op="read",session=1,start=3,end=4)]
        assert not linearizable(late,1,2)
        with ExitStack() as stack:
            # Every restarted process uses the same bits, even if another build relinks the workspace.
            binaries = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="kyte-coordinator-bin-")))
            for name in ("kytestore_coordinator","coordinator_client_probe"):
                shutil.copy2(args.build_dir/name,binaries/name)
            binary = binaries/"kytestore_coordinator"
            result["binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
            result["probe_sha256"] = hashlib.sha256((binaries/"coordinator_client_probe").read_bytes()).hexdigest()
            owned = None if os.environ.get("KYTE_TEST_PG_USER") else stack.enter_context(TemporaryPostgres())
            env = stack.enter_context(private_database(owned.env if owned else None))
            env["KYTE_COORDINATOR_CLUSTER_ID"] = str(TEST_CLUSTER_ID)
            result["postgres"] = sql(env, "SELECT version()")
            result["postgres_default_isolation"] = sql(env, "SHOW default_transaction_isolation")
            instances = [Instance(binary,env,args.output,i) for i in range(3)]
            for coordinator in instances:
                stack.callback(coordinator.close)
            history = stack.enter_context((args.output/"operations.jsonl").open("w"))
            test = Chaos(args,env,instances,history,binaries)
            result["rounds"] = test.run(owned)
        result["passed"] = True
    except BaseException:
        result["error"] = traceback.format_exc()
        raise
    finally:
        if test:
            result.update(checks=test.counts, responses=test.replies)
        result["elapsed_seconds"] = round(time.monotonic()-start,3)
        (args.output/"summary.json").write_text(json.dumps(result,indent=2)+"\n")
        print(json.dumps(result),flush=True)


if __name__ == "__main__":
    main()
