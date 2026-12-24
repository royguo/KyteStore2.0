"""Exercise independent Coordinator processes sharing one private PostgreSQL database."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass, replace
from pathlib import Path
from unittest.mock import Mock, patch
import re
import os
import selectors
import socket
import subprocess
import sys
import tempfile
import time
import uuid

from aio_image import FRESH_DISK_START_SECONDS, SDK_CONTRACT_RATES, SDK_LIFECYCLE_SECONDS, create_image, disk_args
from postgres_fixture import sql
from coordinator_directory_fixture import disk_directory_sql
from coordinator_resource_topology import ResourceTransfers
from consul_registration import exercise as exercise_consul


TEST_CLUSTER_ID = 7401


def identity():
    return uuid.uuid4().hex


@dataclass(frozen=True)
class Report:
    node: str
    disk: str
    port: int
    attempt: str
    period: int = 15
    ip: str = "127.0.0.1"
    sn: int = 1
    accepts_new_groups: bool = True
    rdma_port: int = 0

    def fields(self, session=0):
        ports = f"{self.port}/{self.rdma_port}" if self.rdma_port else self.port
        return ["REPORT", self.node, self.disk, self.ip, ports, self.period, session, self.attempt, self.sn, int(self.accepts_new_groups)]


def disk_ports(field):
    if "/" in field:
        tcp, rdma = field.split("/")
        return int(tcp), int(rdma)
    return int(field)


def call(port, fields, *, drop=False, cluster_id=TEST_CLUSTER_ID):
    if fields[0] == "LIST" and len(fields) == 3:
        fields = [*fields, 0]
    if (fields[0] == "META" and len(fields) == 6) or (fields[0] == "REPORT" and len(fields) == 10):
        fields = [*fields, ""]
    frame = "\t".join(map(str, ["KRS9", *fields, cluster_id])).encode()
    assert len(frame) < 384
    with socket.create_connection(("127.0.0.1", port), timeout=4) as conn:
        conn.sendall(frame.ljust(384, b"\0"))
        if drop:
            return
        stream = conn.makefile("rb")
        response = stream.read(384)
        if len(response) != 384:
            raise EOFError(f"incomplete Coordinator reply ({len(response)} bytes)")
        version, kind, code, session, wait, ip, port, remaining, count, reply_cluster_id, hint, cause, mode, revision, reason = response.rstrip(b"\0").decode().split("\t")
        assert (version, kind) == ("KRS9", "REPLY") and 0 <= int(count) <= 64
        rows = []
        for _ in range(int(count)):
            frame = stream.read(384)
            if len(frame) != 384:
                raise EOFError(f"incomplete Coordinator disk record ({len(frame)} bytes)")
            record = frame.rstrip(b"\0").decode().split("\t")
            if fields[0] == "DISCOVER":
                tag, kind, addr, portno = record
                assert (tag, kind) == ("KRS9", "MS")
                rows.append((addr, int(portno)))
                continue
            tag, kind, node, disk, addr, portno, token, accepts, lease, access, disk_revision = record
            assert (tag, kind) == ("KRS9", "DISK")
            rows.append((node, disk, addr, disk_ports(portno), int(token), bool(int(accepts)), int(lease)))
    return int(code), int(session), int(wait), ip, disk_ports(port), reason, int(remaining), rows, int(reply_cluster_id), mode, int(revision)


def expect(port, fields, code=0, cluster_id=TEST_CLUSTER_ID):
    result = call(port, fields, cluster_id=cluster_id)
    # A quorum change can lose the commit acknowledgement for a valid REPORT.
    # Replay the identical attempt and heartbeat sequence so Coordinator returns the original session.
    if code == 0 and fields[0] == "REPORT" and fields[7]:
        for delay in (0.02, 0.1, 0.5, 1):
            if result[0] != 12:
                break
            time.sleep(delay)
            result = call(port, fields, cluster_id=cluster_id)
    assert result[0] == code, (fields, result)
    return result


def report_reply_regression():
    fields = Report(identity(), identity(), 31181, identity()).fields()
    with patch(f"{__name__}.call", side_effect=[(12,), (0, 37)]) as rpc, patch.object(time, "sleep"):
        assert expect(7, fields) == (0, 37)
        assert rpc.call_count == 2 and rpc.call_args_list[0] == rpc.call_args_list[1]
    # Tests that inspect the ambiguous outcome directly must still observe it on the first attempt.
    with patch(f"{__name__}.call", return_value=(12,)) as rpc:
        assert expect(7, fields, 12) == (12,) and rpc.call_count == 1


def wait_for_expired_route(port, holder, session):
    # RESOLVE cannot renew the lease. Only the original holder may be visible until the store observes expiry.
    route = ["RESOLVE", holder.node, holder.disk]
    deadline = time.monotonic() + 10
    while True:
        reply = call(port, route)
        if reply[0] == 11:
            assert reply[5] == "disk has no live endpoint", (route, reply)
            return
        assert (reply[0], reply[1], reply[3], reply[4]) == (0, session, holder.ip, holder.port), (route, reply)
        if time.monotonic() >= deadline:
            raise TimeoutError(f"disk lease did not expire: {route}, session={session}")
        time.sleep(0.05)


def wait_for_takeover(port, contender, previous_session):
    # A peer also observes the old heartbeat for two periods before granting a different endpoint.
    deadline = time.monotonic() + 10
    while True:
        reply = call(port, contender.fields())
        if reply[0] == 0:
            assert reply[1] and reply[1] != previous_session, reply
            return
        assert reply[0] == 8 and reply[2] > 0, reply
        if time.monotonic() >= deadline:
            raise TimeoutError(f"takeover remained busy: {contender.disk}, retry_after_us={reply[2]}")
        time.sleep(min(0.1, reply[2] / 1_000_000))


def check_delayed_lease_expiry():
    holder = Report("node", "disk", 31003, "attempt", period=1)
    contender = replace(holder, port=31002, attempt="new")
    live = (0, 7, 0, holder.ip, holder.port, "")
    expired = (11, 0, 0, "", 0, "disk has no live endpoint")
    # The store still serves the incumbent after 2.2 seconds. Once it expires, the observing Coordinator may still fence takeover.
    with patch(__name__ + ".call", side_effect=[live, live, expired, (8, 0, 50000), (0, 8)]) as probe, \
         patch.object(time, "monotonic", side_effect=[0, 2.2, 3, 3.1, 3.15]), patch.object(time, "sleep"):
        wait_for_expired_route(9000, holder, 7)
        wait_for_takeover(9001, contender, 7)
    assert [args for args, _ in probe.call_args_list] == (
        [(9000, ["RESOLVE", holder.node, holder.disk])] * 3 + [(9001, contender.fields())] * 2)


@contextmanager
def running(binary, port=0, ready=True, cluster_id=TEST_CLUSTER_ID, arguments=None):
    args = arguments if arguments is not None else ["serve", f"--port={port}", f"--cluster-id={cluster_id}"]
    process = subprocess.Popen([binary, *args], stdout=subprocess.PIPE, text=True)
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            assert selector.select(10), "Coordinator startup timed out"
        line = process.stdout.readline().split()
        assert line[:2] == ["listening", "127.0.0.1"], (line, process.poll())
        port = int(line[2])
        if ready:
            wait_ready(port, cluster_id)
        yield port
    finally:
        process.terminate()
        assert process.wait(timeout=10) == 0
        process.stdout.close()


def wait_ready(port, cluster_id=TEST_CLUSTER_ID):
    deadline = time.monotonic() + 10
    while call(port, ["LIST", "", 1], cluster_id=cluster_id)[0] == 11:
        assert time.monotonic() < deadline, "Coordinator schema readiness timed out"
        time.sleep(0.03)
    expect(port, ["LIST", "", 1], cluster_id=cluster_id)


def wait_placement_disks(port, expected, check_live):
    # Identity registration can precede the first capacity report used for placement.
    deadline = time.monotonic() + 30
    while True:
        check_live()
        page = call(port, ["LIST", "", 64])
        eligible = {(node, disk) for node, disk, _, _, _, accepts, lease in page[7] if accepts and lease > 0}
        if page[0] == 0 and expected <= eligible:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Coordinator did not publish every eligible test disk: missing {expected - eligible}")
        time.sleep(.1)


def same_attempt_and_fencing(a, b):
    old = Report(identity(), identity(), 31001, identity())
    route = ["RESOLVE", old.node, old.disk]
    call(a, old.fields(), drop=True)
    # Resolve through a different Coordinator before retrying, proving the dropped reply committed.
    deadline = time.monotonic() + 3
    while True:
        observed = call(b, route)
        if observed[0] != 2:
            assert observed[0] == 0, observed
            break
        assert time.monotonic() < deadline
        time.sleep(0.01)
    first = expect(b, old.fields())[1]
    assert first and expect(a, old.fields())[1] == first
    with ThreadPoolExecutor(max_workers=8) as pool:
        peers = [a, b] * 12
        assert all(reply[1] == first for reply in pool.map(lambda peer: expect(peer, old.fields()), peers))
    expect(a, replace(old, disk=identity()).fields(), 4)
    fresh = replace(old, attempt=identity())
    current = expect(b, fresh.fields())[1]
    assert current != first
    expect(a, old.fields(first), 4)
    expect(a, old.fields(), 4)
    expect(a, replace(fresh, node=identity(), attempt=identity()).fields(), 4)
    expect(b, ["RESOLVE", identity(), old.disk], 2)
    assert expect(a, route)[3:5] == (old.ip, old.port)
    # Full disks remain routable. Both Coordinator instances must agree on the exact accepted heartbeat.
    cursor = f"{int(old.disk,16)-1:032x}"
    full = replace(fresh, sn=fresh.sn + 1, accepts_new_groups=False)
    expect(a, full.fields(current))
    record = expect(b, ["LIST", cursor, 1])[7][0]
    assert record[:6] == (old.node, old.disk, old.ip, old.port, current, False) and record[6] > 0
    expect(b, replace(full, accepts_new_groups=True).fields(current), 4)
    assert expect(a, route)[3:5] == (old.ip, old.port)
    expect(b, replace(full, sn=full.sn + 1, accepts_new_groups=True).fields(current))
    assert expect(a, ["LIST", cursor, 1])[7][0][5]
    # The same listener can acquire a new disk. Its old disk stays bound to its node.
    replacement = replace(fresh, node=identity(), disk=identity(), attempt=identity())
    expect(a, replacement.fields())
    expect(b, route, 11)
    expect(a, fresh.fields(current), 4)
    expect(a, replace(fresh, node=replacement.node, attempt=identity()).fields(), 4)
    expect(a, ["bad", old.node, old.disk], 26)


def delayed_heartbeat(a, b):
    holder = Report(identity(), identity(), 31008, identity(), period=1)
    session = expect(a, holder.fields())[1]
    longer = replace(holder, sn=2, period=15)
    expect(b, longer.fields(session))
    expect(a, holder.fields(session), 4)
    expect(a, holder.fields(), 4)
    expect(b, replace(longer, period=1).fields(session), 4)
    contender = replace(holder, port=31009, attempt=identity())
    assert expect(a, contender.fields(), 8)[2] > 20_000_000
    expect(b, replace(longer, sn=3, period=1).fields(session))


def transport_routes(a, b):
    first = Report(identity(), identity(), 0, identity(), rdma_port=31234)
    second = Report(identity(), identity(), 31235, identity(), rdma_port=31234)
    initial = expect(a, first.fields())[1]
    assert expect(b, ["RESOLVE", first.node, first.disk])[3:5] == (first.ip, (0, 31234))
    expect(a, first.fields(initial))
    replacement = expect(b, second.fields())[1]
    expect(a, ["RESOLVE", first.node, first.disk], 11)
    assert expect(a, ["RESOLVE", second.node, second.disk])[3:5] == (second.ip, (31235, 31234))
    expect(b, replace(second, rdma_port=31236).fields(replacement), 4)
    expect(a, second.fields(replacement))


def competing(a, b):
    one = Report(identity(), identity(), 31002, identity(), period=1)
    two = replace(one, port=31003, attempt=identity())
    with ThreadPoolExecutor(max_workers=2) as pool:
        calls = [pool.submit(call, a, one.fields()), pool.submit(call, b, two.fields())]
        replies = [x.result() for x in calls]
    assert sorted(x[0] for x in replies) == [0, 8], replies
    winner, loser = (one, two) if not replies[0][0] else (two, one)
    session = next(x[1] for x in replies if x[0] == 0)
    assert expect(b, loser.fields(), 8)[2] > 0
    time.sleep(1.1)
    winner = replace(winner, sn=winner.sn + 1)
    expect(a, winner.fields(session))
    assert expect(b, loser.fields(), 8)[2] > 1_000_000
    time.sleep(1.1)
    expect(b, loser.fields(), 8)
    wait_for_expired_route(a, winner, session)
    expect(a, winner.fields(), 2)
    wait_for_takeover(b, loser, session)
    expect(a, winner.fields(session), 4)


def siblings(a, b):
    old = Report(identity(), identity(), 31004, identity(), period=1)
    sibling = replace(old, disk=identity(), port=31005, attempt=identity())
    new = replace(old, ip="127.0.0.2", attempt=identity())
    old_session = expect(a, old.fields())[1]
    token = expect(b, sibling.fields())[1]
    expect(a, new.fields(), 8)
    # Keep the sibling live across the old disk's expiry so it still fences a node address change.
    sibling = replace(sibling, sn=sibling.sn + 1, period=15)
    expect(b, sibling.fields(token))
    wait_for_expired_route(b, old, old_session)
    expect(a, new.fields(), 8)
    sibling = replace(sibling, sn=sibling.sn + 1, period=1)
    expect(b, sibling.fields(token))
    expect(a, new.fields(), 8)
    wait_for_expired_route(b, sibling, token)
    wait_for_takeover(a, new, old_session)
    expect(b, sibling.fields(token), 4)


@contextmanager
def membership_cs(binary, coordinators):
    # The C and C++ probes write at most 4 MiB per Chunk. Small reservations leave room for their concurrent
    # Chunks and keep first-boot zeroing proportional to this test's workload.
    with tempfile.TemporaryDirectory(prefix="coordinator-cs.", dir=os.environ.get("KYTE_TEST_DATA")) as tmp:
        path = Path(tmp)
        data = path / "data"
        create_image(data, 128)
        args = [binary, *disk_args(data, path / "meta"), *SDK_CONTRACT_RATES, "--spdk-chunk-mib=8",
                "--format-spdk", f"--node-config-dir={path / 'node'}", f"--coordinator-endpoints={coordinators}",
                f"--cpu-lock-file={path / 'cpu.lock'}", "--heartbeat-interval-seconds=1"]
        log_path = path / "cs.log"
        with log_path.open("w") as log:
            cs = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)

            def wait(pattern, seconds=15):
                deadline = time.monotonic() + seconds
                while True:
                    content = log_path.read_text()
                    if cs.poll() is not None:
                        raise AssertionError(f"CS exited with {cs.returncode} waiting for {pattern}\n{content}")
                    match = re.search(pattern, content)
                    if match:
                        return match.groups()
                    if time.monotonic() >= deadline:
                        raise AssertionError(f"CS did not log {pattern} within {seconds} s\n{content}")
                    time.sleep(0.05)

            try:
                # First boot zeroes the complete AIO image before opening the listener. Membership has its own deadline.
                port, = wait(r"listening 127\.0\.0\.1:(\d+)", FRESH_DISK_START_SECONDS)
                yield port, wait
            finally:
                cs.terminate()
                try:
                    cs.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    cs.kill()
                    cs.wait()
            assert cs.returncode == 0, log_path.read_text()


def check_membership_startup_deadlines():
    # Drive the actual listener and membership polling loops without depending on the runner's disk speed.
    elapsed_ms = 0
    output = None
    child = Mock(returncode=0)
    child.poll.return_value = None

    def launch(args, stdout, stderr):
        nonlocal output
        output = stdout
        return child

    def advance(seconds):
        nonlocal elapsed_ms
        previous = elapsed_ms
        elapsed_ms += round(seconds * 1000)
        for due, line in ((45000, "listening 127.0.0.1:30123"), (55000, "registered member")):
            if previous < due <= elapsed_ms:
                print(line, file=output, flush=True)

    with patch.object(subprocess, "Popen", side_effect=launch), \
         patch.object(time, "monotonic", side_effect=lambda: elapsed_ms / 1000), \
         patch.object(time, "sleep", side_effect=advance):
        with membership_cs("test-cs", "127.0.0.1:1") as (port, wait):
            assert port == "30123"
            wait("registered member")
            start = elapsed_ms
            try:
                wait("missing heartbeat")
            except AssertionError as error:
                assert "missing heartbeat" in str(error) and 15000 <= elapsed_ms - start < 15100
            else:
                raise AssertionError("an absent heartbeat must exhaust its own deadline")


def live_cs(binary, client, a, b, stop_first):
    with membership_cs(binary, f"localhost:{a},127.0.0.1:{b}") as (port, wait):
        node_id, disk_id = wait(r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})", 20)
        route = ["RESOLVE", node_id, disk_id]
        assert expect(b, route)[3:5] == ("127.0.0.1", int(port))
        stop_first()
        # The original lease is two seconds. Only a renewal at the surviving Coordinator keeps it live.
        time.sleep(2.5)
        assert expect(b, route)[4] == int(port)
        subprocess.run([client, "--case", "client_c", port], check=True, timeout=30)
        subprocess.run([client, "--case", "sdk", "exercise", port], check=True, timeout=SDK_LIFECYCLE_SECONDS)


def cs_before_coordinator(binary, client, coordinator):
    with socket.socket() as reserve, socket.socket() as meta, socket.socket() as losing_ms:
        # Keep the offline Coordinator port reserved until the test explicitly starts its listener.
        reserve.bind(("127.0.0.1", 0))
        coordinator_port = reserve.getsockname()[1]
        meta.bind(("127.0.0.1", 0))
        meta_port = meta.getsockname()[1]
        # This loopback address sorts before the healthy MS in the Coordinator directory.
        losing_ms.bind(("127.0.0.0", 0))
        losing_ms.listen(4)
        losing_ms.settimeout(8)
        with membership_cs(binary, f"127.0.0.1:{coordinator_port}") as (port, wait):
            wait(r"coordinator_heartbeat .*code=unavailable")
            subprocess.run([client, "--case", "sdk", "awaiting-membership", port], check=True, timeout=8)
            reserve.close()
            with running(coordinator, coordinator_port):
                node_id, disk_id = wait(r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})")
                assert expect(coordinator_port, ["RESOLVE", node_id, disk_id])[4] == int(port)
                wait(r"meta_heartbeat .*code=unavailable")
                meta.listen(4)
                expect(coordinator_port, ["META", "127.0.0.0", losing_ms.getsockname()[1], identity(), 1, 60])
                expect(coordinator_port, ["META", "127.0.0.1", meta_port, identity(), 1, 60])
                meta.settimeout(8)
                for listener in (losing_ms, losing_ms, meta):
                    conn, _ = listener.accept()
                    with conn:
                        conn.settimeout(4)
                        with conn.makefile("rb") as stream:
                            frame = stream.read(384)
                        assert len(frame) == 384
                        version, op, node, disk, session, cluster_id, free_percent = frame.rstrip(b"\0").decode().split("\t")
                        assert (version, op, node, disk) == ("KMS4", "HEARTBEAT", node_id, disk_id)
                        assert 0 <= int(free_percent) <= 100
                        assert int(cluster_id) == TEST_CLUSTER_ID
                        cursor = f"{int(disk, 16)-1:032x}"
                        assert expect(coordinator_port, ["LIST", cursor, 1])[7][0][4] == int(session)
                        if listener is meta:
                            conn.sendall(f"KMS4\tACK\t{session}\t0\t{cluster_id}\t2\t0".encode().ljust(384, b"\0"))
                subprocess.run([client, "--case", "client_c", port], check=True, timeout=20)


def missing_storage(a, b):
    holder = Report(identity(), identity(), 31007, identity())
    token = expect(a, holder.fields())[1]
    env = os.environ
    def rename(source, destination):
        sql(env, f"ALTER TABLE {source} RENAME TO {destination}")

    rename("rs_disks", "unavailable_disks")
    try:
        expect(b, holder.fields(token), 11)
        expect(a, ["RESOLVE", holder.node, holder.disk], 11)
    finally:
        rename("unavailable_disks", "rs_disks")
    assert expect(b, holder.fields(token))[1] == token


def directory_leases(coordinator, cluster_id):
    with running(coordinator, cluster_id=cluster_id) as port:
        discover = ["DISCOVER", "", 0, 64]
        assert expect(port, discover, cluster_id=0)[8] == cluster_id
        lease = ["META", "127.0.0.1", 23000, identity(), 1, 1]
        expect(port, lease, 33, cluster_id=TEST_CLUSTER_ID)
        assert not expect(port, discover, cluster_id=cluster_id)[7]
        expect(port, lease, cluster_id=cluster_id)
        contender = [*lease[:3], identity(), 1, 1]
        expect(port, contender, 8, cluster_id=cluster_id)
        time.sleep(1.1)
        expect(port, lease, cluster_id=cluster_id)
        time.sleep(1.1)
        assert not expect(port, discover, cluster_id=cluster_id)[7], "replaying a heartbeat extended its lease"
        expect(port, contender, cluster_id=cluster_id)
        expect(port, [*contender[:4], 2, 60], cluster_id=cluster_id)
        expect(port, contender, 4, cluster_id=cluster_id)
        for n in range(1, 66):
            expect(port, ["META", "127.0.0.1", 23000 + n, identity(), 1, 60], cluster_id=cluster_id)
        page = expect(port, discover, cluster_id=cluster_id)[7]
        more = expect(port, ["DISCOVER", *page[-1], 64], cluster_id=cluster_id)[7]
        assert len(page) == 64 and page + more == [("127.0.0.1", 23000 + n) for n in range(66)]

        # Exercise the scale fixture against the current schema and read across the 16-disk node boundary.
        sql(os.environ, disk_directory_sql("postgres", cluster_id, 17))
        disks = expect(port, ["LIST", "", 16], cluster_id=cluster_id)[7]
        assert len(disks) == 16
        disks += expect(port, ["LIST", disks[-1][1], 16], cluster_id=cluster_id)[7]
        assert [(node, disk) for node, disk, *_ in disks] == [
            (f"{1 + i // 16:032x}", f"{1 + i:032x}") for i in range(17)]
        assert all(eligible and lease > 0 for *_, eligible, lease in disks)


def disk_policy_contract(a, b, token):
    disk = Report(identity(), identity(), 31181, identity(), period=1)
    session = expect(a, disk.fields())[1]

    def policy(coordinator, mode, rev, code=0, ip=disk.ip, secret=token):
        return expect(coordinator, ["POLICY", disk.disk, ip, disk.node, mode, rev, secret], code)

    def record(include_offline=False):
        cursor = f"{int(disk.disk, 16)-1:032x}"
        return expect(b, ["LIST", cursor, 1, int(include_offline)])[7]

    assert policy(a, "get", 0)[9:] == ("active", 0)
    policy(a, "offline", 0, 4, ip="127.0.0.2")
    assert call(a, ["POLICY", disk.disk, disk.ip, disk.node, "offline", 0, identity()])[0] != 0
    assert policy(a, "no-allocate", 0)[9:] == ("no-allocate", 1)
    assert not record()[0][5] and expect(b, ["RESOLVE", disk.node, disk.disk])[4] == disk.port
    assert expect(b, disk.fields(session))[9:] == ("no-allocate", 1)
    assert policy(b, "offline", 1)[9:] == ("offline", 2)
    assert policy(a, "offline", 1)[9:] == ("offline", 2)  # Lost mutation reply.
    policy(a, "active", 0, 4)
    # A stopped CS cannot receive the new policy; only lease expiry is definitive absence.
    assert expect(b, ["RESOLVE", disk.node, disk.disk], 8)[0] == 8
    deadline = time.monotonic() + 5
    while call(b, ["RESOLVE", disk.node, disk.disk])[0] != 11:
        assert time.monotonic() < deadline
        time.sleep(.04)
    assert not any(row[1] == disk.disk for row in record())
    assert record(True)[0][1:7] == (disk.disk, "", 0, 0, False, 0)
    # Re-registration never resets the policy. A late change cannot undo the operator's newer decision.
    assert expect(a, replace(disk, attempt=identity()).fields())[9:] == ("offline", 2)
    assert policy(b, "active", 2)[9:] == ("active", 3)
    policy(a, "no-allocate", 0, 4)
    assert expect(a, ["RESOLVE", disk.node, disk.disk])[4] == disk.port


def main(coordinator, *cs):
    report_reply_regression()

    def command(*args, ok):
        p = subprocess.run([coordinator, *args], capture_output=True, text=True, timeout=8)
        assert (p.returncode == 0) == ok, (args, p.stdout, p.stderr)
        return p.stderr

    os.environ.pop("KYTE_COORDINATOR_CLUSTER_ID", None)
    command("schema", "apply", ok=False)  # Provisioning requires an explicit identity.
    os.environ["KYTE_COORDINATOR_CLUSTER_ID"] = str(TEST_CLUSTER_ID)
    command("schema", "check", ok=False)
    exercise_consul(coordinator, TEST_CLUSTER_ID, running, expect, wait_ready, lambda: command("schema", "apply", ok=True))
    # An explicitly old version is refused without rewriting the operator's catalog.
    sql(os.environ, "UPDATE kyte_schema_versions SET version=1 WHERE component='rootserver'")
    assert "schema Coordinator found version 1" in command("schema", "check", ok=False)
    command("schema", "apply", ok=False)
    assert sql(os.environ, "SELECT version FROM kyte_schema_versions WHERE component='rootserver'") == "1"
    sql(os.environ, "DELETE FROM kyte_schema_versions WHERE component='rootserver'")
    command("schema", "apply", ok=False)
    assert sql(os.environ, "SELECT count(*) FROM rs_clusters") == "1"
    assert sql(os.environ, "SELECT count(*) FROM kyte_schema_versions WHERE component='rootserver'") == "0"
    sql(os.environ, "INSERT INTO kyte_schema_versions(component,version) VALUES('rootserver',6)")
    command("schema", "apply", ok=True)
    command("schema", "check", ok=True)
    other = TEST_CLUSTER_ID + 1
    command("schema", "check", f"--cluster-id={other}", ok=False)
    command("schema", "apply", f"--cluster-id={other}", ok=True)
    directory_leases(coordinator, other)
    with ExitStack() as all_instances:
        token_path = Path(all_instances.enter_context(tempfile.TemporaryDirectory())) / "disk-admin"
        token = identity()
        token_path.write_text(token + "\n")
        all_instances.enter_context(patch.dict(os.environ, KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE=str(token_path)))
        first = ExitStack()
        all_instances.callback(first.close)
        a = first.enter_context(running(coordinator))
        b = all_instances.enter_context(running(coordinator))
        resources = ResourceTransfers(TEST_CLUSTER_ID)
        resources.exercise(a, b)
        disk_policy_contract(a, b, token)
        same_attempt_and_fencing(a, b)
        competing(a, b)
        transport_routes(a, b)
        delayed_heartbeat(a, b)
        siblings(a, b)
        missing_storage(a, b)
        persistent = Report(identity(), identity(), 31006, identity(), period=60, accepts_new_groups=False)
        session = expect(a, persistent.fields())[1]
        expect(a, ["POLICY", persistent.disk, persistent.ip, persistent.node, "no-allocate", 0, token])
        if cs:
            check_membership_startup_deadlines()
            cs_before_coordinator(*cs, coordinator)
            live_cs(*cs, a, b, first.close)
        first.close()
        with running(coordinator) as restarted:
            resources.restarted(restarted)
            replay = expect(restarted, persistent.fields())
            assert replay[1] == session and replay[9:] == ("no-allocate", 1)
            cursor = f"{int(persistent.disk,16)-1:032x}"
            assert not expect(restarted, ["LIST", cursor, 1])[7][0][5]
            assert expect(restarted, ["RESOLVE", persistent.node, persistent.disk])[4] == persistent.port
    print("PASS two-Coordinator membership, durable retries, fencing, takeover and restart", flush=True)


if __name__ == "__main__":
    if sys.argv[1:] == ["--test-lease-probes"]:
        check_delayed_lease_expiry()
    else:
        main(*sys.argv[1:])
