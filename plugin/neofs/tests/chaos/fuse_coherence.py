"""Verify cached reopens across NM failure, takeover, failback and cold start."""

import errno
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from chaos_checks import OUTAGE_SECONDS

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "fuse"))
from checkpoint import check_generations, publish
from locking import check_conflict, verify_conflict
from metadata_races import check_replacements
from page_cache import check_failover
from smoke import mounted
from writers import after_release, expect_busy


def expire_mount(binary, address, work, env, survivor):
    path = survivor / "interrupted-writer"
    expected = b"acknowledged-before-mount-loss"
    positioned = survivor / "interrupted-exclusive"
    final = survivor / "committed"
    final.write_bytes(b"before")
    assert final.read_bytes() == b"before"
    checkpoint = b"published" * 8193
    positioned.touch()
    path.touch()
    with path.open("r+b", buffering=0) as observer, positioned.open("r+b", buffering=0) as rival:
        with mounted(binary, address, work, env, "lost", "lost", crash=True) as lost:
            started = time.monotonic()
            fd = os.open(lost / path.name, os.O_RDWR)
            check_conflict(fd, observer)
            assert os.write(fd, expected) == len(expected)
            os.fsync(fd)
            writer = os.open(lost / positioned.name, os.O_WRONLY)
            assert os.pwrite(writer, b"a" * 8192, 0) == 8192
            os.fdatasync(writer)
            # Simulate a trainer that committed step N, then lost the mount
            # after an fsync for N+1 but before its publish rename.
            pending = lost / "pending"
            committed = publish(pending, lost / final.name, checkpoint)
            partial = os.open(pending, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            assert os.write(partial, b"unpublished") == 11
            os.fsync(partial)
        for orphan in (fd, writer, partial):
            try:
                os.close(orphan)
            except OSError as e:
                # A disconnected kernel mount can no longer run its flush.
                if e.errno not in {errno.ENOTCONN, errno.EIO, errno.ENODEV}:
                    raise
        with final.open("rb", buffering=0) as opened:
            assert os.fstat(opened.fileno()).st_ino == committed
            assert opened.read() == checkpoint
        expect_busy(os.pwrite, rival.fileno(), b"bad", 0)
        assert positioned.read_bytes() == b"a" * 8192
        verify_conflict(observer)
        for lock in (fcntl.flock, fcntl.lockf):
            while True:
                try:
                    lock(observer, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() - started > 95:
                        raise AssertionError("an expired mount retained its lock")
                    time.sleep(1)
            # File leases live for 60s. Allow for the guest's clock skew.
            assert time.monotonic() - started > 50, "released a still-live lease"
        after_release(rival.fileno(), b"b" * 4096, timeout=30)
    assert positioned.read_bytes() == b"b" * 4096 + b"a" * 4096
    assert final.read_bytes() == checkpoint
    assert (survivor / "pending").read_bytes() == b"unpublished"
    final.unlink()
    (survivor / "pending").unlink()
    print("TEST crashed publisher preserves last rename and keeps the next step separate PASS", flush=True)
    positioned.unlink()
    assert path.read_bytes() == expected
    path.unlink()
    print("TEST crashed mount, retained locks, lease expiry, data intact PASS", flush=True)


def exercise_mounts(binary, address, work, env, transition):
    with mounted(binary, address, work, env, "left", "left") as left:
        with mounted(binary, address, work, env, "strict", "strict", metadata_ttl_ms=0) as strict:
            check_generations(left, strict, metadata_ttl_ms=0)
            check_replacements(left, strict, strict=True)
        with mounted(binary, address, work, env, "right", "right") as right:
            check_failover(left, right, transition)
            expire_mount(binary, address, work, env, right)
    assert "cached_entries=0 " in (work / "mount-strict.log").read_text()
    report = (work / "mount-right.log").read_text()
    cache = re.search(r"cached_entries=(\d+) retirements=(\d+) open_revalidations=(\d+)", report)
    assert cache and min(map(int, cache.groups())) > 0, "test must exercise positive entries and name retirement"
    print("TEST", cache.group(), flush=True)
    for side in ("left", "right"):
        report = (work / f"mount-{side}.log").read_text()
        window = re.search(r"metadata_peak=(\d+) metadata_limit=(\d+) metadata_submitted=(\d+) metadata_rejected=(\d+)", report)
        assert window, f"{side} did not drain its metadata queue"
        peak, limit, submitted, rejected = map(int, window.groups())
        assert 0 < peak <= min(limit, submitted) and rejected == 0, window.group()
        queue = re.search(r"metadata_deferred=(\d+) deferred_peak=(\d+) "
                          r"deferred_limit=(\d+) metadata_retained_peak=(\d+)", report)
        assert queue, f"{side} did not report deferred admission"
        deferred, deferred_peak, deferred_limit, retained = map(int, queue.groups())
        assert deferred_peak <= deferred <= submitted, queue.group()
        assert deferred_peak <= deferred_limit <= (limit + 1) // 2, queue.group()
        assert max(peak, deferred_peak) <= retained <= limit + deferred_limit, queue.group()
        print("TEST", side, window.group(), queue.group(), flush=True)
    counters = re.search(r"cache_reuse=(\d+) cache_cold=(\d+)", (work / "mount-right.log").read_text())
    assert counters and min(map(int, counters.groups())) > 0, "test must exercise retention and invalidation"
    print("TEST reader", counters.group(), flush=True)


def exercise_fuse(args, stack, work, env, cluster, budget, stop):
    build = args.build.resolve()
    base = [build / "neofs_metaserver", "--coordinator=" + cluster.address, *budget]
    output = stack.enter_context(args.report.open("x")) if args.report else sys.stdout
    subprocess.run([base[0], "mkfs", *base[1:], "--shards=2"], env=env, check=True, timeout=45,
                   stdout=subprocess.DEVNULL)
    nodes, logs, fences = {}, {}, {}

    def start(slot, turn):
        logs[slot] = work / f"coherence-{slot}-{turn}.log"
        command = [*base, f"--nm-id={slot}", "--nm-count=2", "--lease-ms=4000", "--verify-on-open=on",
                   "--inlined-filesize-upper-limit=1024",
                   f"--cache-pages={args.cache_pages}"]
        with logs[slot].open("w") as log:
            nodes[slot] = subprocess.Popen(command, env=env, stdout=log, stderr=log)
        stack.callback(stop, nodes[slot])

    def wait(slot, shard, role):
        deadline = time.monotonic() + 55
        pattern = rf"NeoFS ready .*shard={shard}/2 .*role={role} fence=(\d+)"
        while time.monotonic() < deadline:
            assert nodes[slot].poll() is None, logs[slot]
            matches = re.findall(pattern, logs[slot].read_text(errors="replace"))
            if matches and int(matches[-1]) > fences.get(shard, 0):
                fences[shard] = int(matches[-1])
                return
            time.sleep(0.1)
        raise AssertionError(f"NM {slot} did not take shard {shard} as {role}")

    def crash(slot):
        process = nodes.pop(slot)
        assert process.poll() is None
        process.kill()
        process.wait(timeout=10)

    def transition(phase):
        if phase in ("warm", "restart"):
            if phase == "restart":
                # Both NMs were killed without unregistering. Their CO
                # positions must expire before reusing their preferred slots.
                time.sleep(OUTAGE_SECONDS)
            for slot in range(2):
                start(slot, phase)
                wait(slot, slot, "preferred")
        elif phase == "takeover":
            crash(0)
            wait(1, 0, "takeover")
        elif phase == "return":
            start(0, phase)
            wait(0, 0, "preferred")
        elif phase == "offline":
            crash(1)
            crash(0)
        else:
            raise AssertionError(phase)
        cluster.check_live()
        print(json.dumps(dict(event=phase, fences=fences)), file=output, flush=True)

    transition("warm")
    exercise_mounts(build / "neofs_mount", cluster.address, work, env, transition)
    for node in nodes.values():
        stop(node)
    check = subprocess.run([build / "neofs_fsck", *base[1:]], env=env, capture_output=True,
                           text=True, timeout=90, check=True)
    result = json.loads(check.stdout.strip().splitlines()[-1])
    assert result["result"] == "clean" and result["checked"] == 2, result
    print(json.dumps(dict(event="verified", fsck=result)), file=output, flush=True)
