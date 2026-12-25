"""Linux page-cache coherence checks using real, independent file descriptions."""

import mmap
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import resource
import signal
import tempfile
import threading


def child(operation, expected=0):
    pid = os.fork()
    if pid == 0:
        try:
            resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
            operation()
        except BaseException:
            os._exit(1)
        os._exit(0)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == expected, (status, expected)


def shared(file):
    return mmap.mmap(file.fileno(), 0, flags=mmap.MAP_SHARED, prot=mmap.PROT_READ)


def check_local(root):
    if not __debug__:
        raise RuntimeError("page cache checks require Python assertions")
    page = mmap.PAGESIZE
    original = bytes(range(251)) * (page * 6 // 251 + 1)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        path = Path(tmp) / "file"
        alias = path.with_name("alias")
        with path.open("x+b", buffering=0) as created:
            assert created.write(original) == len(original)
            with shared(created) as view:
                assert view[:] == original
        alias.symlink_to(path.name)
        with alias.open("rb", buffering=0) as reader, shared(reader) as view:
            assert view[:] == original
            offset, patch = page - 3, b"cross-page"
            expected = original[:offset] + patch + original[offset + len(patch):]

            def write():
                with path.open("r+b", buffering=0) as f:
                    assert os.pwrite(f.fileno(), patch, offset) == len(patch)
                    # No fsync or close before checking the inherited reader and mapping.
                    assert os.pread(reader.fileno(), len(original), 0) == expected
                    assert view[:] == expected

            child(write)
            assert view[:] == expected
            with path.open("r+b", buffering=0) as writer:
                assert os.pwrite(writer.fileno(), b"!", 0) == 1
                assert view[:4] == b"!" + original[1:4]
                writer.truncate(page + 2)
                assert os.pread(reader.fileno(), page, page) == expected[page:page + 2]
                assert view[page + 2:2 * page] == bytes(page - 2)
                child(lambda: view[2 * page], -signal.SIGBUS)
                writer.truncate(len(original))
                expected = b"!" + expected[1:page + 2] + bytes(len(original) - page - 2)
                assert view[:] == expected
                os.posix_fadvise(reader.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                assert reader.read() == expected
        # A live mapping pins its inode after close, unlink and atomic replacement.
        with alias.open("rb") as f:
            view = shared(f)
        with view:
            alias.unlink()
            temp = path.with_name("temp")
            temp.write_bytes(original)
            os.replace(temp, path)
            assert path.read_bytes() == original
            assert view[:] == expected
        with path.open("rb") as f, shared(f) as view:
            assert view[:] == original
            with path.open("rb") as other:
                os.posix_fadvise(other.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                assert os.pread(other.fileno(), len(original) + page, 0) == original
    print("TEST shared read-only mmap, partial write, alias, truncate, SIGBUS and replacement PASS", flush=True)


def check_reopen(path, expected):
    # Check both faults and pread on new descriptions. Explicitly check EOF
    # so stale tails and zero-padded short replies cannot pass the test.
    with path.open("rb", buffering=0) as f:
        assert os.fstat(f.fileno()).st_size == len(expected)
        if expected:
            with shared(f) as view:
                assert view[:] == expected, (path, view[:16], expected[:16])
        assert os.pread(f.fileno(), len(expected) + 1, 0) == expected
    assert path.read_bytes() == expected


def check_remote(left, right, rewrite):
    """One writer and successive opens through another live FUSE superblock."""
    assert left.stat().st_dev != right.stat().st_dev
    a, b = left / "old-link", next(right.glob("moved-*"))
    assert a.stat().st_ino == b.stat().st_ino
    expected = bytes(range(251)) * 1100
    a.write_bytes(expected)
    check_reopen(b, expected)
    before = b.stat()
    # Keep the old mapping and its file alive. Only new opens are covered
    # by close-to-open. Do not rely on eviction after last close.
    with b.open("rb") as pinned, shared(pinned) as old:
        assert old[:] == expected
        rewrite(a)
        expected = expected[:4093] + b"UPDATE" + expected[4099:]
        assert before.st_mtime_ns == b.stat().st_mtime_ns
        # The kernel may refill the same inode through a previous open
        # description. After a new open, neither a hard-link alias nor
        # a fault on the old mapping may reinsert the preceding bytes.
        with b.open("rb", buffering=0) as fresh:
            old.madvise(mmap.MADV_DONTNEED)
            os.posix_fadvise(pinned.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            assert os.pread(pinned.fileno(), 8192, 0) == expected[:8192]
            assert os.pread(fresh.fileno(), 8192, 0) == expected[:8192]
        # Race cold and warm opens immediately after a remote update. The
        # kernel processes each OPEN reply in a different calling task.
        start = threading.Barrier(8, timeout=20)

        def reopen():
            start.wait()
            check_reopen(b, expected)

        with ThreadPoolExecutor(max_workers=start.parties) as readers:
            attempts = [readers.submit(reopen) for _ in range(start.parties)]
            for attempt in attempts:
                attempt.result(timeout=30)
        for i in range(12):
            with a.open("r+b", buffering=0) as writer:
                offset = (i * 49157) % (len(expected) - 4096)
                block = bytes([i + 1]) * 4096
                assert os.pwrite(writer.fileno(), block, offset) == len(block)
                expected = expected[:offset] + block + expected[offset + len(block):]
                if i % 3:
                    (os.fsync if i % 3 == 1 else os.fdatasync)(writer.fileno())
                    check_reopen(b, expected)
            check_reopen(b, expected)
        for size in (8193, 0, 65536):
            os.truncate(a, size)
            expected = expected[:size].ljust(size, b"\0")
            check_reopen(b, expected)
    with b.open("ab", buffering=0) as appender:
        assert appender.write(b"tail") == 4
    check_reopen(a, expected + b"tail")
    with a.open("rb") as pinned, shared(pinned) as old:
        assert old[:] == expected + b"tail"
        temp = right / "new-file"
        temp.write_bytes(b"replacement")
        os.replace(temp, right / a.name)
        check_reopen(a, b"replacement")
        assert old[:] == expected + b"tail"
        check_reopen(left / b.name, expected + b"tail")
        a.unlink()
        (right / a.name).write_bytes(b"new inode")
        check_reopen(a, b"new inode")
    print("TEST independent mounts, equal mtime/size, cross-shard hard link, close/sync and replacement PASS",
          flush=True)


def check_failover(left, right, transition):
    """Keep both clients and populated mappings alive across owner changes."""
    from contextlib import ExitStack
    from locking import check_conflict, verify_conflict
    from metadata_races import (SmallReopen, check_cached_opens, check_parallel_directory, check_replacements,
                                check_transition, check_writer_eof, migrating_file)
    from writers import after_release, expect_busy
    import errno
    import time

    transient = {errno.ESTALE, errno.EHOSTUNREACH, errno.EAGAIN, errno.EBUSY, errno.ETIMEDOUT}
    retries = 0

    def ready(fn, *args):
        # Only retry lookup/read-only checks and non-mutating opens while
        # the SDK learns new routes. Never retry a write or a byte mismatch.
        nonlocal retries
        deadline = time.monotonic() + 30
        while True:
            try:
                return fn(*args)
            except OSError as e:
                if e.errno not in transient or time.monotonic() > deadline:
                    raise
                retries += 1
                time.sleep(0.1)

    check_cached_opens(left, right)
    check_parallel_directory(left, right)
    check_writer_eof(left)
    check_replacements(left, right)
    with ExitStack() as pins:
        by_shard = {}
        for i in range(128):
            path = left / f"owner-{i}"
            path.touch()
            by_shard[path.stat().st_ino & 0xffff] = path
            if len(by_shard) == 2:
                break
        assert sorted(by_shard) == [0, 1]
        # POSIX close of *any* fd on the same process/inode releases all
        # record locks. Use a distinct sentinel per shard so the regular
        # close-to-open workload cannot release its own lock before a kill.
        sentinels = {}
        for i in range(128):
            path = left / f"sentinel-{i}"
            path.touch()
            sentinels[path.stat().st_ino & 0xffff] = path
            if len(sentinels) == 2:
                break
        assert sorted(sentinels) == [0, 1]
        probes = {}
        for shard, path in sentinels.items():
            os.setxattr(by_shard[shard], "user.shard", bytes([shard]))
            holder = pins.enter_context(path.open("r+b", buffering=0))
            probes[shard] = pins.enter_context((right / path.name).open("r+b", buffering=0))
            check_conflict(holder, probes[shard])
        # Keep an ordinary positioned writer alive across the entire owner
        # sequence. Its data grant is distinct from the lock sentinels.
        held = pins.enter_context(by_shard[0].open("r+b", buffering=0))
        rival = pins.enter_context((right / by_shard[0].name).open("r+b", buffering=0))
        # Drop the final link on one mount, then reuse its name. Keep the
        # last page cold so a kernel cache hit cannot mask a stale NM grant.
        victim = migrating_file(left, "unlinked")
        tail = 4 << 20
        with victim.open("r+b", buffering=0) as old:
            assert old.write(b"original") == 8
            assert os.pwrite(old.fileno(), b"a" * 4096, tail) == 4096
        target = right / victim.name
        stale = pins.enter_context(target.open("rb", buffering=0))
        identity = os.fstat(stale.fileno()).st_ino
        victim.unlink()
        with victim.open("wb", buffering=0) as new:
            assert os.pwrite(new.fileno(), b"b" * 4096, tail) == 4096
        assert victim.stat().st_ino != identity
        assert os.pread(stale.fileno(), 8, 0) == b"original"

        def replacement():
            with target.open("rb", buffering=0) as new:
                assert os.fstat(new.fileno()).st_ino != identity
                assert os.pread(new.fileno(), 4096, tail) == b"b" * 4096

        small = [SmallReopen(left, right, size) for size in (1024, 4096)]
        # Use distinct names. Linux can serialize repeated lookups of a
        # single dentry before those requests reach the FUSE window.
        samples = []
        for index in range(24):
            path = right / f"queued-{index}"
            data = bytes([index + 1]) * 4096
            path.write_bytes(data)
            samples.append((left / path.name, path.stat().st_ino, data))

        acknowledged = {}
        readers = {}
        for step, phase in enumerate(("warm", "takeover", "return", "offline", "restart")):
            if phase in ("takeover", "return", "offline"):
                check_transition(phase, transition, readers, transient, samples)
            elif step:
                transition(phase)
            if phase == "offline":
                for path in list(by_shard.values()) + [sample.path for sample in small]:
                    try:
                        with (right / path.name).open("rb"):
                            raise AssertionError("cached OPEN succeeded without an owner")
                    except OSError as e:
                        # With both endpoints down the peer can also return
                        # a terminal I/O error. Accept it only in this outage.
                        if e.errno != errno.EIO and e.errno not in transient:
                            raise
                        print(f"TEST offline open errno={e.errno}", flush=True)
                print("TEST unavailable owners reject cached opens PASS", flush=True)
                continue
            ready(replacement)
            if step:
                def stale_read():
                    try:
                        data = os.pread(stale.fileno(), 4096, tail)
                    except OSError as error:
                        if error.errno == errno.ESTALE:
                            return
                        raise
                    raise AssertionError(f"stale handle returned {len(data)} bytes")

                ready(stale_read)
                print(f"TEST {phase} stale descriptor rejected, replacement intact PASS", flush=True)
            for sample in small:
                ready(sample.reopen, pins)
                # Refresh the writer mount's route before a non-retriable edit.
                if step:
                    assert ready(sample.alias.stat).st_ino == sample.inode
                if phase == "restart":
                    sample.recreate()
                else:
                    sample.overwrite(3 + step)
            print(f"TEST {phase} inline and single-extent reopens, equal size and mtime PASS", flush=True)
            for shard, path in by_shard.items():
                peer = right / path.name
                if step:
                    # Previous successful close must survive failover before
                    # any new writer is allowed to replace the bytes.
                    ready(check_reopen, peer, acknowledged[shard])
                assert ready(os.getxattr, peer, "user.shard") == bytes([shard])
                # Do not retry a grant. Any false success is a test failure.
                verify_conflict(probes[shard])
                # Exercise deferred full blocks on the migrating shard
                # and a synchronous partial tail on its neighbor.
                size = 65536 if shard == 0 else 65536 + 17
                data = bytes([2 * step + shard + 1]) * size
                with ready(path.open, "r+b", 0) as writer:
                    assert writer.write(data) == size
                if not shard:
                    expect_busy(os.pwrite, rival.fileno(), b"forbidden", 0)
                check_reopen(peer, data)
                reader = pins.enter_context(peer.open("rb"))
                pinned = pins.enter_context(shared(reader))
                assert pinned[:] == data
                if phase != "restart":
                    # The other mount keeps the old pages. A new successful
                    # close is the last edit before we kill or move its owner.
                    acknowledged[shard] = bytes([0xa0 + 2 * step + shard]) * size
                    # Race fresh opens on the writer mount. Only fstat the
                    # peer's pin so its cached old pages survive the change.
                    readers[shard] = path, reader, path.stat().st_ino, acknowledged[shard]
                    with path.open("r+b", buffering=0) as writer:
                        assert writer.write(acknowledged[shard]) == size
                verify_conflict(probes[shard])
            print(f"TEST {phase} both shards, committed data, xattrs, locks and new mappings PASS retries={retries}",
                  flush=True)
        # All requests that failed during a transition must be retryable
        # on fresh descriptors once both owners have restarted.
        for path, inode, data in samples:
            with path.open("rb", buffering=0) as fresh:
                assert fresh.read() == data and os.fstat(fresh.fileno()).st_ino == inode
            path.unlink()
        print("TEST 24 independent names reopened after owner restart PASS", flush=True)
        held.close()
        after_release(rival.fileno(), b"b" * 4096)
        rival.close()
        assert by_shard[0].read_bytes()[:4096] == b"b" * 4096
        print("TEST writer exclusion through takeover, return, cold restart and handoff PASS", flush=True)
