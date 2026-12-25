"""Linux open descriptions versus one NeoFS data writer per mounted inode."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import errno
import fcntl
import os
import threading
import time


def expect_busy(operation, *args):
    try:
        operation(*args)
    except OSError as error:
        if error.errno != errno.EBUSY:
            raise
        return
    raise AssertionError(f"{operation.__name__} bypassed a live writer")


def after_release(fd, data, timeout=5):
    # The last Linux RELEASE may arrive after close returns. A denied
    # acquisition accepts no bytes. Never retry a partial or uncertain IO.
    deadline = time.monotonic() + timeout
    while True:
        try:
            assert os.pwrite(fd, data, 0) == len(data)
            return
        except OSError as error:
            if error.errno != errno.EBUSY or time.monotonic() > deadline:
                raise
            time.sleep(0.05)


def check_writers(directory, peer):
    path, alias = directory / "writer-data", directory / "writer-alias"
    remote = peer / alias.name
    for block in (4096, 65536):
        count, rounds = 4, 8
        original = bytes(count * rounds * block)
        path.write_bytes(original)
        os.link(path, alias)
        assert remote.read_bytes() == original
        with remote.open("r+b", buffering=0) as rival:
            with ExitStack() as stack:
                files = [stack.enter_context(p.open("r+b", buffering=0)) for p in (path, alias, path, alias)]
                dup = os.dup(files[0].fileno())
                stack.callback(os.close, dup)

                def stripe(i):
                    for j in range(i, count * rounds, count):
                        assert os.pwrite(files[i].fileno(), bytes([j + 1]) * block, j * block) == block

                with ThreadPoolExecutor(count) as workers:
                    list(workers.map(stripe, range(count)))
                expected = b"".join(bytes([j + 1]) * block for j in range(count * rounds))
                assert os.fstat(dup).st_size == len(expected)
                os.posix_fadvise(dup, 0, 0, os.POSIX_FADV_DONTNEED)
                assert os.pread(dup, len(expected), 0) == expected
                expect_busy(os.pwrite, rival.fileno(), b"bad", 0)
                with remote.open("ab", buffering=0) as appender:
                    expect_busy(appender.write, b"bad")
                expect_busy(os.ftruncate, rival.fileno(), 1)
                expect_busy(os.open, remote, os.O_TRUNC | os.O_WRONLY)
                # Both a dup and other writable descriptions survive this close.
                files[1].close()
                assert remote.read_bytes() == expected
                for i, barrier in enumerate((os.fsync, os.fdatasync)):
                    page = bytes([0x91 + i]) * block
                    assert os.pwrite(dup, page, 0) == block
                    barrier(files[2].fileno())
                    expected = page + expected[block:]
                    assert remote.read_bytes() == expected
                expect_busy(os.pwrite, rival.fileno(), b"bad", 0)
            after_release(rival.fileno(), b"new")
            # The rejected append must not turn the rival's next grant
            # into a shared writer that permits a second remote append.
            with path.open("ab", buffering=0) as appender:
                expect_busy(appender.write, b"bad")
        assert path.read_bytes() == b"new" + expected[3:]
        alias.unlink()
        path.unlink()
        print(f"TEST per-inode writers, hard links, barriers, close-to-open, conflict and retry {block} PASS",
              flush=True)

    # Same-size overwrites must be published by the synchronous write
    # itself. Do not let a later close or local stat supply the barrier.
    for flag in (os.O_DSYNC, os.O_SYNC):
        path.write_bytes(b"0" * 4096)
        assert (peer / path.name).read_bytes() == b"0" * 4096
        fd = os.open(path, os.O_WRONLY | flag)
        try:
            for byte in (b"a", b"b"):
                assert os.pwrite(fd, byte * 4096, 0) == 4096
                assert (peer / path.name).read_bytes() == byte * 4096
        finally:
            os.close(fd)
        path.unlink()
    print("TEST O_DSYNC and O_SYNC publish before close PASS", flush=True)

    # No stat or read on the writing mount between pwrite and close.
    # Keep a different writable fd open so RELEASE cannot mask a missing
    # FLUSH. The remote reader starts with equally sized cached pages.
    path.write_bytes(b"0" * 8192)
    remote = peer / path.name
    assert remote.read_bytes() == b"0" * 8192
    with path.open("r+b", buffering=0) as survivor:
        for tag in (b"1", b"2", b"3"):
            with path.open("r+b", buffering=0) as writer:
                assert os.pwrite(writer.fileno(), tag * 4096, 0) == 4096
            assert remote.read_bytes() == tag * 4096 + b"0" * 4096
        assert os.pwrite(survivor.fileno(), b"4" * 4096, 8192) == 4096
    assert remote.read_bytes() == b"3" * 4096 + b"0" * 4096 + b"4" * 4096
    path.unlink()
    print("TEST close alone publishes same-size overwrites and extension PASS", flush=True)

    # Independent opens have separate offsets, dup shares one. A write
    # ordered after another to the same range must win, even through an alias.
    path.touch()
    with path.open("r+b", buffering=0) as one, path.open("r+b", buffering=0) as two:
        assert one.write(b"abc") == 3
        with os.fdopen(os.dup(one.fileno()), "r+b", buffering=0) as dup:
            assert dup.write(b"def") == 3
            assert one.tell() == 6 and two.tell() == 0
        assert two.write(b"12") == 2
        assert os.pread(one.fileno(), 6, 0) == b"12cdef"
        os.ftruncate(two.fileno(), 4)
        assert os.pread(one.fileno(), 6, 0) == b"12cd"
        with path.open("ab", buffering=0) as append:
            assert append.write(b"34") == 2
        assert os.pread(one.fileno(), 6, 0) == b"12cd34"
        fcntl.flock(one, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            fcntl.flock(two, fcntl.LOCK_EX | fcntl.LOCK_NB)
            raise AssertionError("independent flock owners were merged")
        except BlockingIOError:
            pass
        fcntl.flock(one, fcntl.LOCK_UN)
    assert (peer / path.name).read_bytes() == b"12cd34"
    for already_writing in (True, False):
        with path.open("r+b", buffering=0) as old:
            if already_writing:
                assert old.write(b"x" * 4096) == 4096
            alias.write_bytes(b"replacement")
            os.replace(alias, path)
            assert os.fstat(old.fileno()).st_nlink == 0
            assert os.pwrite(old.fileno(), b"z" * 4096, 0) == 4096
            os.fsync(old)
            assert os.pread(old.fileno(), 4096, 0) == b"z" * 4096
        assert (peer / path.name).read_bytes() == b"replacement"
    path.unlink()
    print("TEST dup, offsets, overlap, truncate, append, flock, rename over open inode PASS", flush=True)

    # Linux reports the current file status flags with each ordinary
    # WRITE. F_SETFL changes O_APPEND across all duplicates of an open.
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_APPEND, 0o600)
    try:
        assert os.write(fd, b"old") == 3
        with os.fdopen(os.dup(fd), "r+b", buffering=0) as alias_fd:
            fcntl.fcntl(alias_fd, fcntl.F_SETFL, 0)
            assert os.pwrite(fd, b"n", 0) == 1
            fcntl.fcntl(alias_fd, fcntl.F_SETFL, os.O_APPEND)
            os.lseek(fd, 0, os.SEEK_SET)
            assert os.write(fd, b"!") == 1
    finally:
        os.close(fd)
    assert path.read_bytes() == b"nld!"
    path.unlink()
    print("TEST F_SETFL append changes through dup PASS", flush=True)

    # Resizing and allocation are positioned operations regardless of
    # the original open flags. Lock probes do not grant data access.
    path.touch()
    with path.open("a+b", buffering=0) as active:
        fd = active.fileno()
        fcntl.fcntl(fd, fcntl.F_SETFL, 0)
        assert os.pwrite(fd, b"a" * 4096, 0) == 4096
        os.ftruncate(fd, 8192)
        os.posix_fallocate(fd, 8192, 4096)
        with remote.open("ab", buffering=0) as rival, remote.open("rb") as holder:
            expect_busy(rival.write, b"bad")
            fcntl.flock(holder, fcntl.LOCK_SH | fcntl.LOCK_NB)
            try:
                fcntl.flock(active, fcntl.LOCK_EX | fcntl.LOCK_NB)
                raise AssertionError("conflicting advisory lock succeeded")
            except BlockingIOError:
                pass
            fcntl.flock(rival, fcntl.LOCK_SH | fcntl.LOCK_NB)
            expect_busy(rival.write, b"bad")
            fcntl.flock(rival, fcntl.LOCK_UN)
        assert os.pwrite(fd, b"b" * 4096, 0) == 4096
    assert remote.read_bytes() == b"b" * 4096 + bytes(8192)
    path.unlink()
    print("TEST failed flock, F_SETFL, truncate and allocate preserve exclusivity PASS", flush=True)

    # Opening is deliberately non-exclusive. Race the first two actual
    # mutations, holding both opens until both results have arrived.
    for turn in range(6):
        target = directory / f"race-{turn}"
        target.touch()
        start = threading.Barrier(2)

        def compete(fd, value):
            start.wait(timeout=10)
            try:
                assert os.pwrite(fd, value, 0) == len(value)
                return value
            except OSError as error:
                if error.errno != errno.EBUSY:
                    raise
                return None

        with target.open("r+b", buffering=0) as a, (peer / target.name).open("r+b", buffering=0) as b:
            with ThreadPoolExecutor(2) as workers:
                results = list(workers.map(compete, (a.fileno(), b.fileno()), (b"a" * 4096, b"b" * 4096)))
            assert results.count(None) == 1
        assert target.read_bytes() == (peer / target.name).read_bytes() == (results[0] or results[1])
        target.unlink()
    print("TEST simultaneous first positioned writes select exactly one owner PASS", flush=True)
