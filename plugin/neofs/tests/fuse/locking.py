"""Independent mount arbitration and blocking lock lifecycle on Linux."""

from concurrent.futures import ThreadPoolExecutor
import errno
import fcntl
import os
from pathlib import Path
import signal
import struct
import threading
import time


def contention(lock, *args):
    try:
        lock(*args)
    except OSError as e:
        assert e.errno in (errno.EACCES, errno.EAGAIN), (e, args)
    else:
        raise AssertionError(f"conflicting lock was granted to {args}")


def check_conflict(first, second):
    fcntl.flock(first, fcntl.LOCK_EX | fcntl.LOCK_NB)
    fcntl.lockf(first, fcntl.LOCK_EX | fcntl.LOCK_NB, 10, 30)
    verify_conflict(second)


def verify_conflict(second):
    contention(fcntl.flock, second, fcntl.LOCK_EX | fcntl.LOCK_NB)
    # F_GETLK must report the exact pinned range even if another NM now serves it.
    fmt = "hhqqi4x"
    wanted = struct.pack(fmt, fcntl.F_WRLCK, os.SEEK_SET, 32, 2, 0)
    query = fcntl.fcntl(second, fcntl.F_GETLK, wanted)
    result = struct.unpack(fmt, query)
    assert result[:4] == (fcntl.F_WRLCK, os.SEEK_SET, 30, 10), result
    contention(fcntl.lockf, second, fcntl.LOCK_SH | fcntl.LOCK_NB, 1, 39)


def check_interrupted_wait(lock, path: Path, other: Path):
    # FUSE has to receive INTERRUPT while the original syscall is still
    # queued. A cancelled waiter must never acquire a lock after it exits.
    def stop(*_):
        raise InterruptedError()

    with path.open("r+b") as holder:
        lock(holder, fcntl.LOCK_EX)
        pid = os.fork()
        if not pid:
            try:
                with other.open("r+b") as waiter:
                    signal.signal(signal.SIGALRM, stop)
                    signal.setitimer(signal.ITIMER_REAL, 0.25)
                    try:
                        lock(waiter, fcntl.LOCK_EX)
                    except InterruptedError:
                        os._exit(0)
                os._exit(1)
            except BaseException:
                os._exit(2)
        until = time.monotonic() + 5
        while True:
            finished, status = os.waitpid(pid, os.WNOHANG)
            if finished:
                assert status == 0, status
                break
            if time.monotonic() >= until:
                lock(holder, fcntl.LOCK_UN)
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, 0)
                raise AssertionError(f"stalled {lock} after signal")
            time.sleep(0.02)
        lock(holder, fcntl.LOCK_UN)
        with other.open("r+b") as recovered:
            lock(recovered, fcntl.LOCK_EX | fcntl.LOCK_NB)


def check_locks(left: Path, right: Path):
    path = left / "interlock"
    path.touch()
    other = right / path.name
    with path.open("r+b", buffering=0) as first, other.open("r+b", buffering=0) as second:
        check_conflict(first, second)
        fcntl.lockf(first, fcntl.LOCK_UN, 6, 32)
        fcntl.lockf(second, fcntl.LOCK_EX | fcntl.LOCK_NB, 6, 32)
        for offset in (31, 38):
            contention(fcntl.lockf, second, fcntl.LOCK_EX | fcntl.LOCK_NB, 1, offset)
        # Closing another fd of the same process drops all process locks,
        # but the BSD lock persists until its last duplicated fd disappears.
        path.open("rb").close()
        fcntl.lockf(second, fcntl.LOCK_EX | fcntl.LOCK_NB, 0, 0)
        fcntl.lockf(second, fcntl.LOCK_UN)
        duplicate = os.dup(first.fileno())
        first.close()
        contention(fcntl.flock, second, fcntl.LOCK_SH | fcntl.LOCK_NB)
        os.close(duplicate)
        fcntl.flock(second, fcntl.LOCK_SH)
        fcntl.flock(second, fcntl.LOCK_UN)
    with ThreadPoolExecutor(1) as pool:
        for lock in (fcntl.flock, fcntl.lockf):
            with path.open("r+b") as a, other.open("r+b") as b:
                lock(a, fcntl.LOCK_EX)
                waiting = pool.submit(lock, b, fcntl.LOCK_EX)
                time.sleep(.15)
                assert not waiting.done()
                # A blocked syscall must not stall the mount servicing it.
                assert other.stat().st_ino == path.stat().st_ino
                lock(a, fcntl.LOCK_UN)
                waiting.result(timeout=5)
                contention(lock, a, fcntl.LOCK_SH | fcntl.LOCK_NB)
                lock(b, fcntl.LOCK_UN)
    for lock in (fcntl.flock, fcntl.lockf):
        check_interrupted_wait(lock, path, other)
        # The exiting holder cannot release via application finally handlers.
        pid = os.fork()
        if not pid:
            try:
                fd = os.open(path, os.O_RDWR)
                lock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                os._exit(0)
            except BaseException:
                os._exit(2)
        assert os.waitpid(pid, 0)[1] == 0
        with other.open("r+b") as f:
            lock(f, fcntl.LOCK_EX)
            lock(f, fcntl.LOCK_UN)
    path.unlink()
    print("TEST BSD, POSIX locks across mounts, range split, dup/close, waiting, interrupts and process exit PASS", flush=True)


def check_concurrent_append(left: Path, right: Path):
    """No application locks. Every acknowledged record must appear exactly once."""
    path = left / "parallel-append"
    path.touch()
    # Start both groups with a cached entry. A forced ESTALE for every
    # writable open can exhaust the kernel's retry under concurrent LOOKUP.
    assert path.stat().st_ino == (right / path.name).stat().st_ino
    threads = 6
    iterations = 16
    start = threading.Barrier(threads)

    def record(worker, index):
        return struct.pack("<QQ", worker, index) * 64

    def writer(worker):
        name = (left if worker % 2 else right) / path.name
        with name.open("ab", buffering=0) as stream:
            start.wait(timeout=10)
            for i in range(iterations):
                data = record(worker, i)
                assert stream.write(data) == len(data)

    with ThreadPoolExecutor(threads) as pool:
        list(pool.map(writer, range(threads)))
    expected = {record(w, i) for w in range(threads) for i in range(iterations)}
    for name in (path, right / path.name):
        data = name.read_bytes()
        size = len(record(0, 0))
        assert len(data) == len(expected) * size
        assert {data[i:i + size] for i in range(0, len(data), size)} == expected
    path.unlink()
    print("TEST two mounts, six shared appenders, no duplicated or missing records PASS", flush=True)
