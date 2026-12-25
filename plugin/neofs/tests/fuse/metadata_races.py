"""Concurrent LOOKUP, GETATTR and read-only OPEN on mutable Linux mounts."""

from concurrent.futures import ThreadPoolExecutor
import errno
import os
import threading

from attributes import rejected


def burst(tasks, probe, change=None):
    gate = threading.Barrier(len(tasks) + 1, timeout=10)

    def run(task):
        gate.wait()
        return probe(task)

    with ThreadPoolExecutor(max_workers=len(tasks)) as pool:
        pending = [pool.submit(run, task) for task in tasks]
        gate.wait()
        if change:
            change()
        return [job.result() for job in pending]


def check_stat(info, versions):
    assert info.st_ino in versions, (info.st_ino, list(versions))
    expected = versions[info.st_ino]
    assert info.st_size == len(expected), (info.st_ino, info.st_size, len(expected))
    return expected


def check_fd(file, versions, links=None):
    info = os.fstat(file.fileno())
    expected = check_stat(info, versions)
    if links is not None:
        assert info.st_nlink == links, (info.st_ino, info.st_nlink, links)
    data = os.pread(file.fileno(), len(expected) + 1, 0)
    assert data == expected, (info.st_ino, len(data), data[:16], expected[:16])


def migrating_file(root, prefix):
    for i in range(128):
        path = root / f"{prefix}-{i}"
        path.touch(exist_ok=False)
        if not path.stat().st_ino & 0xffff:
            return path
        path.unlink()
    raise AssertionError(f"no {prefix} on the migrating shard")


class SmallReopen:
    """Keep an inline file or a single extent warm across each owner change."""

    stamp = 1700000000456000000

    def __init__(self, left, right, size):
        self.path = migrating_file(left, f"small-{size}")
        self.peer = right / self.path.name
        self.inode = self.path.stat().st_ino
        self.alias = left / f"alias-{size}"
        os.link(self.path, self.alias)
        self.size = size
        self.overwrite(1)
        # Leave the first OPEN unused until another mount has overwritten
        # the same inode and this mount has reopened it via a hard link.
        # Linux can refill the invalidated page through either description.
        with self.peer.open("rb", buffering=0) as pending:
            self.overwrite(2)
            with (right / self.alias.name).open("rb", buffering=0) as fresh:
                self.check(pending, self.inode, self.expected)
                self.check(fresh, self.inode, self.expected)

    def overwrite(self, version):
        data = bytes((self.size // 1024, version)) * (self.size // 2)
        with self.alias.open("r+b", buffering=0) as writer:
            assert writer.write(data) == self.size
        os.utime(self.alias, ns=(self.stamp, self.stamp))
        self.expected = data

    def check(self, file, inode, expected):
        # Read before fstat or any other operation can refresh metadata.
        data = os.pread(file.fileno(), self.size + 1, 0)
        assert data == expected, (file.name, len(data), data[:16], expected[:16])
        info = os.fstat(file.fileno())
        assert (info.st_ino, info.st_size, info.st_mtime_ns) == (inode, self.size, self.stamp), info

    def reopen(self, pins):
        # Keep the reader open with a warm page while the other mount
        # publishes the next version. Only fresh opens must work after owner loss.
        file = pins.enter_context(self.peer.open("rb", buffering=0))
        self.check(file, self.inode, self.expected)

    def recreate(self):
        # The hard link retains the previous inode, size and mtime.
        self.path.unlink()
        data = b"R" * self.size
        with self.path.open("xb", buffering=0) as new:
            assert new.write(data) == self.size
        os.utime(self.path, ns=(self.stamp, self.stamp))
        replacement = self.path.stat().st_ino
        assert replacement != self.inode
        with self.peer.open("rb", buffering=0) as fresh:
            self.check(fresh, replacement, data)
        with self.peer.with_name(self.alias.name).open("rb", buffering=0) as original:
            self.check(original, self.inode, self.expected)


def check_writer_eof(root):
    # An alias lookup can race a different callback publishing the same
    # writer. Every successful observation must see the acknowledged EOF,
    # including before an explicit flush, sync or close.
    path, alias = root / "meta-writer", root / "meta-alias"
    path.touch()
    os.link(path, alias)
    inode = path.stat().st_ino
    with path.open("r+b", buffering=0) as writer:
        expected = b""
        for size in (4097, 8192, 3):
            block = bytes([size % 251]) * size
            assert os.pwrite(writer.fileno(), block, len(expected)) == size
            expected += block
            versions = {inode: expected}

            def probe(op):
                if op == "open":
                    with alias.open("rb", buffering=0) as fresh:
                        check_fd(fresh, versions, 2)
                elif op == "fstat":
                    check_stat(os.fstat(writer.fileno()), versions)
                else:
                    check_stat(alias.stat(), versions)

            burst(("stat", "open", "fstat") * 2, probe)
    alias.unlink()
    path.unlink()
    print("TEST alias lookup and reopen before explicit write publication PASS", flush=True)


def check_replacements(left, right):
    assert left.stat().st_dev != right.stat().st_dev
    directory = left / "metadata-race"
    peer = right / directory.name
    path, staged, target = directory / "data", directory / "next", peer / "data"
    for remove in (False, True):
        directory.mkdir()
        old = bytes([1 + remove]) * 4097
        new = bytes([3 + remove]) * 8193
        path.write_bytes(old)
        staged.write_bytes(new)
        before = {path.stat().st_ino: old}
        inode = staged.stat().st_ino
        assert inode not in before
        after = {inode: new}
        versions = {**before, **after}
        with target.open("rb", buffering=0) as pin:
            check_fd(pin, before, 1)

            def replace():
                if remove:
                    path.unlink()
                    rejected(errno.ENOENT, target.stat)
                os.replace(staged, path)

            def probe(op):
                if op == "fstat":
                    return check_fd(pin, before)
                # A path lookup and a later open can straddle the rename.
                # Once OPEN succeeds, only its own inode's bytes are valid.
                try:
                    if op == "stat":
                        check_stat(target.stat(), versions)
                        return
                    file = target.open("rb", buffering=0)
                except OSError as error:
                    if error.errno == errno.ENOENT and remove:
                        return
                    if error.errno not in {errno.ESTALE, errno.EAGAIN, errno.EBUSY}:
                        raise
                    return
                with file:
                    check_fd(file, versions)

            burst(("stat", "fstat", "open") * 2, probe, replace)
            check_fd(pin, before, 0)
            check_stat(target.stat(), after)
            with target.open("rb", buffering=0) as warm:
                check_fd(warm, after, 1)
                # Retain the warm pages across a same-size overwrite. Every
                # new description opened after remote close must see the edit.
                edit = bytes([5 + remove]) * len(new)
                with path.open("r+b", buffering=0) as writer:
                    assert writer.write(edit) == len(edit)

                def reopen(_):
                    with target.open("rb", buffering=0) as fresh:
                        check_fd(fresh, {inode: edit}, 1)

                burst(range(4), reopen)
                check_fd(pin, before, 0)
        # Invalidate both cached dentries before reusing the parent and
        # child names. Linux decides when to deliver the matching FORGETs.
        path.unlink()
        rejected(errno.ENOENT, target.stat)
        directory.rmdir()
        rejected(errno.ENOENT, peer.stat)
    print("TEST concurrent stat/fstat/open, rename, unlink, directory reuse and remote close PASS", flush=True)


def check_transition(phase, transition, readers, transient):
    # During takeover and return, race the existing owner change. During a
    # total outage, start after both owners have stopped to force errors.
    offline = phase == "offline"
    if offline:
        transition(phase)

    def probe(task):
        shard, op = task
        path, pin, inode, data = readers[shard]
        expected = {inode: data}
        try:
            if op == "stat":
                check_stat(path.stat(), expected)
            elif op == "fstat":
                check_stat(os.fstat(pin.fileno()), expected)
            else:
                with path.open("rb", buffering=0) as fresh:
                    assert not offline, ("offline OPEN succeeded", path)
                    check_fd(fresh, expected)
        except OSError as error:
            # A connection can break with the RPC in flight. Never retry
            # a failure here or hide a short or misdirected successful read.
            if error.errno not in transient and error.errno != errno.EIO:
                raise
            return errno.errorcode[error.errno]
        return "OK"

    tasks = [(shard, op) for shard in sorted(readers) for op in ("stat", "fstat", "open")]
    results = burst(tasks, probe, None if offline else lambda: transition(phase))
    summary = " ".join(f"{shard}.{op}={result}" for (shard, op), result in zip(tasks, results))
    print(f"TEST {phase} concurrent metadata {summary} PASS", flush=True)
