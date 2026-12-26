"""Concurrent LOOKUP, READDIR, GETATTR and read-only OPEN on mutable Linux mounts."""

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


def check_cached_opens(left, right):
    # Do not stat between the remote change and the new open. An OPEN
    # response cannot update Linux i_size or change the kernel inode.
    path, peer = left / "cached", right / "cached"
    # CREATE can itself return a read-only description. Closing it
    # must not drop the other FD's protection against stale link counts.
    created = os.open(path, os.O_RDONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with path.open("rb") as retained:
        os.close(created)
        assert path.stat().st_nlink == 1
        peer.unlink()
        assert os.fstat(retained.fileno()).st_nlink == 0
    path.write_bytes(b"x")
    original = path.stat().st_ino
    for size in (8193, 7, 0, 4096):
        peer.stat()  # No open FD on the observing mount.
        expected = bytes([size % 251]) * size
        path.write_bytes(expected)
        with peer.open("rb", buffering=0) as file:
            assert os.pread(file.fileno(), size + 1, 0) == expected
            check_fd(file, {original: expected}, 1)

    # The former inode remains reachable under another name. A stale
    # OPEN by inode alone would succeed and return the wrong contents.
    peer.stat()
    held = left / "cached-held"
    path.rename(held)
    path.write_bytes(b"replacement")
    assert peer.read_bytes() == b"replacement"
    assert peer.stat().st_ino != original
    assert (right / held.name).read_bytes() == expected
    held.unlink()
    peer.stat()
    path.unlink()
    rejected(errno.ENOENT, os.open, peer, os.O_RDONLY)
    path.write_bytes(b"new")
    assert peer.read_bytes() == b"new"
    # SETATTR and SETXATTR can bypass OPEN entirely. They must not
    # modify a renamed inode just because LOOKUP had observed it.
    for operation in ("chmod", "xattr"):
        path.chmod(0o640)
        peer.stat()
        path.rename(held)
        path.write_bytes(b"new")
        if operation == "chmod":
            peer.chmod(0o600)
            assert path.stat().st_mode & 0o777 == 0o600
            assert held.stat().st_mode & 0o777 == 0o640
        else:
            os.setxattr(peer, "user.target", b"current")
            assert os.getxattr(path, "user.target") == b"current"
            rejected(errno.ENODATA, os.getxattr, held, "user.target")
        held.unlink()
    # Force a cached, writable reopen. Only the current binding can be truncated.
    peer.stat()
    path.rename(held)
    path.write_bytes(b"victim")
    with peer.open("wb") as file:
        assert file.write(b"ok") == 2
    assert path.read_bytes() == b"ok" and held.read_bytes() == b"new"
    held.unlink()
    # The next LOOKUP can use a different name for the same inode
    # before Linux sends OPEN. A rewalk must let both names open again.
    for truncate in (False, True):
        original = peer.stat().st_ino
        assert peer.stat().st_ino == original
        path.rename(held)
        path.write_bytes(b"xx")
        alias = right / held.name
        assert alias.stat().st_ino == original
        if truncate:
            with peer.open("wb") as file:
                assert file.write(b"yy") == 2
        assert alias.read_bytes() == b"ok"
        assert peer.read_bytes() == (b"yy" if truncate else b"xx")
        held.unlink()
        path.write_bytes(b"ok")
    path.unlink()
    check_cached_aliases(left, right)
    check_replaced_type(left, right)
    check_local_size_change(left, right)
    check_cached_ancestor(left, right)
    check_cached_overwrite(left, right)
    print("TEST cached opens revalidate size, replacement, deletion and writable identity PASS", flush=True)


def check_replaced_type(left, right):
    # Retain a positive lookup on the consumer. The old inode survives
    # under an alias. Rewalking the path must precede any truncation.
    for kind in ("symlink", "directory"):
        current = left / ("type-" + kind)
        cached = right / current.name
        old = left / (current.name + ".saved")
        current.write_bytes(b"old")
        assert cached.read_bytes() == b"old"
        current.rename(old)
        if kind == "symlink":
            target = left / "type-target"
            target.write_bytes(b"original")
            current.symlink_to(target.name)
            cached.write_bytes(b"new")
            assert target.read_bytes() == b"new"
            current.unlink()
            target.unlink()
        else:
            current.mkdir()
            rejected(errno.EISDIR, os.open, cached, os.O_WRONLY | os.O_TRUNC)
            assert list(cached.iterdir()) == []
            current.rmdir()
        assert old.read_bytes() == b"old"
        old.unlink()
    print("TEST truncate after remote replacement by symlink or directory PASS", flush=True)


def check_cached_ancestor(left, right):
    """No cached directory binding may hide replacement of the whole subtree."""
    original, moved = left / "epoch", left / "moved-epoch"
    child = original / "sample"
    peer = right / original.name / child.name
    original.mkdir()
    child.write_bytes(b"x" * 4096)
    with peer.open("rb", buffering=0) as held:
        old = os.fstat(held.fileno()).st_ino
        assert held.read() == b"x" * 4096
        original.rename(moved)
        original.mkdir()
        child.write_bytes(b"y" * 4096)
        with peer.open("rb", buffering=0) as fresh:
            assert fresh.read() == b"y" * 4096
            assert os.fstat(fresh.fileno()).st_ino != old
        assert os.pread(held.fileno(), 4096, 0) == b"x" * 4096
        assert (right / moved.name / child.name).read_bytes() == b"x" * 4096
    child.unlink()
    (moved / child.name).unlink()
    original.rmdir()
    moved.rmdir()
    print("TEST renamed and recreated ancestor with a warm cached child PASS", flush=True)


def check_cached_overwrite(left, right):
    """A positive single-link dentry must not turn equal attributes into page reuse."""
    path, peer = left / "ttl-single", right / "ttl-single"
    stamp = (SmallReopen.stamp, SmallReopen.stamp)
    for i in range(3):
        expected = bytes([i + 1]) * 4096
        path.write_bytes(expected)
        os.utime(path, ns=stamp)
        inode = path.stat().st_ino

        def reopen(_):
            with peer.open("rb", buffering=0) as f:
                assert os.pread(f.fileno(), 4097, 0) == expected
                assert os.fstat(f.fileno()).st_ino == inode

        if i:
            burst(range(32), reopen)
        else:
            reopen(0)
    path.unlink()
    print("TEST repeated 32 concurrent reopens after equal-size equal-mtime single-link overwrite PASS", flush=True)


def check_local_size_change(left, right):
    """Remote A, local B, remote A again. No fstat may repair EOF before pread."""
    for i, (initial, local) in enumerate(((0, 17), (1, 12289), (16384, 3), (4097, 0))):
        path = left / f"cached-resize-{i}"
        peer = right / path.name
        path.write_bytes(b"a" * initial)
        assert peer.read_bytes() == b"a" * initial
        with peer.open("r+b", buffering=0) as first, peer.open("r+b", buffering=0) as second:
            if local < initial:
                first.truncate(local)
            elif local:
                assert os.pwrite(second.fileno(), b"x", local - 1) == 1
        expected = b"z" * initial
        path.write_bytes(expected)
        with peer.open("rb", buffering=0) as reader:
            actual = os.pread(reader.fileno(), max(initial, local) + 1, 0)
            assert actual == expected, (i, len(actual), len(expected))
            assert os.fstat(reader.fileno()).st_size == initial
        path.unlink()
    print("TEST local write or truncate then remote close restoring the previous length PASS", flush=True)


def check_cached_aliases(left, right):
    """Exercise the order new name first, old cached name second, with no stat in between."""
    folder = left / "cached-other"
    folder.mkdir()
    stamp = (SmallReopen.stamp, SmallReopen.stamp)
    for scenario in ("rename", "hardlink", "last-link", "move"):
        for truncate in (False, True):
            key = f"cached-{scenario}-{int(truncate)}"
            path, peer = left / key, right / key
            alias = (folder if scenario == "move" else left) / (key + "-alias")
            new_name = right / alias.relative_to(left)
            original, replacement = b"A" * 4096, b"B" * 4096
            path.write_bytes(original)
            os.utime(path, ns=stamp)
            with peer.open("rb", buffering=0) as pin:
                inode = os.fstat(pin.fileno()).st_ino
                assert pin.read() == original
                if scenario == "hardlink":
                    os.link(path, alias)
                    assert new_name.read_bytes() == original
                    path.unlink()
                elif scenario == "last-link":
                    path.unlink()
                else:
                    path.rename(alias)
                path.write_bytes(replacement)
                os.utime(path, ns=stamp)
                # Opening the former inode through a surviving name must not
                # authorize a second operation through the old cached dentry.
                if scenario != "last-link":
                    assert new_name.read_bytes() == original
                if truncate:
                    with peer.open("wb", buffering=0) as writer:
                        assert writer.write(b"C") == 1
                    replacement = b"C"
                with peer.open("rb", buffering=0) as current:
                    assert current.read() == replacement
                    assert os.fstat(current.fileno()).st_ino != inode
                assert os.pread(pin.fileno(), 8192, 0) == original
                assert os.fstat(pin.fileno()).st_ino == inode
                if scenario != "last-link":
                    assert alias.read_bytes() == original
                    alias.unlink()
            path.unlink()
    folder.rmdir()
    print("TEST positive entry TTL, surviving alias first, same-name recreation and O_TRUNC PASS", flush=True)


def check_parallel_directory(left, right):
    """Race cold sibling lookups and separate directory streams against publication."""
    directory = left / "parallel-lookup"
    peer = right / directory.name
    directory.mkdir()
    # Matching size and mtime rule out using either to choose a reader grant.
    versions = {}
    for i in range(32):
        path = directory / f"sample-{i}"
        data = bytes([i + 1]) * 4096
        path.write_bytes(data)
        os.utime(path, ns=(SmallReopen.stamp, SmallReopen.stamp))
        versions[path.name] = {path.stat().st_ino: data}
    target, staged, alias = "sample-0", "sample-1", "retained"
    os.link(directory / target, directory / alias)
    versions[alias] = versions[target]
    old, new = versions[target], versions[staged]
    versions[target] = {**old, **new}

    def probe(name):
        if name is None:
            # A scan across shards has no atomic snapshot. Check each
            # returned binding and only require names untouched by the edit.
            with os.scandir(peer) as scan:
                entries = [(e.name, e.inode()) for e in scan]
            seen = set()
            for key, inode in entries:
                assert key not in seen and inode in versions[key], (key, inode)
                seen.add(key)
            assert set(siblings) <= seen, seen
            return seen
        with (peer / name).open("rb", buffering=0) as sample:
            check_fd(sample, versions[name])

    def race_probe(name):
        try:
            return probe(name)
        except OSError as error:
            # A pending name intent blocks LIST for that directory only.
            # Require every unrelated OPEN and every post-edit scan to work.
            if name is not None or error.errno != errno.EBUSY:
                raise

    # Keep the old inode pinned across two 32-way bursts and a replacement.
    siblings = tuple(k for k in versions if k not in (target, staged, alias))
    with (peer / target).open("rb", buffering=0) as pin:
        check_fd(pin, old, 2)
        # A second mount closes a same-size overwrite through a hard link.
        # Both names must see the new bytes on the very first read, even
        # under more concurrent opens than active and deferred slots combined.
        changed = b"Z" * 4096
        with (directory / alias).open("r+b", buffering=0) as writer:
            assert writer.write(changed) == len(changed)
        os.utime(directory / target, ns=(SmallReopen.stamp, SmallReopen.stamp))
        pin_inode, = old
        old[pin_inode] = changed
        versions[target][pin_inode] = changed

        def reopen(name):
            with (peer / name).open("rb", buffering=0) as file:
                data = os.pread(file.fileno(), 4096, 0)
                info = os.fstat(file.fileno())
                assert data == check_stat(info, versions[name]), (name, info.st_ino, data[:16])
                if name in (target, alias):
                    assert info.st_ino == pin_inode and data == changed

        burst((*siblings, target, alias), reopen)
        print("TEST 32 concurrent opens after remote close through a hard link PASS", flush=True)
        burst((*siblings, None, None), race_probe, lambda: os.replace(directory / staged, directory / target))
        del versions[staged]
        versions[target] = new
        check_fd(pin, old, 1)
        # A fresh grant on the replacement must not alias the original,
        # even when the last surviving hard link is opened concurrently.
        tasks = (*versions, None, None)
        results = burst(tasks, probe)
        assert results[-2:] == [set(versions)] * 2
        rejected(errno.ENOENT, os.open, peer / staged, os.O_RDONLY)
        burst((*siblings, target, None), race_probe, lambda: (directory / alias).unlink())
        del versions[alias]
        check_fd(pin, old, 0)
        rejected(errno.ENOENT, os.open, peer / alias, os.O_RDONLY)
        assert probe(None) == set(versions)
        probe(target)
    for name in versions:
        (directory / name).unlink()
    directory.rmdir()
    print("TEST parallel sibling LOOKUP, READDIR, replacement, hard link and last unlink PASS", flush=True)


def check_exclusive_publish(left, right):
    # A cached name can survive a remote unlink. A single new publisher
    # must win O_EXCL even when both mounts have concurrent contenders.
    path = left / "publish-once"
    peer = right / path.name
    path.write_bytes(b"previous")
    assert peer.read_bytes() == b"previous"
    path.unlink()

    def publish(index):
        try:
            writer = (path if index % 2 else peer).open("xb", buffering=0)
        except FileExistsError:
            return None
        with writer:
            assert writer.write(bytes([index]) * 8193) == 8193
            os.fsync(writer.fileno())
        return index

    winners = [winner for winner in burst(range(16), publish) if winner is not None]
    assert len(winners) == 1, winners
    assert path.read_bytes() == peer.read_bytes() == bytes(winners) * 8193
    path.unlink()
    print("TEST one successful publisher from 16 exclusive creates across mounts PASS", flush=True)


def check_replacements(left, right, *, strict=False):
    check_exclusive_publish(left, right)

    def missing(target):
        # Only zero-TTL stat observes removal immediately. In both modes a
        # NEW open must fail even with warm pages and a retained descriptor.
        if strict:
            rejected(errno.ENOENT, target.stat)
        rejected(errno.ENOENT, os.open, target, os.O_RDONLY)
        rejected(errno.ENOENT, target.stat)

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
                    missing(target)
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
            if strict:
                check_stat(target.stat(), after)
            with target.open("rb", buffering=0) as warm:
                check_fd(warm, after, 1)
                check_stat(target.stat(), after)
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
        missing(target)
        directory.rmdir()
        rejected(errno.ENOENT, peer.stat)
    print("TEST concurrent stat/fstat/open, rename, unlink, directory reuse and remote close PASS", flush=True)


def check_transition(phase, transition, readers, transient, samples):
    # During takeover and return, race the existing owner change. During a
    # total outage, start after both owners have stopped to force errors.
    offline = phase == "offline"
    if offline:
        transition(phase)

    def probe(task):
        index, op = task
        try:
            if op == "sample":
                path, inode, data = samples[index]
                with path.open("rb", buffering=0) as file:
                    assert not offline, ("offline OPEN succeeded", path)
                    assert os.pread(file.fileno(), len(data) + 1, 0) == data, path
                    assert os.fstat(file.fileno()).st_ino == inode, path
                return "OK"
            path, pin, inode, data = readers[index]
            expected = {inode: data}
            if op == "scan":
                with os.scandir(path.parent) as scan:
                    matches = [entry.inode() for entry in scan if entry.name == path.name]
                assert matches == [inode], (path, matches, inode)
            elif op == "stat":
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

    tasks = [(shard, op) for shard in sorted(readers) for op in ("stat", "fstat", "open", "scan")]
    load = [(i, "sample") for i in range(len(samples))]
    results = burst(tasks + load, probe, None if offline else lambda: transition(phase))
    extra = results[len(tasks):]
    summary = {code: extra.count(code) for code in sorted(set(extra))}
    print(f"TEST {phase} independent opens {summary} PASS", flush=True)
    summary = " ".join(f"{shard}.{op}={result}" for (shard, op), result in zip(tasks, results))
    print(f"TEST {phase} concurrent metadata {summary} PASS", flush=True)
