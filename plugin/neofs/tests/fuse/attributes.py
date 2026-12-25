"""Metadata changes observed by a second client and after unmount."""

from concurrent.futures import ThreadPoolExecutor
import errno
import os
from pathlib import Path
import stat
import threading


def rejected(code, fn, *args):
    try:
        fn(*args)
    except OSError as exc:
        assert exc.errno == code, (fn, exc)
    else:
        raise AssertionError(f"{fn} unexpectedly succeeded")


def race_create(file, alias):
    # Two mounts, two names and one inode. A lookup followed by an
    # unconditional update would let both creators report success.
    gate = threading.Barrier(2, timeout=10)

    def claim(path, value):
        gate.wait()
        try:
            os.setxattr(path, "user.winner", value, os.XATTR_CREATE)
        except FileExistsError:
            return None
        return value

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(claim, (file, alias), (b"left", b"right")))
    [winner] = [result for result in results if result is not None]
    assert os.getxattr(file, "user.winner") == os.getxattr(alias, "user.winner") == winner
    os.removexattr(file, "user.winner")
    rejected(errno.ENODATA, os.getxattr, alias, "user.winner")


def check_attributes(left: Path, right: Path):
    directory = left / "properties"
    old = os.umask(0o027)
    try:
        directory.mkdir(mode=0o777)
        assert stat.S_IMODE((right / directory.name).stat().st_mode) == 0o750
        file = directory / "data"
        fd = os.open(file, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o666)
    finally:
        os.umask(old)
    try:
        alias = right / "linked-properties"
        assert stat.S_IMODE(os.fstat(fd).st_mode) == 0o640
        os.link(right / directory.name / file.name, alias)
        race_create(file, alias)
        os.fchmod(fd, 0o750)
        assert stat.S_IMODE(alias.stat().st_mode) == 0o750
        os.utime(fd)
        touched = alias.stat()
        assert touched.st_atime_ns == touched.st_mtime_ns == touched.st_ctime_ns
        os.setxattr(fd, "user.binary", b"\x00\xff\x80", os.XATTR_CREATE)
        assert os.getxattr(alias, "user.binary") == b"\x00\xff\x80"
        rejected(errno.EEXIST, os.setxattr, alias, "user.binary", b"x", os.XATTR_CREATE)
        rejected(errno.ENODATA, os.setxattr, alias, "user.missing", b"x", os.XATTR_REPLACE)
        os.setxattr(alias, "user.empty", b"")
        assert sorted(os.listxattr(fd)) == ["user.binary", "user.empty"]
        assert os.getxattr(file, "user.empty") == b""
        os.removexattr(alias, "user.empty")
        rejected(errno.ENODATA, os.removexattr, fd, "user.empty")
        rejected(errno.E2BIG, os.setxattr, fd, "user.long", b"x" * 4097)
        rejected(errno.ENOSPC, os.setxattr, fd, "user.long", b"x" * 4096)
        file.unlink()
        assert os.fstat(fd).st_nlink == 1 and os.getxattr(fd, "user.binary") == b"\x00\xff\x80"
        alias.rename(right / "preserved")
        os.utime(directory, ns=(1700000000000000000, 1700000000456000000))
        assert (right / directory.name).stat().st_mtime_ns == 1700000000456000000
        directory.rmdir()
    finally:
        os.close(fd)


def verify_attributes(root: Path):
    file = root / "preserved"
    assert stat.S_IMODE(file.stat().st_mode) == 0o750
    assert os.getxattr(file, "user.binary") == b"\x00\xff\x80"
    file.unlink()


def check_namespace_metadata(left: Path, right: Path):
    # A directory replacement drops only the empty victim's edge and
    # properties. Another client must resolve the source inode at the new name.
    # Root's owner supplies permissions and xattrs while both stripes
    # supply child counts. The owner may only contribute its count once.
    before = right.stat().st_nlink
    os.setxattr(left, "user.root", b"root", os.XATTR_CREATE)
    parent = left / "directory-replace"
    parent.mkdir()
    assert right.stat().st_nlink == before + 1 and os.getxattr(right, "user.root") == b"root"
    os.removexattr(right, "user.root")
    source, dest = parent / "source", parent / "dest"
    source.mkdir()
    dest.mkdir()
    remote = right / parent.name / dest.name
    os.setxattr(source, "user.origin", b"source")
    os.setxattr(dest, "user.origin", b"discard")
    inode = source.stat().st_ino
    (source / "artifact").write_bytes(b"artifact")
    (dest / "block").touch()
    rejected(errno.ENOTEMPTY, os.replace, source, dest)
    assert parent.stat().st_nlink == 4 and os.getxattr(remote, "user.origin") == b"discard"
    (dest / "block").unlink()
    os.replace(source, dest)
    assert remote.stat().st_ino == inode and os.getxattr(remote, "user.origin") == b"source"
    assert remote.parent.stat().st_nlink == 3
    assert (remote / "artifact").read_bytes() == b"artifact"
    # Hard-linking a symlink preserves the link inode and its stored target bytes.
    link = dest / "pointer"
    link.symlink_to("artifact")
    os.link(link, dest / "alias", follow_symlinks=False)
    assert (remote / "alias").lstat().st_ino == link.lstat().st_ino
    assert (remote / "alias").lstat().st_nlink == 2
    link.unlink()
    assert os.readlink(remote / "alias") == "artifact"
    (dest / "alias").unlink()
    (dest / "artifact").unlink()
    dest.rmdir()
    assert parent.stat().st_nlink == 2
    parent.rmdir()
    assert right.stat().st_nlink == before
    print("TEST directory replace, link count, xattr identity, hard link to symlink PASS", flush=True)
