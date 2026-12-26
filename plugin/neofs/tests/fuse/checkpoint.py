"""Publish immutable checkpoints while remote readers retain earlier generations."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import mmap
import os
import time


def publish(stage, path, data):
    """Return the identity only after the rename has succeeded."""
    with stage.open("xb", buffering=0) as writer:
        half = len(data) // 2
        assert os.writev(writer.fileno(), [data[:half], data[half:]]) == len(data)
        os.fsync(writer.fileno())
        identity = os.fstat(writer.fileno()).st_ino
    # Equal length and mtime must not hide an inode replacement.
    stamp = 1_707_202_400_000_000_000
    os.utime(stage, ns=(stamp, stamp))
    os.replace(stage, path)
    return identity


def check_generations(left, right, *, metadata_ttl_ms=10000):
    path = left / "manifest"
    stage = left / "pending"
    consumer = right / path.name

    def exact(identity, data):
        # No stat or lookup between the remote publication and this open.
        with consumer.open("rb", buffering=0) as view:
            info = os.fstat(view.fileno())
            assert (info.st_ino, info.st_size) == (identity, len(data))
            head = bytearray(len(data) // 2)
            tail = bytearray(len(data) - len(head) + 1)
            assert os.preadv(view.fileno(), [head, tail], 0) == len(data)
            assert head + tail[:-1] == data

    # Cross both the inline threshold and page boundaries. Delay touching
    # the end of each mapping until the last name has been removed.
    sizes = (1024, 4096, 131073, 4095) * 3
    with ThreadPoolExecutor(max_workers=16) as pool, ExitStack() as pins:
        prior = []
        for index, size in enumerate(sizes):
            for value in (2 * index + 1, 2 * index + 2):
                expected = bytes([value]) * size
                identity = publish(stage, path, expected)
                jobs = [pool.submit(exact, identity, expected) for _ in range(16)]
                for job in jobs:
                    job.result()
                held = pins.enter_context(consumer.open("rb", buffering=0))
                view = pins.enter_context(mmap.mmap(held.fileno(), 0, access=mmap.ACCESS_READ))
                assert view[0] == expected[0]
                prior.append((held, view, identity, expected))
        path.unlink()
        try:
            opened = consumer.open("rb")
        except FileNotFoundError:
            pass
        else:
            opened.close()
            raise AssertionError("opened a checkpoint after its last unlink")
        # A previously idle LOOKUP can still supply nlink to fstat. Never
        # defer the inode, length or content checks. Bound all outstanding
        # attribute checks by one TTL, with no retry on a zero-TTL mount.
        deadline = time.monotonic() + metadata_ttl_ms / 1000 + 1
        pending = {}
        for held, view, identity, expected in reversed(prior):
            info = os.fstat(held.fileno())
            assert (info.st_ino, info.st_size) == (identity, len(expected)), (identity, info)
            if info.st_nlink:
                assert metadata_ttl_ms and info.st_nlink == 1, (identity, info)
                pending[identity] = held
            assert os.pread(held.fileno(), len(expected) + 1, 0) == expected
            assert view[:] == expected
        while pending:
            for identity, file in list(pending.items()):
                info = os.fstat(file.fileno())
                assert info.st_ino == identity and info.st_nlink in (0, 1), (identity, info)
                if not info.st_nlink:
                    del pending[identity]
            if pending:
                assert time.monotonic() < deadline, ("links still present after TTL", list(pending))
                time.sleep(0.1)
    print("TEST 24 checkpoint generations, 16 remote readers, held descriptors and mmap PASS", flush=True)


def check_unlinked_writer(left, right):
    current = left / "published"
    consumer = right / current.name
    for size in (0, 1, 1024, 4097, 65537):
        current.write_bytes(b"k" * 64)
        with consumer.open("r+b", buffering=0) as writer:
            fd = writer.fileno()
            assert os.pwrite(fd, b"old", 0) == 3
            os.fsync(fd)
            identity = os.fstat(fd).st_ino
            publish(left / "pending", current, b"new" * 100)
            assert consumer.read_bytes() == b"new" * 100
            os.ftruncate(fd, size)
            assert os.pwrite(fd, b"!", size) == 1
            os.fsync(fd)
            info = os.fstat(fd)
            assert (info.st_nlink, info.st_ino, info.st_size) == (0, identity, size + 1)
            assert os.pread(fd, 2, size) == b"!"
        assert current.read_bytes() == b"new" * 100
        current.unlink()
    print("TEST writes on an unlinked descriptor leave the published checkpoint intact PASS", flush=True)
