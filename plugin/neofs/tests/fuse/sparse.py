"""Compare the Linux inode and another mount against a sparse byte oracle."""

import ctypes
import mmap
import os
from pathlib import Path
import random


def check_sparse(left: Path, right: Path, steps=80, seed=1581):
    fallocate = ctypes.CDLL(None, use_errno=True).fallocate
    fallocate.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_int64, ctypes.c_int64]
    keep, punch, zero = 1, 2, 16
    rng = random.Random(seed)

    def boundary():
        return rng.choice([rng.randint(1, 80000), rng.choice([1, 510, 511, 512, 1025, 4095, 4096, 4097, 8192, 65537])])

    path = left / "sparse-oracle"
    remote = right / path.name
    model = bytearray(b"a" * 511)
    path.write_bytes(model)

    def extend(size):
        if size > len(model):
            model.extend(bytes(size - len(model)))

    with path.open("r+b", buffering=0) as file:
        fd = file.fileno()
        for step in range(steps):
            op = rng.choice([0, keep, punch | keep, punch | keep, zero, zero | keep, "write", "resize", "mmap", "write"])
            start, length = boundary() - 1, boundary()
            if op == "write":
                data = rng.randbytes(length)
                assert os.pwrite(fd, data, start) == length
                extend(start)
                model[start:start + length] = data
            elif op == "resize":
                os.ftruncate(fd, start)
                extend(start)
                del model[start:]
            elif op == "mmap":
                if model:
                    offset = start % len(model)
                    with mmap.mmap(fd, 0, access=mmap.ACCESS_WRITE) as view:
                        view[offset] ^= 85
                        model[offset] ^= 85
                        view.flush()
            else:
                assert fallocate(fd, op, start, length) == 0, (step, op, ctypes.get_errno())
                if not op & keep:
                    extend(start + length)
                if op & (zero | punch) and start < len(model):
                    n = min(len(model) - start, length)
                    model[start:start + n] = bytes(n)
            observed = os.pread(fd, 256 * 1024, 0)
            if observed != model:
                delta = next((i for i, (x, y) in enumerate(zip(model, observed)) if x != y), None)
                raise AssertionError((seed, step, op, start, length, len(model), len(observed), delta))
            if step % 20 == 0:
                os.fsync(fd)
                assert remote.read_bytes() == model, (seed, step, op, start, length)
    assert remote.read_bytes() == model
    path.unlink()
    print(f"TEST {steps} mixed hole, zero, resize, mmap and cross-mount reads PASS", flush=True)
