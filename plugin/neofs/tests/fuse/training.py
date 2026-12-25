"""Optional CPU PyTorch workflows on two independent mounts of the same test volume."""

import datetime
import errno
import fcntl
import multiprocessing
import os
from pathlib import Path
import socket
import sys
import tempfile
import time

from filelock import FileLock
import numpy as np
from PIL import Image
from safetensors import safe_open
from safetensors.torch import save_file
import torch
import torch.distributed as dist
import torch.distributed.checkpoint as dcp
from torch.utils.data import DataLoader
from torchvision.datasets import ImageFolder
from torchvision.transforms import PILToTensor


def locks(a, b):
    with (a / "exclusive").open("xb") as f:
        f.write(b"claimed")
        try:
            (b / "exclusive").open("xb").close()
        except FileExistsError:
            pass
        else:
            raise AssertionError("exclusive create on the second mount succeeded")
    for root in (a, b):
        for _ in range(2):
            for lock in (fcntl.flock, fcntl.lockf, FileLock):
                try:
                    if lock is FileLock:
                        with FileLock(str(root / "cache.lock"), timeout=0.5):
                            pass
                    else:
                        with (root / "exclusive").open("r+b") as f:
                            lock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    if exc.errno != errno.EOPNOTSUPP:
                        raise
                else:
                    raise AssertionError(f"{lock} silently acquired a local lock on {root}")
    print("TEST lock rejection and exclusive create PASS", flush=True)


def checkpoints(a, b, weight):
    prior = None
    for step in (1, 2):
        with (a / "checkpoint.partial").open("wb") as f:
            torch.save({"step": step, "w": weight + step}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(a / "checkpoint.partial", a / "current.pt")
        directory = os.open(a, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        saved = torch.load(b / "current.pt", map_location="cpu", weights_only=True)
        assert saved["step"] == step and torch.equal(saved["w"], weight + step)
        mapped = torch.load(b / "current.pt", map_location="cpu", weights_only=True, mmap=True)
        assert torch.equal(mapped["w"], saved["w"])
        if prior is not None:
            assert torch.equal(prior["w"], weight + step - 1)
        prior = mapped
    save_file({"w": weight}, str(a / "model.safetensors"))
    with safe_open(b / "model.safetensors", framework="pt", device="cpu") as f:
        assert torch.equal(f.get_slice("w")[221:456], weight[221:456])
    print("TEST checkpoint replace, reload, torch.load mmap and safetensors slice PASS", flush=True)


def mapped_dataset(a, b):
    # NumPy uses MAP_SHARED on a read-only descriptor. Keep the previous
    # mapping live while the producer publishes a new equal-sized dataset.
    pinned = None
    for generation in range(3):
        expected = np.arange(65536, dtype=np.int64).reshape(256, 256) + generation
        np.save(a / "samples.npy", expected)
        current = np.load(b / "samples.npy", mmap_mode="r")
        assert isinstance(current, np.memmap) and not current.flags.writeable
        if pinned is not None:
            assert pinned.shape == current.shape
        assert np.array_equal(current, expected)
        pinned = current
        # Only copy each minibatch. Workers fault the source mapping independently.
        loader = DataLoader(current, batch_size=32, num_workers=2, multiprocessing_context="fork",
                            collate_fn=np.stack, timeout=60)
        assert np.array_equal(np.concatenate(list(loader)), expected)
    print("TEST NumPy read-only mmap and DataLoader, three generations PASS", flush=True)


def images(a, b):
    (a / "dataset").mkdir()
    for label in range(2):
        directory = a / "images" / str(label)
        directory.mkdir(parents=True)
        for i in range(6):
            Image.new("RGB", (32, 32), (label * 100 + i, 42, 30)).save(directory / f"{i}.png")
        (a / "dataset" / str(label)).symlink_to(f"../images/{label}", target_is_directory=True)
    expected = [(label, label * 100 + i) for label in range(2) for i in range(6)]
    for workers in (0, 2, 4):
        dataset = ImageFolder(str(b / "dataset"), transform=PILToTensor())
        assert len(dataset) == len(expected)
        opts = dict(persistent_workers=True, timeout=60, multiprocessing_context="fork") if workers else {}
        loader = DataLoader(dataset, batch_size=3, shuffle=True, num_workers=workers, **opts)
        for _ in range(2):
            records = []
            for batch, labels in loader:
                records.extend((int(j), int(im[0, 0, 0])) for im, j in zip(batch, labels))
            assert sorted(records) == expected
        del loader
        print(f"TEST ImageFolder via symlinks, DataLoader workers={workers}, two epochs PASS", flush=True)


def rank_main(rank, port, roots, weight):
    # Use TCP rendezvous. FileStore needs lock semantics that NeoFS declines.
    dist.init_process_group("gloo", init_method=f"tcp://127.0.0.1:{port}", rank=rank, world_size=2,
                            timeout=datetime.timedelta(seconds=60))
    try:
        for step in (1, 2):
            name = f"step-{step}"
            state = {"w0": weight + step, "w1": weight + 2 * step}
            dcp.save(state, storage_writer=dcp.FileSystemWriter(roots[rank] / name, sync_files=True))
            dist.barrier()
            actual = {k: torch.zeros_like(x) for k, x in state.items()}
            dcp.load(actual, storage_reader=dcp.FileSystemReader(roots[1 - rank] / name))
            for key in state:
                assert torch.equal(actual[key], state[key])
            dist.barrier()
    finally:
        dist.destroy_process_group()


def distributed(a, b, weight):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    ctx = multiprocessing.get_context("fork")
    workers = [ctx.Process(target=rank_main, args=(i, port, (a, b), weight)) for i in range(2)]
    for worker in workers:
        worker.start()
    try:
        deadline = time.monotonic() + 150
        for worker in workers:
            worker.join(max(0, deadline - time.monotonic()))
        assert all(w.exitcode == 0 for w in workers), [w.exitcode for w in workers]
    finally:
        for worker in workers:
            if worker.is_alive():
                worker.kill()
            worker.join(timeout=5)
    for step in (1, 2):
        shards = list((b / f"step-{step}").glob("*.distcp"))
        assert sum(p.stat().st_size > 0 for p in shards) >= 2
    print("TEST distributed checkpoint, two Gloo ranks, two steps PASS", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("training checks require Python assertions")
    os.environ.setdefault("GLOO_SOCKET_IFNAME", "lo")
    torch.set_num_threads(1)
    torch.manual_seed(42)
    print(f"ENVIRONMENT PyTorch {torch.__version__}, Python {sys.version.split()[0]}", flush=True)
    with tempfile.TemporaryDirectory(dir=sys.argv[1]) as tmp:
        producer, consumer = Path(tmp), Path(sys.argv[2]) / Path(tmp).name
        tensor = torch.arange(131072, dtype=torch.float32).reshape(512, 256)
        locks(producer, consumer)
        checkpoints(producer, consumer, tensor)
        mapped_dataset(producer, consumer)
        images(producer, consumer)
        distributed(producer, consumer, tensor)
