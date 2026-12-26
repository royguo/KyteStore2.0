"""Optional CPU PyTorch workflows on two independent mounts of the same test volume."""

from concurrent.futures import ThreadPoolExecutor
import datetime
import json
import multiprocessing
import os
from pathlib import Path
import sys
import tempfile
import time

from filelock import FileLock, Timeout
import numpy as np
from PIL import Image
from safetensors import safe_open
from safetensors.torch import load, save_file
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
    with FileLock(str(a / "cache.lock"), timeout=2):
        try:
            with FileLock(str(b / "cache.lock"), timeout=0.35):
                raise AssertionError("conflicting FileLock acquired")
        except Timeout:
            pass
    with FileLock(str(b / "cache.lock"), timeout=2):
        pass
    print("TEST cross-mount FileLock and exclusive create PASS", flush=True)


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


def model_shards(a, b, tensor):
    # Exercise the storage calls of an indexed model loader without a GPU
    # or a dependency on a specific vLLM release. Publish the index last.
    weights = {}
    for i in range(4):
        name = f"layers.{i}.weight"
        shard = f"model-{i + 1:05d}-of-00004.safetensors"
        save_file({name: tensor + i}, str(a / shard))
        weights[name] = shard
    index = "model.safetensors.index.json"
    (a / (index + ".tmp")).write_text(json.dumps({"weight_map": weights}))
    os.replace(a / (index + ".tmp"), a / index)
    remote = json.loads((b / index).read_text())["weight_map"]
    assert remote == weights

    def load_one(item):
        name, shard = item
        expected = tensor + int(name.split(".")[1])
        path = b / shard
        with safe_open(path, framework="pt", device="cpu") as reader:
            assert reader.keys() == [name]
            assert torch.equal(reader.get_slice(name)[123:397], expected[123:397])
            mapped = reader.get_tensor(name)
        assert torch.equal(mapped, expected)
        assert torch.equal(load(path.read_bytes())[name], expected)

    with ThreadPoolExecutor(max_workers=4) as workers:
        list(workers.map(load_one, remote.items()))
    print("TEST indexed safetensors, four concurrent mapped and eager shard reads PASS", flush=True)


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


def file_store(left, right):
    # Each instance owns a different cached offset. FileStore serializes
    # the on-disk append with flock after opening its file.
    stores = [dist.FileStore(str(root / "coordination"), 4) for root in (left, right, left, right)]
    for store in stores:
        store.set_timeout(datetime.timedelta(seconds=20))

    def publish(rank):
        store = stores[rank]
        values = []
        for step in range(12):
            store.set(f"record-{rank}-{step}", bytes([rank, step]))
            values.append(store.add("published", 1))
        return values

    with ThreadPoolExecutor(max_workers=4) as pool:
        values = [value for lane in pool.map(publish, range(4)) for value in lane]
    assert sorted(values) == list(range(1, 49)), values
    for rank in range(4):
        other = stores[rank ^ 1]
        for step in range(12):
            key = f"record-{rank}-{step}"
            assert other.check([key]) and other.get(key) == bytes([rank, step]), key
    print("TEST four PyTorch FileStore instances, 48 increments and peer records PASS", flush=True)


def rank_main(rank, roots, weight):
    # Force FileStore to coordinate through two separate mount processes.
    rendezvous = (roots[rank] / "gloo-rendezvous").resolve().as_uri()
    dist.init_process_group("gloo", init_method=rendezvous, rank=rank, world_size=2,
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
    ctx = multiprocessing.get_context("fork")
    workers = [ctx.Process(target=rank_main, args=(i, (a, b), weight)) for i in range(2)]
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
    print("TEST Gloo file rendezvous and distributed checkpoint, two ranks, two steps PASS", flush=True)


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
        model_shards(producer, consumer, tensor)
        mapped_dataset(producer, consumer)
        images(producer, consumer)
        file_store(producer, consumer)
        distributed(producer, consumer, tensor)
