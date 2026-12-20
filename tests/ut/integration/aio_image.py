"""Prepare private disk directories for standalone process tests."""
import os
from pathlib import Path

# These SDK fixtures assert immediate operation results while bursting large reads and writes.
# The admission suite exercises bandwidth rejection and refill against a controlled clock.
SDK_CONTRACT_RATES = ("--read-mib-per-second=0", "--write-mib-per-second=0")
# Formatting initializes the backing image before CS can publish either listener.
FRESH_DISK_START_SECONDS = 60
# This multi-operation contract includes waiting for the physical reclamation of a specific UID.
SDK_LIFECYCLE_SECONDS = 120


def physical_cpus():
    """Return one permitted logical CPU per physical core, even when SMT siblings are consecutive."""
    cores = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        siblings = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list").read_text()
        cores.setdefault(siblings, cpu)
    return list(cores.values())


def simulated_cpu_pool(host, disk):
    # Two-disk membership tests need two owners plus a helper. A smaller runner can
    # still test a shared node identity by emulating independent CPU pools per disk.
    # The separate startup capacity test always contends on a single host file.
    return host / ("cpu.lock" if len(physical_cpus()) >= 3 else f"{disk}.cpu.lock")


def create_image(data_dir, mib=1024):
    # Shared SDK tests create several default-size, preallocated 64 MiB Chunks.
    data_dir.mkdir(parents=True, exist_ok=True)
    image = data_dir / "device.img"
    with image.open("xb") as stream:
        stream.truncate(mib << 20)
    return image


def disk_args(data_dir, meta_dir=None, port=0):
    if meta_dir is None:
        meta_dir = data_dir.with_name(data_dir.name + ".meta")
    return [str(port), f"--disk-data-dir={data_dir}", f"--disk-meta-dir={meta_dir}"]
