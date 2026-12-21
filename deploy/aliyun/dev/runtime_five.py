#!/usr/bin/env python3
"""Read-only hardware inventory for the Blob and NeoFS runtime test cluster."""
import json
import os
import platform
import subprocess
from pathlib import Path


def describe():
    disks = json.loads(subprocess.check_output(
        ["lsblk", "--json", "--bytes", "--nodeps", "-o", "NAME,SIZE,TYPE,ROTA,MODEL"], text=True))
    return {
        "role": os.environ["KYTE_LAB_ROLE"],
        "index": int(os.environ["KYTE_LAB_INDEX"]),
        "kernel": platform.release(),
        "architecture": platform.machine(),
        "cpus": len(os.sched_getaffinity(0)),
        "memory_kib": int(Path("/proc/meminfo").read_text().split("MemTotal:")[1].split()[0]),
        "disks": [disk for disk in disks["blockdevices"] if disk["type"] == "disk"],
        "interfaces": sorted(p.name for p in Path("/sys/class/net").iterdir() if p.name != "lo"),
    }


if __name__ == "__main__":
    print(json.dumps(describe()))
