"""Time-aligned host counters for the trial. Capture cumulative counters so pauses stay visible."""
import argparse
import json
import os
import time
from pathlib import Path

from counters import Counters, cpu_group, process_usage


def snapshot(pids):
    """Device rows are separate to avoid counting both a bond and its members."""
    cpu = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
    net = {}
    for line in Path("/proc/net/dev").read_text().splitlines()[2:]:
        name, data = line.split(":")
        values = list(map(int, data.split()))
        net[name.strip()] = dict(rx_bytes=values[0], tx_bytes=values[8], rx_drops=values[3], tx_drops=values[11])
    disks = {}
    for line in Path("/proc/diskstats").read_text().splitlines():
        values = line.split()
        if values[2].startswith(("ram", "loop")):
            continue
        disks[values[2]] = dict(reads=int(values[3]), read_sectors=int(values[5]), writes=int(values[7]),
                               write_sectors=int(values[9]), busy_ms=int(values[12]))
    processes = {}
    for key, pid in pids.items():
        try:
            ticks, rss = process_usage(pid)
            processes[key] = dict(pid=pid, cpu_ticks=ticks, rss=rss)
        except (FileNotFoundError, ProcessLookupError):
            processes[key] = dict(pid=pid, exited=True)
    return dict(epoch_ms=time.time_ns() // 1_000_000, ticks_per_second=os.sysconf("SC_CLK_TCK"), cpu=cpu,
                cgroup=cpu_group(), interfaces=net, devices=disks, processes=processes)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=900)
    parser.add_argument("--cs-admin", type=int, action="append", default=[], help="local CS admin port, repeat per disk")
    parser.add_argument("--pid", type=int, action="append", default=[])
    parser.add_argument("--ms", nargs=3, metavar=("BINARY", "CO", "MS"))
    args = parser.parse_args()
    end = time.monotonic() + args.seconds
    while time.monotonic() < end:
        tick = time.monotonic()
        row = snapshot({str(pid): pid for pid in args.pid})
        for port in args.cs_admin:
            row[f"cs_{port}"] = Counters.chunkserver(Counters.fresh(port, time.time() - 3))
        if args.ms:
            binary, seeds, endpoint = args.ms
            row["ms"] = Counters.ms_requests([binary, "metrics", "--coordinator-endpoints=" + seeds, "--endpoint=" + endpoint], os.environ)
        print(json.dumps(row, separators=(",", ":")), flush=True)
        time.sleep(max(0, tick + 1 - time.monotonic()))


if __name__ == "__main__":
    main()
