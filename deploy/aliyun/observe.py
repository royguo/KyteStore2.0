"""Private TCP baseline and Linux counters sampled over the SDK's shared UTC phase windows."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import socket
import socketserver
import sys
import time
from urllib.request import urlopen


PORT = 19100
BLOCK = b"x" * (256 << 10)


def cs_cpu_budget(disks, allowed, cpu_root=Path("/sys/devices/system/cpu")):
    """Divide the storage CPU pool by physical core, including one helper per CS budget."""
    if disks < 1:
        raise ValueError("need a positive disk count")
    # Sibling lists also identify cores when the cpuset exposes just one SMT thread.
    cores = {(cpu_root / f"cpu{cpu}/topology/thread_siblings_list").read_text().strip() for cpu in allowed}
    if len(cores) <= disks:
        raise ValueError(f"{len(cores)} physical cores for {disks} disks leaves no helper core")
    # A host with fewer than two cores per disk can share the helper core.
    return max(2, len(cores) // disks)


def cs_memory_budget(percent, proc=Path("/proc"), cgroup=Path("/sys/fs/cgroup"), disks=1):
    """Return managed and total deployment MiB for one CS on a disposable lab host."""
    if not 1 <= percent <= 90:
        raise ValueError("CS memory percent must be in [1, 90]")
    total = int(re.search(r"^MemTotal:\s+(\d+) kB", (proc / "meminfo").read_text(), re.M)[1]) * 1024
    # A nested service can inherit its effective limit from any ancestor. Linux hosts
    # may expose unified cgroups or the older memory controller.
    for line in (proc / "self/cgroup").read_text().splitlines():
        _, controllers, path = line.split(":", 2)
        if not controllers:
            base, filename = cgroup, "memory.max"
        elif "memory" in controllers.split(","):
            base, filename = cgroup / "memory", "memory.limit_in_bytes"
        else:
            continue
        # A container can see a process path outside the visible cgroup mount. Its mount root still has a ceiling.
        current = base if ".." in Path(path).parts else base / path.lstrip("/")
        while True:
            limit = current / filename
            if limit.is_file():
                value = limit.read_text().strip()
                if value.isdecimal() and int(value) > 0:
                    total = min(total, int(value))
            if current == base:
                break
            current = current.parent
    if disks < 1:
        raise ValueError("need a positive disk count")
    envelope = total * percent // (100 * 1024 * 1024 * disks)
    rss_mib = 256
    if envelope <= rss_mib:
        raise ValueError(f"CS deployment envelope {envelope} MiB cannot cover {rss_mib} MiB RSS allowance")
    return envelope - rss_mib, envelope


def until(epoch):
    time.sleep(max(0, epoch - time.time()))


class Drain(socketserver.BaseRequestHandler):
    def handle(self):
        buffer = bytearray(len(BLOCK))
        self.request.settimeout(12)
        while self.request.recv_into(buffer):
            pass


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def send(epoch, seconds, addresses):
    def stream(ip):
        # An early idle connection would expire at the receiver before a coordinated future start.
        until(epoch)
        with socket.create_connection((ip, PORT), 5) as sock:
            count = 0
            while time.time() < epoch + seconds:
                sock.sendall(BLOCK)
                count += len(BLOCK)
            return count
    with ThreadPoolExecutor(len(addresses) * 4) as pool:
        return sum(pool.map(stream, addresses * 4))


def processes(proc=Path("/proc"), owners=None):
    page_size = os.sysconf("SC_PAGE_SIZE")
    rss = {}
    owner = None
    for exe in proc.glob("[0-9]*/exe"):
        try:
            # An RTC owner can rename its main thread. The executable stays stable across thread names.
            name = exe.resolve(strict=True).name
            if name.startswith("kytestore_") or name in ("mini_cluster_bench", "postgres", "fdbserver"):
                rss[name] = rss.get(name, 0) + int((exe.parent / "statm").read_text().split()[1]) * page_size
            if name == "kytestore_chunkserver":
                # The main RTC thread is pinned. Field 22 distinguishes a restarted service that reused a PID.
                stat = (exe.parent / "task" / exe.parent.name / "stat").read_text()
                name_end = stat.rindex(")")
                if stat[stat.index("(") + 1:name_end] == "kyte-owner":
                    fields = stat[name_end + 2:].split()
                    owner = (exe.parent.name, int(fields[19]), int(fields[36]), int(fields[11]) + int(fields[12]))
                    if owners is not None:
                        args = (exe.parent / "cmdline").read_bytes()
                        match = re.search(rb"--disk-data-dir=/mnt/kyte-lab-(data-\d+)/data\x00", args)
                        if match:
                            label = match[1].decode()
                            owners[label] = owner
                            rss[label] = int((exe.parent / "statm").read_text().split()[1]) * page_size
        except (OSError, RuntimeError, ValueError, IndexError):
            continue
    return rss, owner


def owner_load(first, last, elapsed, ticks_per_second):
    before, after = first["owner"], last["owner"]
    # Deltas are meaningful only across the same process lifetime on the same pinned CPU.
    if not before or not after or before[:3] != after[:3] or elapsed <= 0:
        return None
    cpu = after[2]
    if not 0 <= cpu < min(len(first["cores"]), len(last["cores"])):
        return None
    a, b = first["cores"][cpu], last["cores"][cpu]
    total = b[0] - a[0]
    if total <= 0:
        return None
    return dict(core=cpu, thread_pct=round(100*(after[3]-before[3])/(ticks_per_second*elapsed), 1),
                core_busy_pct=round(100*(b[1]-a[1])/total, 1), softirq_pct=round(100*(b[2]-a[2])/total, 1))


IO_KEYS = ("reads", "writes", "read_bytes", "write_bytes", "io_ms", "weighted_ms")


def disk_counters(devices, lines):
    result = {}
    for line in lines:
        r = line.split()
        if r[2] in devices:
            result[devices[r[2]]] = dict(zip(IO_KEYS, (int(r[3]), int(r[7]), 512*int(r[5]), 512*int(r[9]),
                                                        int(r[12]), int(r[13]))))
    if len(result) != len(devices):
        raise ValueError("missing disk counters for an active lab mount")
    return result


def mounted_devices():
    # Never count a boot device or the client's unmounted local disks as CS IO.
    devices = {}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        row = line.split()
        if re.fullmatch(r"/mnt/kyte-lab-(data(-\d+)?|fdb)", row[4]):
            devices[(Path("/sys/dev/block") / row[2]).resolve().name] = row[4].removeprefix("/mnt/kyte-lab-")
    return devices


def counters(devices=None):
    cpus = [list(map(int, line.split()[1:9])) for line in Path("/proc/stat").read_text().splitlines()
            if line.startswith("cpu")]
    cpu = cpus[0]
    net = [row.split(":")[1].split() for row in Path("/proc/net/dev").read_text().splitlines()[2:]
           if row.split(":")[0].strip() != "lo"]
    devices = mounted_devices() if devices is None else devices
    disks = disk_counters(devices, Path("/proc/diskstats").read_text().splitlines())
    data = [v for k, v in disks.items() if k != "fdb"]
    mem = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    owners = {}
    rss, owner = processes(owners=owners)
    return dict(owner=owner, cores=[(sum(v), sum(v)-v[3]-v[4], v[6]) for v in cpus[1:]], cpu=sum(cpu), busy=sum(cpu) - cpu[3] - cpu[4], rx=sum(int(n[0]) for n in net),
                tx=sum(int(n[8]) for n in net), available=int(mem["MemAvailable"].split()[0]) * 1024,
                disks=disks, owners=owners, rss=rss, **{k: sum(d[k] for d in data) for k in IO_KEYS})


def disk_rates(a, b, elapsed):
    row = {k: round((b[k] - a[k]) / elapsed, 2) for k in IO_KEYS[:4]}
    row.update(io_busy_pct=round((b["io_ms"]-a["io_ms"])/(10*elapsed), 2),
               avg_queue=round((b["weighted_ms"]-a["weighted_ms"])/(1000*elapsed), 3))
    return row


def stage_counters(text, operation):
    """Read cumulative seconds and sample counts for one physical Chunk operation."""
    values = {}
    metric = "kytestore_chunkserver_stage_duration_seconds_"
    for line in text.splitlines():
        if not line.startswith((metric + "count{", metric + "sum{")):
            continue
        series, value = line.rsplit(None, 1)
        kind, labels = series[len(metric):].split("{", 1)
        labels = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        if labels.get("operation") == operation and "stage" in labels:
            values.setdefault(labels["stage"], {})[kind] = float(value)
    return values


def scrape_stages(ip, operation):
    try:
        endpoint = ip if ":" in ip else f"{ip}:19001"
        with urlopen(f"http://{endpoint}/metrics", timeout=1) as response:
            return stage_counters(response.read().decode(), operation)
    except (OSError, ValueError):
        return {}


def stage_means(first, last):
    means = {}
    for stage in first.keys() & last.keys():
        a, b = first[stage], last[stage]
        if a.keys() == b.keys() == {"count", "sum"} and b["count"] > a["count"] and b["sum"] >= a["sum"]:
            count = int(b["count"] - a["count"])
            means[stage] = dict(samples=count, mean_us=round(1e6 * (b["sum"] - a["sum"]) / count, 2))
    return means


def sample(epoch, windows, cs_ip=None, count=None):
    result = {}
    targets = {"data": cs_ip} if cs_ip else {}
    capture = counters
    if count:
        from topology import cs_ports
        devices = mounted_devices()
        targets = {f"data-{i}": f"{cs_ip}:{cs_ports(i)[1]}" for i in range(int(count))}
        if set(devices.values()) - {"fdb"} != set(targets):
            raise ValueError("CS mount inventory changed")
        capture = lambda: counters(devices)
    for name, (start, end) in sorted(windows.items(), key=lambda kv: kv[1][0]):
        until(epoch + start)
        begin = time.monotonic()
        first = capture()
        samples = [first]
        snapshots = {key: [] for key in targets}
        stage_times = [epoch + start + (end - start) * f for f in (0.1, 0.9)] if cs_ip and name != "network" else []
        while time.time() < epoch + end:
            until(min(time.time() + 5, epoch + end))
            samples.append(capture())
            for key, address in targets.items():
                history = snapshots[key]
                if len(history) >= len(stage_times) or time.time() < stage_times[len(history)]:
                    continue
                # Zero-count histograms are omitted until the next metrics export. Keep seeking
                # a usable baseline, or retry a missing end sample, within this same workload.
                stages = scrape_stages(address, "append" if name == "append" else "read")
                if stages:
                    history.append(stages)
        elapsed = time.monotonic() - begin
        last = samples[-1]
        delta = {k: last[k] - first[k] for k in first if k not in ("rss", "available", "cores", "owner", "owners", "disks")}
        row = {k: round(delta[k] / elapsed, 2) for k in ("rx", "tx", "reads", "writes", "read_bytes", "write_bytes")}
        row.update(cpu_busy_pct=round(100 * delta["busy"] / max(1, delta["cpu"]), 2),
                   io_busy_pct=round(delta["io_ms"] / (10 * elapsed), 2), avg_queue=round(delta["weighted_ms"] / (1000 * elapsed), 3),
                   min_available_mib=min(x["available"] for x in samples) >> 20,
                   rss_peak_mib={k: max(x["rss"].get(k, 0) for x in samples) >> 20 for k in set().union(*(x["rss"] for x in samples))})
        row["busiest_core_pct"] = round(max(100*(b1-b0)/max(1, t1-t0)
            for (t0,b0,_),(t1,b1,_) in zip(first["cores"], last["cores"])), 2)
        ticks = os.sysconf("SC_CLK_TCK")
        if count:
            row["disks"] = {k: disk_rates(d, last["disks"][k], elapsed) for k, d in first["disks"].items()}
            row["avg_queue"] = round(row["avg_queue"]/int(count), 3)
            row["io_busy_pct"] = round(row["io_busy_pct"]/int(count), 2)
        for label in targets:
            a, b, target = first, last, row
            if count:
                target = row["disks"][label]
                a, b = (dict(x, owner=x["owners"].get(label)) for x in (first, last))
                target["rss_peak_mib"] = row["rss_peak_mib"].get(label)
            owner = owner_load(a, b, elapsed, ticks)
            if owner is not None:
                target["rtc_owner"] = owner
            if len(snapshots[label]) == 2 and a["owner"] and b["owner"] and a["owner"][:2] == b["owner"][:2]:
                target["stages"] = stage_means(*snapshots[label])
        result[name] = row
        # Keep completed windows available when the data workload fails later in the run.
        data = Path("telemetry.json.tmp")
        data.write_text(json.dumps(result, separators=(",", ":")))
        data.replace("telemetry.json")


if __name__ == "__main__":
    mode, *args = sys.argv[1:]
    if mode == "cs-cpus":
        cpus = set(os.sched_getaffinity(0))
        if os.environ.get("KYTE_LAB_CPUS"):
            cpus.intersection_update(map(int, os.environ["KYTE_LAB_CPUS"].split()))
        print(cs_cpu_budget(int(args[0]), cpus))
    elif mode == "cs-memory":
        print(*cs_memory_budget(int(args[0]), disks=int(args[1]) if len(args) > 1 else 1))
    elif mode == "listen":
        with Server((args[0], PORT), Drain) as server:
            server.serve_forever()
    elif mode == "send":
        epoch, seconds = map(int, args[:2])
        print(json.dumps(dict(bytes=send(epoch, seconds, args[2:]), epoch=epoch, seconds=seconds)))
    elif mode == "sample":
        sample(int(args[0]), json.loads(args[1]), *args[2:])
    else:
        raise SystemExit("unknown observation mode")
