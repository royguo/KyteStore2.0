"""Guest-side startup and admission checks for disposable multi-disk FDB clusters."""

import json
import os
from pathlib import Path
import pwd
import re
import subprocess
import sys
import time

from topology import cs_ports, from_layout


def output(*args, timeout=15):
    return subprocess.check_output(args, text=True, timeout=timeout).strip()


def select_disks(devices, boot, role):
    """Reject an unexpected inventory before writing to any device, including the FDB disk."""
    data = [d for d in devices if d["type"] == "disk" and d["path"] not in boot]
    nvme = sorted(d["path"] for d in data if re.fullmatch(r"/dev/nvme\d+n\d+", d["path"])
                  and abs(d["size"] - (role.local_nvme_gib << 30)) <= (1 << 30))
    fdb = [d["path"] for d in data if role.fdb_gib and d["size"] == (role.fdb_gib << 30)]
    if (not boot or not any(d["path"] in boot and d["type"] == "disk" for d in devices)
            or len(nvme) != role.nvme_count or len(fdb) != bool(role.fdb_gib)
            or len(nvme) + len(fdb) != len(data) or len(set(nvme + fdb)) != len(data)):
        raise ValueError("unexpected boot, local NVMe or FDB disk layout")
    disks = {f"data-{i}": dev for i, dev in enumerate(nvme)}
    if fdb:
        disks["fdb"] = fdb[0]
    return disks


def mount_disks(run, role):
    subprocess.run(["udevadm", "settle"], check=True)
    root = output("findmnt", "-nro", "MAJ:MIN", "--target", "/")
    boot = set(output("lsblk", "-snrpo", "NAME", "/dev/block/" + root).splitlines())
    rows = json.loads(output("lsblk", "-bdJ", "-o", "PATH,TYPE,SIZE"))["blockdevices"]
    disks = select_disks(rows, boot, role)
    for name, dev in disks.items():
        # A retry may see this run's labeled ext4 filesystem. Never adopt other contents.
        labels = output("wipefs", "-n", "--noheadings", "-o", "TYPE,LABEL", dev).split()
        if labels and labels != ["ext4", "kyte" + run[:10] + name[-1]]:
            raise ValueError(f"unexpected disk signature on {dev}")
        if len(output("lsblk", "-nrpo", "NAME", dev).splitlines()) != 1:
            raise ValueError(f"expected a whole, unpartitioned disk at {dev}")
    for name, dev in disks.items():
        subprocess.run(["bash", "guest.sh", "cluster-disk", run, dev, name], check=True)


def prepare_rdma(ip):
    import rdma_guest as hw
    hw.install_packages("iproute2", "rdma-core", "ibverbs-providers", "ibverbs-utils")
    if not list(Path("/sys/class/infiniband").glob("erdma*")):
        if subprocess.run(["modprobe", "erdma"]).returncode:
            hw.install_packages("linux-modules-extra-" + os.uname().release)
            subprocess.run(["modprobe", "erdma"], check=True)
    interfaces = [link["ifname"] for link in json.loads(output("ip", "-j", "address"))
                  if any(addr["local"] == ip for addr in link.get("addr_info", []))]
    if len(interfaces) != 1:
        raise ValueError("cannot identify the assigned private interface")
    print("Active ERI", hw.probe(interfaces[0]))


def verify_transport(receipt, transport):
    path = Path(receipt + ".json")
    row = json.loads(path.read_text())
    with Path(receipt + ".log").open(errors="replace") as stream:
        protocols = set()
        for line in stream:
            if "chunk_transport_fallback" in line:
                raise ValueError("transport fallback invalidates the measurement: " + line[-320:])
            if match := re.search(r"chunk_transport_connected transport=(TCP|RDMA)", line):
                protocols.add(match[1].lower())
    if protocols != {transport}:
        raise ValueError(f"requested {transport}, observed {sorted(protocols)}")
    row["transport"] = transport
    path.write_text(json.dumps(row))


def check_directory(text, spec):
    """Require the complete placement directory, not just a matching total disk count."""
    expected = {f"{host}:9800" for host in spec["ms"]}
    if set(re.findall(r"^ms=(\S+)", text, re.M)) != expected:
        raise ValueError("not all MS endpoints are registered")
    if f"cluster_id={spec['cluster']}" not in text.splitlines():
        raise ValueError("wrong physical cluster ID")
    profile = from_layout(spec["layout"])
    slots = {}
    for ip in spec["storage"]:
        for index in range(profile.storage.nvme_count):
            tcp, _, rdma = cs_ports(index)
            slots[f"{ip}:{tcp}"] = (ip, f"{ip}:{rdma}" if profile.transport == "rdma" else None)
    nodes, disks = {}, set()
    for line in text.splitlines():
        if not line.startswith("disk="):
            continue
        row = dict(token.split("=", 1) for token in line.split() if "=" in token)
        target = slots.pop(row.get("cs"), None)
        if (not target or row.get("placement") != "1" or row.get("rdma") != target[1]
                or not row.get("node") or not row.get("disk") or row["disk"] in disks):
            raise ValueError("unexpected, repeated or ineligible disk " + line)
        if nodes.setdefault(target[0], row["node"]) != row["node"]:
            raise ValueError("disks on one host registered different node IDs")
        disks.add(row["disk"])
    if slots or len(set(nodes.values())) != len(spec["storage"]):
        raise ValueError(f"missing endpoints or duplicate storage node IDs, missing {list(slots)}")
    return nodes


def check_fdb(status, hosts):
    cluster = status["cluster"]
    config = cluster.get("configuration", {})
    processes = cluster.get("processes", {}).values()
    if (not status["client"]["database_status"]["available"] or config.get("redundancy_mode") != "double"
            or not str(config.get("storage_engine")).startswith("ssd")
            or cluster.get("fault_tolerance", {}).get("max_zone_failures_without_losing_availability", 0) < 1
            or {p["address"] for p in processes} != {f"{ip}:4500" for ip in hosts}
            or len({p["locality"]["zoneid"] for p in processes}) != len(hosts)):
        raise ValueError("FDB needs all three hosts, double SSD redundancy and one-zone failure tolerance")


def wait_for(check, seconds):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return check()
        except (ValueError, KeyError, subprocess.SubprocessError) as error:
            if time.monotonic() + 2 >= deadline:
                raise RuntimeError(f"cluster not ready after {seconds}s: {error}") from error
            time.sleep(2)


def affinity(name, cpus, cpu_root=Path("/sys/devices/system/cpu")):
    # Keep the i5 control-plane masks unchanged. All disks see the same storage pool.
    if len(cpus) < 64:
        raise ValueError("expected 64 vCPUs on a storage host")
    start, size = {"fdb": (48, 8), "coordinator": (56, 2)}.get(name, (0, 0))
    if name.startswith("cs-"):
        # Reserve physical siblings too, even when the guest numbers SMT threads in separate ranges.
        cores = {cpu: (cpu_root / f"cpu{cpu}/topology/thread_siblings_list").read_text().strip() for cpu in cpus}
        reserved = {cores[cpu] for cpu in cpus[48:]}
        pool = [cpu for cpu in cpus[:48] if cores[cpu] not in reserved]
        if not pool:
            raise ValueError("no CPU outside the control plane and OS reservation")
        return " ".join(map(str, pool))
    return " ".join(map(str, cpus[start:start+size]))


def deploy(run, pkg, action, spec, args):
    profile = from_layout(spec["layout"])
    ip, controls = spec["ip"], spec["co"]
    seeds = ",".join(f"{host}:9700" for host in controls)
    cluster = pkg / "etc/fdb.cluster"
    env = dict(os.environ, KYTE_METASTORE_BACKEND="fdb", KYTE_FDB_CLUSTER_FILE=str(cluster))
    db = Path("/mnt/kyte-lab-fdb")
    binary = pkg / "bin"
    cpus = sorted(os.sched_getaffinity(0))

    def guest(stage, name, *argv):
        settings = env.copy()
        if ip in spec["storage"]:
            settings["KYTE_LAB_CPUS"] = affinity(name, cpus)
        subprocess.run(["bash", "guest.sh", stage, run, *map(str, argv)], check=True, env=settings)

    if action == "prepare":
        if ip in spec["storage"]:
            mount_disks(run, profile.control if ip in controls else profile.storage)
        if profile.transport == "rdma" and ip not in spec["ms"]:
            prepare_rdma(ip)
        if ip in controls or ip in spec["ms"]:
            try:
                pwd.getpwnam("kyte_lab")
            except KeyError:
                subprocess.run(["useradd", "--system", "--no-create-home", "kyte_lab"], check=True)
            subprocess.run(["install", "-d", "-o", "kyte_lab", "-m", "0755", cluster.parent], check=True)
            cluster.write_text(f"kyte:{run}@" + ",".join(f"{host}:4500" for host in controls) + "\n")
            cluster.chmod(0o644)
        return
    if action == "fdb":
        if ip not in controls or not db.is_mount():
            raise ValueError("missing dedicated FDB mount")
        subprocess.run(["install", "-d", "-o", "kyte_lab", db / "data", db / "logs"], check=True)
        host = "host" + str(controls.index(ip))
        guest("cluster-unit", "fdb", "fdb", "kyte_lab", db, 65536, binary / "fdbserver", "-p", f"{ip}:4500",
              "-C", cluster, "-d", db / "data", "-L", db / "logs", "-m", "60GiB", "--cache-memory", "16GiB",
              "--locality-zoneid", host, "--locality-machineid", host)
    elif action == "configure":
        cli = [binary / "fdbcli", "-C", cluster, "--timeout", "15", "--exec"]
        subprocess.run([*cli, "configure new double ssd"], check=True, timeout=25)
        wait_for(lambda: check_fdb(json.loads(output(*cli, "status json", timeout=20)), controls), 90)
    elif action in ("coordinator", "ms", "schema-coordinator", "schema-ms"):
        ms = action.endswith("ms")
        service = binary / ("kytestore_metaserver" if ms else "kytestore_coordinator")
        option = f"--coordinator-endpoints={seeds}" if ms else f"--cluster-id={spec['cluster']}"
        if action.startswith("schema-"):
            wait_for(lambda: subprocess.run([service, "schema", "apply", option], env=env, check=True, timeout=15), 60)
        else:
            guest("cluster-unit", action, action, "kyte_lab", pkg, 0 if ms else 8192, service, "serve",
                  f"--listen={ip}", "--port=9800" if ms else "--port=9700", option,
                  *(["--unit-capacity-bytes=67108864"] if ms else []))
    elif action == "storage":
        tuning = spec["layout"]["tuning"]
        for index in range(profile.storage.nvme_count):
            tcp, _, rdma = cs_ports(index)
            guest("storage", f"cs-{index}", ip, seeds, "mounted", profile.image_gib, tuning["io_depth"],
                  tuning["aio_completion"], tuning["cs_memory_percent"], index, tcp,
                  rdma if profile.transport == "rdma" else 0, profile.storage.nvme_count,
                  spec["layout"]["rdma_budget_mib"])
    elif action == "ready":
        def admitted():
            nodes = None
            for host in controls:
                directory = output("admin_tool", "topology", "--coordinator", f"{host}:9700", timeout=5)
                current = check_directory(directory, spec)
                if nodes and nodes != current:
                    raise ValueError("inconsistent node identities across Coordinator endpoints")
                nodes = current
            # A lease may still be listed after a failed MS store probe. Require a live RPC
            # from every MS as well as a successful public SDK read before starting the timer.
            health = output("admin_tool", "health", "--coordinator", seeds, "--min-writable",
                            str(len(spec["storage"]) * profile.storage.nvme_count), timeout=10)
            if set(re.findall(r"^ms=(\S+) metrics=ok$", health, re.M)) != {f"{ip}:9800" for ip in spec["ms"]}:
                raise ValueError("one or more MS processes cannot serve requests")
            output("blob_tool", "namespace-list", "--coordinator", seeds, "--limit", "1", timeout=10)
            return nodes
        print(json.dumps(wait_for(admitted, int(args[0]))))
    else:
        raise ValueError("unknown deployment action")


if __name__ == "__main__":
    run, package, action, *args = sys.argv[1:]
    if action == "verify-transport":
        verify_transport(*args)
    else:
        plan = Path("cluster.json")
        if action == "prepare":
            plan.write_text(args[0])
        deploy(run, Path(package), action, json.loads(plan.read_text()), args)
