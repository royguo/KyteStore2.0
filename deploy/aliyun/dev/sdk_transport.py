#!/usr/bin/env python3
"""Measure matched public Blob SDK operations on two private hosts, verifying the selected transport."""
import json
import os
from pathlib import Path
import re
import resource
import shutil
import http.client
import subprocess
import time

import rdma_guest as hw
import sdk_perf


class ServiceExited(Exception):
    """An exited systemd unit cannot become ready during this attempt."""


def run(*args, env=None, timeout=45):
    proc = subprocess.run(args, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout, text=True)
    if proc.returncode:
        errors = [line for line in proc.stdout.splitlines() if re.search(r'\[ERROR|\berr=|no_space|failed:', line, re.I)]
        detail = "\n".join(errors[:3])[-700:]
        raise RuntimeError(f"{Path(args[0]).name} exited {proc.returncode}: {proc.stdout[-420:]}\n{detail}")
    return proc.stdout.strip()


def wait_ready(check, seconds=35):
    end = time.monotonic() + seconds
    while True:
        try:
            return check()
        except (RuntimeError, OSError, ValueError) as error:
            if time.monotonic() >= end:
                raise RuntimeError(f"service readiness: {error}") from error
            time.sleep(.4)


def prepare(env, role, me, peer):
    hw.unpack(env)
    if not shutil.which("ip") or not shutil.which("rdma"):
        hw.install_packages("iproute2", "rdma-core")
    if not Path("/sys/class/infiniband").is_dir() or not list(Path("/sys/class/infiniband").glob("erdma*")):
        if subprocess.run(["modprobe", "erdma"]).returncode:
            hw.install_packages("linux-modules-extra-" + os.uname().release)
            run("modprobe", "erdma")
    if role == "server" and not shutil.which("pg_lsclusters"):
        hw.install_packages("postgresql", "libpq5", "libcurl4t64", "libyaml-0-2", "libnuma1")
    # Use the guest's OpenSSL, libc and kernel. The archive contains the matching verbs provider and runtime.
    for binary in ("kytestore_chunkserver", "kytestore_coordinator", "kytestore_metaserver") if role == "server" else ("blob_tool", "kytestore-fio"):
        deps = run("ldd", hw.TOOLS / "bin" / binary)
        if "not found" in deps:
            hw.install_packages("libcurl4t64", "libyaml-0-2", "libpq5", "libnuma1")
            if "not found" in run("ldd", hw.TOOLS / "bin" / binary):
                raise RuntimeError(f"missing dependency for {binary}: {deps}")
        run(binary, "--help" if binary == "blob_tool" else "--version")
    route, = json.loads(run("ip", "-j", "-4", "route", "get", peer))
    if route.get("prefsrc", route.get("src")) != me:
        raise RuntimeError("peer route does not use the private ERI address")
    device = wait_ready(lambda: hw.probe(route["dev"]), 10)
    return {"ip": me, "device": device, "interface": route["dev"], "tools_sha256": env["KYTE_LAB_BUNDLE_SHA256"]}


def start_unit(name, *argv):
    work = Path.cwd()
    exports = ["PATH", "LD_LIBRARY_PATH", "RDMAV_DRIVERS", "KYTE_METASTORE_BACKEND", "KYTE_PG_HOST",
               "KYTE_PG_USER", "KYTE_PG_DATABASE", "KYTE_PG_PORT"]
    run("systemd-run", "--quiet", "--collect", "--unit=kyte-dev-" + name, "-p", "LimitMEMLOCK=infinity",
        "-p", "LimitNOFILE=262144", "-p", "WorkingDirectory=" + str(work),
        "-p", "StandardOutput=append:" + str(work / (name + ".log")),
        "-p", "StandardError=append:" + str(work / (name + ".log")),
        *["--setenv=" + k + "=" + os.environ[k] for k in exports], *argv)


def stats():
    conn = http.client.HTTPConnection("127.0.0.1", 19002, timeout=3)
    try:
        conn.request("GET", "/stats")
        resp = conn.getresponse()
        body = resp.read().decode()
        if resp.status != 200:
            raise RuntimeError(f"CS stats HTTP {resp.status}: {body[:120]}")
        values = dict(re.findall(r"(tcp_accepted|rdma_accepted)=(\d+)", body))
    finally:
        conn.close()
    if len(values) != 2:
        raise RuntimeError("CS transport counters unavailable")
    return {k: int(v) for k, v in values.items()}


def services(host, variant="candidate"):
    before_file = Path("before-" + variant + ".json")
    marker = Path("cs-started")
    def ready():
        def registered():
            log = Path("cs.log")
            text = log.read_text(errors="replace") if log.exists() else ""
            if subprocess.run(["systemctl", "is-active", "--quiet", "kyte-dev-cs"]).returncode:
                raise ServiceExited(f"ChunkServer exited during startup: {text[-600:]}")
            if "registered node=" not in text:
                raise RuntimeError(text[-600:])
            return stats()
        before = wait_ready(registered, 180)
        before_file.write_text(json.dumps(before))
        return {"listeners": {"tcp": 19000, "rdma": 19001}, "before": before}

    if marker.is_file() and marker.read_text() == variant and subprocess.run(
            ["systemctl", "is-active", "--quiet", "kyte-dev-cs"]).returncode == 0:
        if before_file.exists():
            stats()
            return {"already_ready": True}
        # Initial SPDK formatting can exceed the first readiness window. Keep the live process and its image.
        return ready()
    # The private benchmark machines are disposable. Services survive individual Cloud Assistant invocations.
    version = run("pg_lsclusters", "--no-header").split()[0]
    if subprocess.run(["pg_isready", "-q"]).returncode:
        run("pg_ctlcluster", version, "main", "start")
    # Services run as root in this isolated pair and connect to PostgreSQL through local peer authentication.
    if run("runuser", "-u", "postgres", "--", "psql", "-Atqc", "SELECT count(*) FROM pg_roles WHERE rolname='root'") == "0":
        run("runuser", "-u", "postgres", "--", "createuser", "--superuser", "root")
    os.environ.update(KYTE_METASTORE_BACKEND="postgres", KYTE_PG_HOST="/var/run/postgresql",
                      KYTE_PG_PORT="5432", KYTE_PG_USER="root", KYTE_PG_DATABASE="postgres")
    coordinators = f"--coordinator-endpoints={host}:9700"
    binary = hw.TOOLS / "bin"
    subprocess.run(["systemctl", "stop", "kyte-dev-cs"], capture_output=True)
    cs_log = Path("cs.log")
    if cs_log.exists():
        cs_log.rename("cs-previous.log")
    if not Path("control.ready").exists():
        run("kytestore_coordinator", "schema", "apply", "--cluster-id=17")
        start_unit("coordinator", binary / "kytestore_coordinator", "serve", "--listen=" + host, "--port=9700", "--cluster-id=17")
        wait_ready(lambda: run("kytestore_metaserver", "schema", "apply", coordinators, timeout=8))
        start_unit("ms", binary / "kytestore_metaserver", "serve", "--listen=" + host, "--port=9800", coordinators,
                   "--unit-capacity-bytes=67108864")
        Path("control.ready").touch()
    params = json.loads(os.environ["KYTE_LAB_PARAMS"])
    data = Path("disk/data").resolve()
    data.mkdir(parents=True, exist_ok=True)
    image = data / "device.img"
    fresh = not image.exists()
    if fresh:
        # Each transport writes distinct Blobs. Reserve room for the baseline, paired retries, metadata and profiling.
        groups = 2 if params["concurrency"] > 1 else 1
        variants = 2 if params.get("compare_baseline") else 1
        nominal_mib = 2 * groups * variants * params["rounds"] * (params["small_mib"] + params["large_mib"])
        gib = max(4 if groups == 1 else 12, 2 + (2 * nominal_mib + 1023) // 1024)
        run("fallocate", "-l", f"{gib}G", image)
    cs = (hw.TOOLS / "baseline/bin" if variant == "baseline" else binary) / "kytestore_chunkserver"
    start_unit("cs", cs, "19000", "--listen-address=" + host, "--advertise-address=" + host,
               "--listen-transports=tcp,rdma", "--rdma-port=19001", "--admin-port=19002", coordinators,
               "--disk-data-dir=" + str(data), "--disk-meta-dir=" + str(data.parent / "meta"),
               "--node-config-dir=" + str(data.parent / "node"), "--spdk-memory-mib=512", "--memory-limit-mib=2048",
               "--heartbeat-interval-seconds=1",
               "--read-mib-per-second=0", "--write-mib-per-second=0", "--batch-pages=" + str(params.get("batch_pages", 64)),
               *(["--format-spdk"] if fresh else []))
    marker.write_text(variant)
    return ready()


def filenames(name, jobs):
    return [name] if jobs == 1 else [f"{name}-{j}" for j in range(jobs)]


class TransportMismatch(RuntimeError):
    """A completed fio run included a lane on another transport."""


def fio_sample(name, block, size, op, protocol, env, *, trace=False, jobs=1, prefix=()):
    dest = Path(f"{name}-{op}.json")
    flags = ["--verify=crc32c", "--verify_state_save=0", "--verify_state_load=0"]
    if op == "write":
        flags.append("--do_verify=0")
    if size % (block * jobs):
        raise ValueError("each fio job must transfer a whole number of blocks")
    args = [*prefix, "blob_fio", "--thread=1", "--rw=" + op, "--bs=" + str(block), "--size=" + str(size // jobs),
            "--iodepth=1", "--group_reporting=1", "--lat_percentiles=1", "--output-format=json", "--output=" + str(dest),
            *flags]
    for filename in filenames(name, jobs):
        args.extend(["--name=" + filename, "--filename=" + filename])
    job_env = dict(env, KYTE_TRANSPORT_PROTOCOL=protocol, KYTE_CHUNK_WIRE_TRACE_EVERY="1" if trace else "0")
    log = run(*args, env=job_env, timeout=90)
    relevant = [line for line in log.splitlines() if "chunk_transport_" in line or "rdma_connect_" in line or "rdma_completion_failed" in line]
    Path(f"{name}-{op}.transport.log").write_text("\n".join(relevant) + "\n")
    actual = set(re.findall(r"chunk_transport_connected transport=(TCP|RDMA)", log))
    if actual != {protocol} or "chunk_transport_fallback" in log:
        evidence = [line for line in relevant if "fallback" in line]
        raise TransportMismatch(f"requested {protocol}, observed {actual}: " + " | ".join(evidence[-3:]))
    job, = json.loads(dest.read_text())["jobs"]
    sample = job[op]
    if job["error"] or sample["io_bytes"] != size or sample["total_ios"] != size // block:
        raise RuntimeError(f"incomplete {name} {op}: {job['error']}, {sample['io_bytes']} bytes")
    pct = sample["lat_ns"]["percentile"]
    if trace:
        rows = [line for line in log.splitlines() if " rpc_wire " in line and " side=client " in line]
        expected = "append" if op == "write" else "read"
        if len(rows) != 1 or f" transport={protocol} operation={expected} " not in rows[0] or " frame_complete=1 " not in rows[0]:
            raise RuntimeError(f"missing complete {protocol} {expected} client wire trace: {rows}")
        return rows[0]
    return dict(transport=protocol, rw=op, jobs=jobs, bytes=size, bs=block, ios=sample["total_ios"], iops=sample["iops"],
                mib_s=sample["bw_bytes"] / (1 << 20), mean_inflight=sample["iops"] * sample["lat_ns"]["mean"] / 1e9,
                p50_us=pct["50.000000"] / 1000,
                p99_us=pct["99.000000"] / 1000)


def measure(host, params):
    env = dict(os.environ, KYTE_COORDINATOR_ENDPOINTS=f"{host}:9700")
    results, excluded = [], []
    attempt = str(time.time_ns())
    # Finish every single-lane trial before starting the eight-lane workloads. Balance the transport measured first
    # over four rounds. Give both transports the same recovery interval and a separate Blob per active writer.
    for jobs in dict.fromkeys((1, params["concurrency"])):
        for block, size in ((4096, params["small_mib"] << 20), (1 << 20, params["large_mib"] << 20)):
            for n in range(1, params["rounds"] + 1):
                order = ("TCP", "RDMA") if n % 4 in (0, 1) else ("RDMA", "TCP")
                for protocol in order:
                    for trial in range(2):
                        name = f"bench-{attempt}-{n}-{block}-{protocol}-{jobs}-{trial}"
                        for filename in filenames(name, jobs):
                            run("blob_tool", "create", "--name", filename, "--capacity", str(size // jobs),
                                "--copies", "1", env=env)
                        time.sleep(2)
                        try:
                            pair = [fio_sample(name, block, size, op, protocol, env, jobs=jobs) for op in ("write", "read")]
                        except TransportMismatch as error:
                            excluded.append({"case": name, "reason": str(error)})
                            Path("excluded.json").write_text(json.dumps(excluded))
                            if trial: raise
                            continue
                        results.extend(dict(sample, round=n) for sample in pair)
                        Path("samples.json").write_text(json.dumps(results))
                        break
    fields = ("round", "transport", "rw", "jobs", "bs", "bytes", "ios", "iops", "mib_s", "p50_us", "p99_us", "mean_inflight")
    return {"fields": fields, "excluded": excluded,
            "samples": [[round(row[k], 3) if isinstance(row[k], float) else row[k] for k in fields] for row in results]}


def diagnose(host):
    env = dict(os.environ, KYTE_COORDINATOR_ENDPOINTS=f"{host}:9700")
    block = 1 << 20
    traces = []
    for protocol in ("TCP", "RDMA"):
        name = f"trace-{time.time_ns()}-{protocol}"
        run("blob_tool", "create", "--name", name, "--capacity", str(block), "--copies", "1", env=env)
        for op in ("write", "read"):
            traces.append(fio_sample(name, block, block, op, protocol, env, trace=True))
    return {"wire": traces}


def collect_traces():
    # The final candidate verify checkpoint excludes old logs if a session step is retried.
    with Path("cs.log").open("rb") as log:
        log.seek(int(Path("wire-start").read_text()))
        lines = log.read().decode(errors="replace").splitlines()
    wire, stages = {}, {}
    for line in lines:
        fields = dict(re.findall(r"(\w+)=([^ ]+)", line))
        if " rpc_trace " in line:
            stages[fields["trace_id"]] = line
        if " rpc_wire " in line and fields.get("side") == "cs" and fields.get("frame_complete") == "1":
            wire[fields["transport"], fields["operation"]] = (fields["wire_id"], line)
    keys = [(kind, op) for kind in ("TCP", "RDMA") for op in ("append", "read")]
    if any(k not in wire or wire[k][0] not in stages for k in keys):
        raise RuntimeError("missing completed CS wire or stage trace for the diagnostic requests")
    return {"wire": [wire[k][1] for k in keys], "stages": [stages[wire[k][0]] for k in keys]}


def cpu_profile(action, kind, host):
    if kind not in ("tcp", "rdma"):
        raise ValueError("unknown profile transport")
    folder = Path("profile-" + kind).resolve()
    if action == "cpustart":
        folder.mkdir(exist_ok=True)
        for name in ("ready", "stop", "result.json"):
            (folder / name).unlink(missing_ok=True)
        pid = run("systemctl", "show", "kyte-dev-cs", "-p", "MainPID", "--value")
        run("systemd-run", "--quiet", "--collect", "--unit=kyte-dev-perf-" + kind,
            "/usr/bin/python3", str(Path(sdk_perf.__file__).resolve()), pid, str(folder))
        def ready():
            if not (folder / "ready").is_file():
                raise RuntimeError("waiting for CS CPU sampler")
            return {"cs_pid": int(pid)}
        return wait_ready(ready, 10)
    if action == "cpuend":
        (folder / "stop").touch()
        return wait_ready(lambda: json.loads((folder / "result.json").read_text()), 5)
    env = dict(os.environ, KYTE_COORDINATOR_ENDPOINTS=f"{host}:9700")
    block, size = 1 << 20, 128 << 20
    name = f"profile-{kind}-{time.time_ns()}"
    run("blob_tool", "create", "--name", name, "--capacity", str(size), "--copies", "1", env=env)
    results = {}
    for op in ("write", "read"):
        counters = sdk_perf.Counters([0])
        before = sdk_perf.children_cpu()
        sample = fio_sample(name, block, size, op, kind.upper(), env)
        results[op] = dict(counters.finish(), child_cpu_s=sdk_perf.children_cpu() - before, bytes=size, mib_s=sample["mib_s"])
    return results


def main():
    env = os.environ
    service, _, variant = env["KYTE_LAB_STEP"].partition("-")
    variant = variant or "candidate"
    roles = json.loads(env["KYTE_LAB_HOSTS"])
    role = env["KYTE_LAB_ROLE"]
    me, peer = roles[role][0], roles["server" if role == "client" else "client"][0]
    hw.configure_tools()
    if role == "client":
        soft, hard = resource.getrlimit(resource.RLIMIT_MEMLOCK)
        if soft != resource.RLIM_INFINITY:
            try:
                resource.setrlimit(resource.RLIMIT_MEMLOCK, (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
            except (ValueError, OSError):
                resource.setrlimit(resource.RLIMIT_MEMLOCK, (hard, hard))

    if variant == "baseline":
        libs = hw.TOOLS / "baseline/lib"
        if not libs.is_dir():
            raise RuntimeError("compare_baseline requires a baseline SDK archive in the bundle")
        env["LD_LIBRARY_PATH"] = str(libs) + ":" + env["LD_LIBRARY_PATH"]
    if service == "prepare":
        data = prepare(env, role, me, peer)
    elif service in ("cpustart", "cpuwork", "cpuend"):
        data = cpu_profile(service, variant, peer)
    elif service == "services":
        data = services(me, variant)
    elif service == "measure":
        data = measure(peer, json.loads(env["KYTE_LAB_PARAMS"]))
    elif service == "diagnose":
        data = diagnose(peer)
    elif service == "collect":
        data = collect_traces()
    elif service == "verify":
        if variant == "candidate" and json.loads(env["KYTE_LAB_PARAMS"]).get("wire_trace"):
            Path("wire-start").write_text(str(Path("cs.log").stat().st_size))
        current = stats()
        before = json.loads(Path("before-" + variant + ".json").read_text())
        data = {k: v - before[k] for k, v in current.items()}
        if min(data.values()) <= 0:
            raise RuntimeError(f"both listeners must accept connections: {data}")
    else:
        raise ValueError("unknown SDK transport step")
    print(json.dumps(data))


if __name__ == "__main__":
    main()
