"""Exercise two actual SDK instances and process failover on private PostgreSQL and SPDK AIO disks."""
from contextlib import ExitStack
from pathlib import Path
import signal
import socket
import http.client
import json
import os
import resource
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / "tests/chaos"), str(ROOT / "tests/ut/integration")]
from cluster_chaos import Cluster
from postgres_fixture import private_database
from temporary_postgres import TemporaryPostgres
from takeover import exercise_takeover
from inspection_checks import check_inspection


def exercise(core, build, work, shards, installed, limited=False, fuse=False):
    with ExitStack() as stack:
        pg = stack.enter_context(TemporaryPostgres())
        env = stack.enter_context(private_database(pg.env))
        cluster = Cluster(core, env, work, work, disk_count=4, second_metaserver=False,
                          default_chunks=shards > 1, image_mib=512)
        stack.callback(cluster.close)
        cluster.bootstrap()

        def stop(p):
            if p.poll() is None:
                p.send_signal(signal.SIGCONT)
                p.terminate()
                try:
                    p.wait(10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()

        prefix = Path(os.environ.get("NEOFS_ROOT", ROOT / "output/neofs"))
        server = prefix / "bin/neofs_metaserver" if installed else build / "neofs_metaserver"

        endpoint = "--coordinator=" + cluster.address
        budget = ["--cpus=2" if limited else "--cpus=4", "--memory-mib=1024"]
        for partial in ([], budget[:1], budget[1:]):
            invalid = subprocess.run([server, endpoint, *partial], env=env, capture_output=True, timeout=10)
            assert invalid.returncode == 1 and b"specify both" in invalid.stderr, invalid
        for command in ([], ["mkfs"]):
            invalid = subprocess.run([server, *command, endpoint, "--cpus=1", "--memory-mib=256"],
                                     env=env, capture_output=True, timeout=10)
            assert invalid.returncode == 1 and b"512 MiB" in invalid.stderr, invalid
        base = [server, endpoint, *budget]
        for flags, reason in ((["--peer-max-inbound=4097"], b"max_inbound"),
                              (["--connections-per-peer=9", "--peer-max-outbound=8"], b"per_peer"),
                              (["--max-inflight-rpcs=65537"], b"RPC budget")):
            invalid = subprocess.run([*base, *flags], env=env, capture_output=True, timeout=10)
            assert invalid.returncode == 1 and reason in invalid.stderr, invalid
        missing = subprocess.run(base, env=env, capture_output=True, timeout=25)
        assert missing.returncode == 1 and b"mkfs first" in missing.stderr, missing
        mkfs = [server, "mkfs", *base[1:], f"--shards={shards}"]

        def inspect(code, result, checked):
            checker = server.with_name("neofs_fsck")
            run = subprocess.run([checker, endpoint, *budget], env=env, capture_output=True, text=True, timeout=90)
            assert run.returncode == code, (run.returncode, run.stdout, run.stderr[-500:])
            row = json.loads(run.stdout.strip().splitlines()[-1])
            assert (row["result"], row["checked"]) == (result, checked), row
            print(f"fsck shards={shards} result={result} checked={checked} files={row['files']}", flush=True)
            return row

        if shards == 1:
            assert inspect(2, "incomplete", 0)["stage"] == "superblock"
        if shards == 6:
            # A six-way stripe has over 100 files per owner. Make each
            # owner's batch span several Data Blobs even on the first read.
            mkfs += ["--capacity-bytes=4096", "--segment-bytes=262144", "--segments=32"]
        if fuse:
            mkfs.append("--capacity-bytes=67108864")  # Verify the soft limit through statvfs.
        if shards == 1:
            mkfs.append("--segment-bytes=65536")
        if shards == 2:
            mkfs.append("--rpc-merge-filesize-upper-limit=131072")
        # A concurrent formatter may win between inspect and acquire. Both must see the same ID.
        processes = [subprocess.Popen(mkfs, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) for _ in range(2)]
        ids = []
        for proc in processes:
            stdout, stderr = proc.communicate(timeout=45)
            assert proc.returncode == 0, (stdout, stderr)
            ids.append(next(line for line in stdout.splitlines() if b"NeoFS superblock" in line))
        assert ids[0] == ids[1] and b"version=9 " in ids[0]
        expected = 131072 if shards == 2 else 262144
        assert f"rpc_merge_filesize_upper_limit={expected}".encode() in ids[0]
        no_port = subprocess.run([*base, "--inspect=on"], env=env, capture_output=True, timeout=10)
        assert no_port.returncode == 1 and b"requires --metrics-port" in no_port.stderr
        for flag in ("--inspect=invalid", "--space-report-ms=999", "--metrics-ip=0.0.0.0", "--capacity-bytes=100", "--shard=1,1", "--shard=1,", "--shard=,1", "--takeover=invalid", "--peer-workers=0", "--connections-per-peer=0", "--blob-io-threads=-1",
                     "--rpc-merge-filesize-upper-limit=4095", "--rpc-merge-filesize-upper-limit=1048577",
                     "--inlined-filesize-upper-limit=1025", "--inlined_filesize_upper_limit=-1",
                     "--read-group-items=0", "--read-group-items=513",
                     "--commit-bytes=262143", "--commit-bytes=4194305", "--commit-items=63", "--commit-items=1025"):
            result = subprocess.run([*base, flag], env=env, capture_output=True, timeout=10)
            assert result.returncode == 2, result
        geometry = [x for x in mkfs if not str(x).startswith("--rpc-merge-filesize-upper-limit=")]
        for wrong in ([*geometry, "--rpc-merge-filesize-upper-limit=65536"],
                      [*base, "--rpc_merge_filesize_upper_limit=65536"],
                      [server, "mkfs", *base[1:]], [*base, "--segment-bytes=131072"],
                      [*base, "--segments=5"], [*base, f"--shards={shards + 1}"]):
            result = subprocess.run(wrong, env=env, capture_output=True, timeout=25)
            assert result.returncode == 1 and b"geometry" in result.stderr, result

        base.append("--space-report-ms=1000")
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            metrics_port = listener.getsockname()[1]

        def metrics():
            connection = http.client.HTTPConnection("127.0.0.1", metrics_port, timeout=3)
            try:
                connection.request("GET", "/metrics")
                response = connection.getresponse()
                assert response.status == 200
                body = response.read().decode()
                assert body.endswith("# EOF\n")
                assert "# TYPE kytestore_neofs_rpc_latency_seconds histogram" in body
                assert 'le="+Inf"' in body
                # Keep integer precision for IDs and counters. Operation histograms
                # have fractional second sums and multiple samples per metric name.
                return {line.split("{")[0]: int(line.rsplit(" ", 1)[1]) for line in body.splitlines()
                        if line.startswith("kytestore_neofs_") and ',op="' not in line}
            finally:
                connection.close()

        ports = {0: metrics_port}

        def start(shard=0, restart=0, stable_head=False):
            log = work / f"neofs-{shard}-{restart}.log"
            args = [*base,
                    f"--shard={shard}", "--takeover=off", "--lease-ms=4000", "--verify-on-open=on"]
            if stable_head:
                # Isolate tests that require a stable journal prefix. Lease
                # expiration and recovery continue with periodic cleaning off.
                args.append("--gc-ms=0")
            if shards == 2:
                args += ["--inlined_filesize_upper_limit=512", "--peer-max-outbound=39", "--peer-max-inbound=82",
                         "--max-inflight-rpcs=33"]
                if shard == 1:
                    args.append("--connections-per-peer=11")
            if shards == 4:
                if shard not in ports:
                    with socket.socket() as sock:
                        sock.bind(("127.0.0.1", 0))
                        ports[shard] = sock.getsockname()[1]
                args += [f"--metrics-port={ports[shard]}", "--inspect=on"]
                if not shard:
                    args.append("--trace-every=1000")
            if shards == 1:
                # Require cold reads and at least one rotation independent of queue timing.
                # The 96 initial contents and 46 overwrites alone exceed this segment.
                args += ["--cache-pages=0"]
            else:
                args += ["--cache-pages=1"]
            # Start before MS recovery, independently of the random timing in soak.py.
            # Exercise the same NM process beyond the old 3.15-second retry budget.
            discovery_gap = shards == 1 and not restart
            if discovery_gap:
                cluster.crash("ms")
            with log.open("w") as f:
                p = subprocess.Popen(args, env=env, stdout=f, stderr=f)
            stack.callback(stop, p)
            if discovery_gap:
                time.sleep(5.5)
                messages = log.read_text(errors="replace")
                if p.poll() is not None or "NeoFS ready" in messages:
                    raise AssertionError("NM exited or became ready without MS")
                cluster.start("ms")
                cluster.ready("ms")
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline and p.poll() is None:
                messages = log.read_text(errors="replace")
                if "NeoFS ready" in messages:
                    inline_limit = 512 if shards == 2 else 1024
                    values = {"cache-pages": 0 if shards == 1 else 1}
                    if shards == 2:
                        values.update({"peer-max-outbound": 39, "peer-max-inbound": 82, "max-inflight-rpcs": 33})
                        if shard:
                            values["connections-per-peer"] = 11
                    for key, value in values.items():
                        assert messages.count(f"config {key}={value} source=") == 1, (key, value, messages)
                    assert f"inlined_filesize_upper_limit={inline_limit}" in messages
                    assert f"rpc_merge_filesize_upper_limit={expected}" in messages
                    if discovery_gap:
                        retries = [line for line in messages.splitlines() if line.startswith("NeoFS startup namespace=")]
                        print(f"startup recovered after 5.5 s MS outage, transient attempts={len(retries)}")
                        for line in messages.splitlines():
                            if line.startswith(("NeoFS startup namespace=", "NeoFS superblock read namespace=")):
                                print(line)
                    if limited:
                        mask = os.sched_getaffinity(p.pid)
                        if len(mask) > 2:
                            raise AssertionError("NeoFS CPU limit missing")
                        for task in Path(f"/proc/{p.pid}/task").iterdir():
                            try:
                                if not os.sched_getaffinity(int(task.name)) <= mask:
                                    raise AssertionError("NeoFS CPU restriction not inherited")
                            except ProcessLookupError:
                                pass  # A short-lived task has already exited.
                        soft, hard = resource.prlimit(p.pid, resource.RLIMIT_AS)
                        if soft == resource.RLIM_INFINITY or hard == resource.RLIM_INFINITY or max(soft, hard) > 1024 << 20:
                            raise AssertionError("NeoFS address space limit missing")
                    return p
                time.sleep(0.1)
            diagnostics = [line for line in log.read_text(errors="replace").splitlines() if "NeoFS" in line]
            raise RuntimeError(f"startup failed {p.poll()} at shard {shard}: {diagnostics[-6:]}")

        def check_token_restart(victim):
            # A writer with automatic renewal disabled, a new contender,
            # and an active SDK reader must span the entire outage.
            client = subprocess.Popen([build / "neofs_token_cluster", cluster.address, work], env=env)
            stack.callback(stop, client)

            def wait_signal(name):
                deadline = time.monotonic() + 30
                while not (work / name).exists():
                    if client.poll() is not None or time.monotonic() > deadline:
                        raise AssertionError(f"token test failed waiting for {name}, exit={client.poll()}")
                    time.sleep(0.05)

            wait_signal("warm")
            victim.kill()
            victim.wait()
            time.sleep(11)
            (work / "offline").touch()
            wait_signal("checked")
            active = start(0, restart=2)
            (work / "replaced").touch()
            if client.wait(timeout=40) != 0:
                raise AssertionError("token verification failed after replacement")
            return active

        def recover_tail(nm, restart):
            ready, write = work / "tail-ready", work / "tail-write"
            ready.unlink(missing_ok=True)
            write.unlink(missing_ok=True)
            probe_cmd = [build / "neofs_token_cluster", cluster.address, work]
            writer = subprocess.Popen([*probe_cmd, "abandon"], env=env)
            stack.callback(stop, writer)
            deadline = time.monotonic() + 20
            while not ready.exists():
                if writer.poll() is not None or time.monotonic() > deadline:
                    raise AssertionError("exclusive writer could not establish a durable prefix")
                time.sleep(0.02)
            nm.send_signal(signal.SIGSTOP)
            os.waitpid(nm.pid, os.WUNTRACED)
            write.touch()
            if writer.wait(timeout=5) != -signal.SIGKILL:
                raise AssertionError("the SDK did not reach its post-append crash point")
            if restart:
                nm.kill()
                nm.wait()
                time.sleep(10)
                nm = start(0, restart=3)
            else:
                nm.send_signal(signal.SIGCONT)
            subprocess.run([*probe_cmd, "recover"], env=env, check=True, timeout=85)
            print(f"recovered unsynced SDK tail with NM restart={restart}", flush=True)
            return nm

        def probe(mode):
            result = subprocess.run([build / "neofs_probe", cluster.address, str(shards), mode, *(["--limited"] if limited else [])],
                           env=env, check=True, timeout=100, text=True, stdout=subprocess.PIPE)
            print(result.stdout, end="")
            return result.stdout

        if shards == 1:
            # Formatting alone must never let a checker fabricate an empty shard.
            assert inspect(2, "incomplete", 0)["stage"] == "inspect"
        if shards == 6:
            exercise_takeover(stack, stop, base, build, cluster, env, work, metrics_port, metrics)
            return

        owner = start()
        if fuse:
            sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "fuse"))
            from smoke import check_mount
            other = start(1)
            binary = prefix / "bin/neofs_mount" if installed else build / "neofs_mount"
            check_mount(binary, build / "neofs_fuse_probe", cluster.address, work, env)
            if "--fuse-pytorch" in sys.argv[3:]:
                from smoke import check_training
                check_training(binary, cluster.address, work, env)
            # Rebuild both owners from Blob before checking the saved link
            # target and data again through a fresh native client.
            stop(other)
            stop(owner)
            owner = start(0, restart=1)
            other = start(1, restart=1)
            subprocess.run([build / "neofs_fuse_probe", "verify", cluster.address], env=env, check=True, timeout=90)
            stop(other)
            stop(owner)
            inspect(0, "clean", shards)
            return
        if shards == 4:
            owners = [owner, *(start(i) for i in range(1, shards))]
            report = probe("fixed-write")
            layout = next(line for line in report.splitlines() if line.startswith("fixed_layout="))
            inode, unused = map(int, layout.split()[0].split("=")[1].split(","))
            check_inspection(ports, inode)

            def check_sdk(mode):
                subprocess.run([build / "neofs_sdk_cluster", cluster.address, mode, str(unused)],
                               env=env, check=True, timeout=140 if env.get("NEOFS_TEST_IDLE_LEASE") else 45)

            def check_java(mode):
                # Only run for this build's opt-in binding. Stale output from an earlier Java build is ignored.
                cache = (build / "CMakeCache.txt").read_text()
                if "NEOFS_BUILD_JAVA:BOOL=ON" not in cache.splitlines():
                    return
                test_env = env.copy()
                if installed:
                    test_env["NEOFS_JAVA_TEST_ROOT"] = str(prefix)
                subprocess.run(["bash", build / "bindings/java/contract.sh", mode, cluster.address],
                               env=test_env, check=True, timeout=100)

            check_sdk("prepare")
            subprocess.run([build / "neofs_c_ut", cluster.address], env=env, check=True, timeout=60)
            subprocess.run([build / "neofs_hdfs_ut", cluster.address], env=env, check=True, timeout=60)
            subprocess.run([build / "neofs_hdfs_c_ut", cluster.address], env=env, check=True, timeout=60)
            print("mixed native and HDFS C++ and C access verified")
            check_java("exercise")
            sample = metrics()
            assert sample["kytestore_neofs_space_reported_shards"] == 4
            assert sample["kytestore_neofs_space_complete"] == 1
            assert sample["kytestore_neofs_physical_bytes"] > sample["kytestore_neofs_meta_bytes"] > 0
            assert sample["kytestore_neofs_space_queries_total"] > 0
            assert "NeoFS nm_rpc stage=handle" in (work / "neofs-0-0.log").read_text()
            check_java("abandon")
            check_java("resume")
            stop(owners[unused])
            assert layout in probe(f"fixed-partial-{inode}")
            if unused != 0:
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    sample = metrics()
                    if sample["kytestore_neofs_space_stale_shards"] == 1:
                        break
                    time.sleep(0.2)
                assert sample["kytestore_neofs_space_stale_shards"] == 1
                assert sample["kytestore_neofs_space_complete"] == 0
            check_sdk("offline")
            for proc in owners:
                stop(proc)
            # Cross-check the actual C, C++ and HDFS results while every owner is down.
            audit = inspect(0, "clean", shards)
            assert audit["files"] > 0 and not audit["counter_drift"], audit
            # fixed-read asserts *zero* journal appends and syncs across a
            # rejected rename. A cleaner can append independently after replay.
            # Keep this strict check isolated and leave GC on for failover.
            for i in range(shards):
                start(i, restart=1, stable_head=True)
            assert layout in probe("fixed-read")
            check_sdk("recovered")
            check_java("restart")
            return
        if shards == 2:
            second = start(1)
            if "--tokens-only" in sys.argv[3:]:
                check_token_restart(owner)
                return
            if "--tail-only" in sys.argv[3:]:
                recover_tail(owner, False)
                recover_tail(owner, True)
                return
            duplicate = subprocess.run([*base, "--shards=2", "--shard=1"],
                                       env=env, capture_output=True, timeout=10)
            if duplicate.returncode != 1 or b"NeoFS ready" in duplicate.stdout:
                raise AssertionError("duplicate shard owner accepted")
            probe("multi")
            if installed:
                names = subprocess.check_output([ROOT / "plugin/neofs/examples/list.sh", cluster.address,
                                                 "127.0.0.1", "1", "2", "128"], env=env, timeout=35, text=True)
                if {line.split("\t")[-1] for line in names.splitlines()} != {f"sample-{i}" for i in range(8)}:
                    raise AssertionError("installed SDK missed a root entry")
                print("installed CMake consumer listed all 8 root entries")
            report = probe("stripe-write")
            anchor = next(int(line.split("=")[1]) for line in report.splitlines() if line.startswith("verified_parent="))
            home = anchor & 0xffff
            assert home in (0, 1)
            stop(second)
            probe("stripe-partial")
            stop(owner)
            recovered = {1 - home: start(1 - home, restart=1)}
            probe(f"stripe-recovered-{anchor}")
            recovered[home] = start(home, restart=1)
            probe("stripe-read")
            active = check_token_restart(recovered[0])
            recover_tail(active, False)
            stop(recover_tail(active, True))
            start(0, restart=4, stable_head=True)
            subprocess.run([build / "neofs_token_cluster", cluster.address, work, "handles"],
                           env=env, check=True, timeout=45)
            return
        probe("write")
        owner.kill()
        owner.wait()
        # The ungraceful owner leaves the Coordinator ticket and the MS lease to expire.
        time.sleep(10)
        replacement = start(restart=1)
        probe("read")
        # Resume a paused owner only after a different fence has published a new head.
        replacement.send_signal(signal.SIGSTOP)
        time.sleep(10)
        start(restart=2)
        probe("resume")
        replacement.send_signal(signal.SIGCONT)
        if replacement.wait(timeout=10) != 1:
            raise AssertionError("expired process did not stop serving")
        probe("check-resume")


if __name__ == "__main__":
    core, build = [Path(p).resolve() for p in sys.argv[1:3]]
    fuse = "--fuse-only" in sys.argv[3:] or "--fuse-pytorch" in sys.argv[3:]
    if fuse or "--tail-only" in sys.argv[3:] or "--tokens-only" in sys.argv[3:]:
        counts = (2,)
    else:
        counts = (6,) if "--takeover-only" in sys.argv[3:] else (1, 2, 4, 6)
    for count in counts:
        with tempfile.TemporaryDirectory(prefix="neofs-") as tmp:
            try:
                exercise(core, build, Path(tmp), count, "--installed" in sys.argv[3:], "--limited" in sys.argv[3:], fuse)
            except BaseException:
                for path in sorted(Path(tmp).glob("*.log")):
                    print(path.name, path.read_text(errors="replace")[-1000:], file=sys.stderr)
                raise
