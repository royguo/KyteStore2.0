#!/usr/bin/env python3
"""Configuration/preflight/affinity contract against real standalone processes."""
from aio_image import SDK_CONTRACT_RATES, SDK_LIFECYCLE_SECONDS, create_image, disk_args, physical_cpus, simulated_cpu_pool
import http.client
import json
import os
from pathlib import Path
import re
import resource
import shutil
import socket
import subprocess
import sys
import tempfile
import time


class StartupTest:
    def __init__(self, server, binary, build):
        self.server_binary, self.binary = server, binary
        self.cs_bench = Path(build) / "cs_bench"
        self.root = Path(tempfile.mkdtemp(prefix="startup-process.", dir=build))
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("KYTE_")}
        self.env["KYTE_NODE_CONFIG_DIR"] = str(self.root / "node-config")
        self.env["KYTE_CPU_LOCK_FILE"] = str(self.root / "cpu.lock")
        self.cores = physical_cpus()
        self.server = None
        self.counter = 0

    @staticmethod
    def port():
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    def command(self, args, env=None, low_fds=False):
        def limit():
            resource.setrlimit(resource.RLIMIT_NOFILE, (32, 32))
        return subprocess.run([self.server_binary, *map(str, args)], env=self.env | (env or {}),
                              text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              timeout=20, preexec_fn=limit if low_fds else None)

    def reject(self, args, reason, **kwargs):
        result = self.command(args, **kwargs)
        assert result.returncode != 0 and reason in result.stdout, result.stdout

    def start(self, args, env):
        self.counter += 1
        self.log = self.root / f"server-{self.counter}.log"
        with self.log.open("w") as log:
            self.server = subprocess.Popen([self.server_binary, *map(str, args)], env=self.env | env,
                                           stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            output = self.log.read_text()
            port = re.search(r"listening 127\.0\.0\.1:(\d+)", output)
            admin = re.search(r"admin 127\.0\.0\.1:(\d+)", output)
            if port and admin:
                self.admin = int(admin[1])
                return port[1]
            assert self.server.poll() is None, output
            time.sleep(0.02)
        raise AssertionError(self.log.read_text())

    def stop(self):
        if self.server is not None:
            self.server.terminate()
            assert self.server.wait(timeout=20) == 0, self.log.read_text()
            self.server = None

    def admin_request(self, body=None, status=200, path="/config"):
        # Respect the intentionally sparse admin accept rate.
        time.sleep(0.015)
        c = http.client.HTTPConnection("127.0.0.1", self.admin, timeout=5)
        c.request("GET" if body is None else "PUT", path, body=body,
                  headers={} if body is None else {"Content-Type": "application/x-www-form-urlencoded"})
        r = c.getresponse()
        text = r.read().decode()
        c.close()
        assert r.status == status, (r.status, text)
        return text

    def check_affinity(self, owner, helpers):
        assert os.sched_getaffinity(self.server.pid) == {owner}
        workers = {}
        for task in (Path("/proc") / str(self.server.pid) / "task").iterdir():
            try:
                name = (task / "comm").read_text().strip()
                if (name.startswith(("kyte-", "dpdk-", "rte-")) or name == "chunk-meta-ckpt") and int(task.name) != self.server.pid:
                    workers[name] = os.sched_getaffinity(int(task.name))
            except (FileNotFoundError, ProcessLookupError):
                pass
        # Checkpoint helpers exist only during a dump. Check their affinity
        # when present and require the persistent helpers on every idle disk.
        assert {"kyte-journal", "kyte-scheduler"} <= workers.keys(), workers
        assert any(name.startswith(("dpdk-", "rte-")) for name in workers), workers
        for cpus in workers.values():
            assert cpus == helpers, workers

    def preflight(self):
        help_result = self.command(["--help"])
        assert help_result.returncode == 0 and "--check-config" in help_result.stdout
        directory = self.root / "untouched"
        directory.mkdir()
        data = self.root / "preflight-data"
        image = create_image(data, 32)
        meta = self.root / "preflight-meta"
        base = disk_args(data, meta)
        template = self.command(["--generate-config"])
        assert template.returncode == 0 and 'disk-meta-dir: ""' in template.stdout
        report = self.command(base + ["--format-spdk", "--dump-config=json", "--read-mib-per-second=321"])
        assert report.returncode == 0, report.stdout
        settings = {row["name"]: row for row in json.loads(report.stdout)["settings"]}
        assert settings["read-mib-per-second"]["value"] == "321" and settings["read-mib-per-second"]["dynamic"]
        assert settings["cpu"]["value"] == settings["owner-cpu"]["value"]
        assert settings["cpu"]["value"] not in settings["helper-cpus"]["value"].split(",")
        assert settings["helper-cpus"]["value"] != "auto"
        assert not meta.exists(), "configuration dump created the metadata directory"
        # A legacy disk or a small, freshly formatted image is limited to one
        # RTC even if the supplied CPU budget could run several workers.
        if len(self.cores) >= 3:
            for mode in ([], ["--format-spdk"]):
                trial = self.command(base + [*mode, "--cpus=3", "--memory-limit-mib=4096", "--dump-config=json"])
                assert trial.returncode == 0, trial.stdout
                values = {row["name"]: row["value"] for row in json.loads(trial.stdout)["settings"]}
                assert values["rtc-workers"] == values["partition-count"] == "1"
                assert "," not in values["rtc-cpus"] and values["io-depth"] == "64"
                self.reject(base + [*mode, "--cpus=3", "--rtc-workers=2", "--dump-config=json"],
                            "exceeds partition count")
        self.reject(base + ["--dump-config", "--check-config"], "multiple diagnostic actions")
        self.reject(["0", f"--disk-data-dir={data}"], "both required")
        self.reject(["0", f"--disk-meta-dir={meta}"], "both required")
        self.reject(["nvme://0000:81:00.0/1", "0"], "raw NVMe targets are disabled")
        self.reject(["0", "--disk-data-dir=nvme://0000:81:00.0/1", f"--disk-meta-dir={meta}", "--check-config"],
                    "raw NVMe targets are disabled")
        self.reject(["0", f"--disk-data-dir={data}", f"--meta-dir={meta}"], "unknown option")
        self.reject([str(image), "0"], "one numeric service port")
        self.reject(disk_args(data, data / ".") + ["--check-config"], "distinct directories")
        alias = self.root / "data-alias"
        alias.symlink_to(data, target_is_directory=True)
        self.reject(disk_args(data, alias) + ["--check-config"], "distinct directories")
        self.reject(base + [f"--node-config-dir={meta}", "--check-config"], "distinct directories")
        result = self.command(["0", "--check-config"], {"KYTE_DISK_DATA_DIR": str(data), "KYTE_DISK_META_DIR": str(meta)})
        assert result.returncode == 0 and f"disk-meta-dir={meta} source=environment" in result.stdout, result.stdout
        for flags, reason in [(["--no-such-option=1"], "unknown option"),
                              (["--admin-port=0", "--admin-port=0"], "duplicate option"),
                              (["--backend=file"], "unknown option"),
                              (["--memory-limit-mib=128"], "memory plan exceeds"),
                              (["--max-connections=0"], "max-connections out of range"),
                              (["--deployment-memory-mib=1024"], "deployment-memory-mib")]:
            self.reject(base + flags, reason)
        self.reject(base, "NOFILE", low_fds=True)
        self.reject(base, "admin-port", env={"KYTE_ADMIN_PORT": "invalid"})
        self.reject(disk_args(data, meta, 19000) + ["--admin-port=19000"], "conflicting")
        allowed = sorted(os.sched_getaffinity(0))
        owner = allowed[0]
        self.reject(base + [f"--cpu={owner}", f"--helper-cpus={owner}"], "exclude owner")
        unavailable = next((c for c in range(1024) if c not in allowed), None)
        if unavailable is not None:
            self.reject(base + [f"--cpu={unavailable}"], "outside allowed")
        result = self.command(base + ["--check-config", "--admin-port=0"], {"KYTE_ADMIN_PORT": "invalid"})
        assert result.returncode == 0 and "source=command-line" in result.stdout, result.stdout
        assert not list(directory.iterdir()), list(directory.iterdir())
        assert not (self.root / "node-config").exists()
        self.reject(disk_args(directory / "missing", meta) + ["--check-config"], "existing directory")
        self.reject(disk_args(image, meta) + ["--check-config"], "existing directory")
        self.reject(disk_args(directory, meta) + ["--check-config"], "stat AIO image")
        (directory / "device.img").symlink_to(image)
        self.reject(disk_args(directory, meta) + ["--check-config"], "regular aligned file")
        assert "device-mib=32 source=derived" in result.stdout and "backend=spdk-aio" in result.stdout
        assert not meta.exists()
        assert not Path(self.env["KYTE_CPU_LOCK_FILE"]).exists()

    def rtc_capacity(self):
        # Limit both processes to one owner and one shared helper. The loser must not initialize storage.
        allowed = os.sched_getaffinity(0)
        mask = set(self.cores[:2])
        first, second = self.root / "limited-a", self.root / "limited-b"
        for disk in (first, second):
            create_image(disk, 32)
        try:
            os.sched_setaffinity(0, mask)
            self.start(disk_args(first) + ["--format-spdk"], {})
            owner, = os.sched_getaffinity(self.server.pid)
            self.check_affinity(owner, mask - {owner})
            args = disk_args(second) + ["--format-spdk"]
            self.reject(args, "no free RTC CPU")
            self.reject(args + ["--rtc-smt=true"], "no free RTC CPU")
            assert not second.with_suffix(".meta").exists()
            self.server.kill()
            self.server.wait(timeout=10)
            self.start(args + [f"--cpu={owner}"], {})
            self.check_affinity(owner, mask - {owner})
            self.stop()
        finally:
            os.sched_setaffinity(0, allowed)

    def shared_node(self):
        # Race two independent processes at first boot against the same empty identity directory.
        disks = [self.root / name for name in ("shared-a", "shared-b")]
        configs = self.root / "node-config"
        processes = []
        try:
            for disk in disks:
                create_image(disk, 32)  # This first-boot race only needs disk identity.
                log = (self.root / (disk.name + ".log")).open("w")
                with log:
                    env = self.env | {"KYTE_CPU_LOCK_FILE": str(simulated_cpu_pool(self.root, disk.name))}
                    processes.append(subprocess.Popen([self.server_binary, *disk_args(disk), "--format-spdk"], env=env,
                                                      stdout=log, stderr=subprocess.STDOUT))
            deadline = time.monotonic() + 10
            owners = []
            while time.monotonic() < deadline:
                logs = [(self.root / (disk.name + ".log")).read_text() for disk in disks]
                assert all(p.poll() is None for p in processes), logs
                owners = [re.search(r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32}) ip=127\.0\.0\.1 port=(\d+)", s)
                          for s in logs]
                if all(owners):
                    break
                time.sleep(0.02)
            assert all(owners), logs
            if len(self.cores) >= 3:
                masks = [os.sched_getaffinity(p.pid) for p in processes]
                assert masks[0].isdisjoint(masks[1]) and all(len(m) == 1 for m in masks)
            a, b = owners
            assert a[1] == b[1] and a[2] != b[2] and a[3] != b[3]
            assert (configs / "chunkserver.conf").read_text() == f"node_id={a[1]}\n"
            for disk, owner in zip(disks, owners):
                assert (Path(str(disk)+".meta") / "disk.conf").read_bytes().startswith(b"KYTE-DISK-2\n" + (owner[2]+owner[1]).encode())
        finally:
            for p in processes:
                p.terminate()
            for p in processes:
                p.wait(timeout=10)
        wrong = self.root / "wrong-node"
        wrong.mkdir()
        host = wrong / "chunkserver.conf"
        host.write_text("node_id=" + ("0" if a[1][0] != "0" else "1") * 32 + "\n")
        before = (Path(str(disks[0])+".meta") / "disk.conf").read_bytes()
        self.reject(disk_args(disks[0]) + ["--node-config-dir="+str(wrong)], "disk owner mismatch")
        host.unlink()
        self.reject(disk_args(disks[0]) + ["--node-config-dir="+str(wrong)], "restore node identity")
        host.write_text("torn")
        self.reject(disk_args(disks[0]) + ["--node-config-dir="+str(wrong)], "invalid chunkserver.conf")
        assert (Path(str(disks[0])+".meta") / "disk.conf").read_bytes() == before

    def backend(self):
        data = self.root / "metadata"
        data.mkdir()
        owner, helper = self.cores[:2]
        image = create_image(self.root / "data")
        args = [*disk_args(image.parent, data), *SDK_CONTRACT_RATES, "--fiber-stack-kib=512", "--max-inflight=16",
                "--chunk-meta-checkpoint-interval-us=50000", "--chunk-meta-checkpoint-batch-records=2", "--journal-segment-records=4",
                "--metrics-node=display-only", "--metrics-interval-seconds=1", f"--cpu={owner}", f"--helper-cpus={helper}"]
        admin = self.port()
        env = {"KYTE_ADMIN_PORT": str(admin), "KYTE_MAX_CONTROL_QPS": "1000000"}
        port = self.start(args + ["--format-spdk"], env)
        identity = re.search(r"node_id=([0-9a-f]{32}) disk_id=([0-9a-f]{32})",self.log.read_text()).groups()
        assert self.admin == admin, self.log.read_text()
        assert "admin-port=" + str(admin) + " source=environment" in self.log.read_text()
        self.check_affinity(owner, {helper})
        config = self.admin_request()
        assert "max_inflight=16 " in config and "max_control_qps=1000000 " in config, config
        assert "repair_io_mib_per_second=128" in config and "repair_source_attempts=3" in config
        assert "heartbeat_interval_seconds=60" in config
        for invalid in ("device_mib=256", "admin_port=18", "repair_io_mib_per_second=0", "heartbeat_interval_seconds=0",
                        "heartbeat_interval_seconds=86401", "node_config_dir=other", "advertise_address=127.0.0.2",
                        "repair_source_attempts=9", "scrub_pages=65", "request_timeout_us=0", "repair_retry_interval_us=99"):
            self.admin_request("repair_window_pages=11&"+invalid, status=400)
            assert self.admin_request()==config
        update = ("heartbeat_interval_seconds=1&scrub_interval_us=0&scrub_pages=5&repair_window_pages=9&repair_io_mib_per_second=8&"
                  "repair_retry_interval_us=1000000&repair_source_attempts=2&chunk_meta_checkpoint_interval_us=10000&"
                  "chunk_meta_checkpoint_batch_records=32&journal_segment_records=64&request_timeout_us=3000000&"
                  "rejected_drain_timeout_us=200000&metrics_sample_every=8&metrics_timeout_ms=300")
        update += "&idle_poll_us=20"
        changed = self.admin_request(update)
        assert all(field in changed.split() for field in update.split("&"))
        self.admin_request("scrub_interval_us=10000")
        assert "max_inflight=17 " in self.admin_request("max_inflight=17")
        ceiling = int(re.search(r"max_inflight_bytes=(\d+)", config)[1])
        self.admin_request(f"max_inflight_bytes={ceiling + 1}", status=400)
        self.admin_request("max_control_qps=999999")
        time.sleep(1.05)  # Lowering QPS intentionally drains the old one-second rate window.
        subprocess.run([self.binary, "--case", "client_c", port], check=True, timeout=30, env=self.env)
        subprocess.run([self.binary, "--case", "sdk", "exercise", port], check=True, timeout=SDK_LIFECYCLE_SECONDS,
                       env=self.env | {"KYTE_TEST_RECEIPT_NODE": identity[0], "KYTE_TEST_RECEIPT_DISK": identity[1]})
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            metrics = self.admin_request(path="/metrics")
            count = dict(re.findall(r'^kytestore_chunkserver_maintenance_completed_total\{[^\n}]*task="(coordinator_heartbeat|meta_heartbeat)"\} (\d+)$',
                                    metrics, re.M))
            if len(count) == 2 and min(map(int, count.values())) >= 3:
                break
            time.sleep(.15)
        assert len(count) == 2 and min(map(int,count.values())) >= 3, count
        stats = self.admin_request(path="/stats")
        assert "memory_limit=1073741824 " in stats, stats
        time.sleep(0.1)
        self.stop()
        assert list(data.glob("chunk_meta_checkpoint.*")), list(data.iterdir())
        # CLI overrides the same environment variable during startup; live edits are volatile.
        port = self.start(args + ["--admin-port=0"], env)
        assert "admin-port=0 source=command-line" in self.log.read_text()
        defaults = self.admin_request()
        assert {"max_control_qps=1000000","repair_io_mib_per_second=128","heartbeat_interval_seconds=60"} <= set(defaults.split())
        assert "node_id=%s disk_id=%s" % identity in self.log.read_text()
        subprocess.run([self.binary, "--case", "sdk", "verify", port], check=True, timeout=30, env=self.env)
        self.stop()

    def partition_reclaim(self):
        # Each burst lands on a different hash partition. A single partition
        # could reuse the same leaked blocks and conceal the regression.
        data = self.root / "sparse-data"
        image = create_image(data, 128)
        with image.open("r+b") as f:
            os.posix_fallocate(f.fileno(), 0, image.stat().st_size)
        owners = min(3, len(self.cores) - 1)
        args = disk_args(data) + ["--partition-count=3", f"--cpus={owners+1}", "--io-depth=auto",
                                  "--memory-limit-mib=4096", "--metrics-interval-seconds=1",
                                  "--metrics-sample-every=0"]
        port = self.start([*args, "--format-spdk"], {})

        def allocated():
            return sum(f.stat().st_blocks * 512 for f in data.glob("device.img*"))

        def measure():
            raw = self.admin_request(path="/metrics")
            result = {key: float(v) for key, v in re.findall(
                r"^kytestore_chunkserver_(disk_\w+_bytes|metadata_records)(?:\{[^}]*\})? (\S+)", raw, re.M)}
            for metric, stage, value in re.findall(
                    r'^kytestore_chunkserver_io_size_bytes_(count|sum)\{[^}]*operation="append",stage="(\w+)"\} (\S+)',
                    raw, re.M):
                result[stage + "_" + metric] = float(value)
            return result

        baseline = allocated()
        assert baseline < 16 << 20, "format retained the preallocated primary image"
        for batch, key in enumerate((1100, 1201, 1300), 1):  # Partitions 1, 2 and 0 respectively.
            subprocess.run([self.cs_bench, "append", "--endpoint", f"127.0.0.1:{port}", "--first-id", str(key),
                            "--operations", "12", "--workers", "1", "--bytes", str(4 << 20)],
                           check=True, timeout=30, env=self.env)
            deadline = time.monotonic() + 18
            while f"physical_deleted chunk={key} " not in self.log.read_text():
                assert self.server.poll() is None and time.monotonic() < deadline, self.log.read_text()
                time.sleep(.05)
            # A standalone primary has no Coordinator heartbeat to refresh its usage.
            time.sleep(1.2)
            m = measure()
            # All owners contribute once even with latency sampling disabled. A large
            # payload spans multiple physical batches and carries CS page headers.
            assert m["request_count"] == batch * 12 and m["request_sum"] == batch * (48 << 20), m
            assert m["backend_write_count"] > m["request_count"] and m["backend_write_sum"] > m["request_sum"], m
            assert not m["metadata_records"] and not m["disk_physical_used_bytes"], m
            assert m["disk_free_bytes"] == m["disk_usable_bytes"], m
            assert allocated() < baseline + (4 << 20), (key, allocated(), baseline)
        self.stop()
        self.start(args, {})
        time.sleep(1.2)
        m = measure()
        assert m["request_count"] == 0 and m["backend_write_count"] == 0, m
        assert m["disk_image_allocated_bytes"] < baseline + (4 << 20), m
        assert m["disk_admission_bytes"] == m["disk_usable_bytes"] and m["disk_filesystem_available_bytes"] > 0, m
        self.stop()

    def failed_listener_cleanup(self):
        directory = self.root / "listener-failure"
        create_image(directory)
        data_port = self.port()
        with socket.socket() as held:
            held.bind(("127.0.0.1", 0))
            held.listen()
            self.reject(disk_args(directory, port=data_port) + ["--format-spdk", f"--admin-port={held.getsockname()[1]}"], "admin:")
            # The data listener and directory lock were released after partial startup.
            port = self.start(disk_args(directory, port=data_port) + ["--chunk-meta-checkpoint-interval-us=0"], {})
            assert int(port) == data_port
            self.stop()

    def run(self):
        try:
            self.preflight()
            self.shared_node()
            self.rtc_capacity()
            self.backend()
            self.partition_reclaim()
            self.failed_listener_cleanup()
        except BaseException:
            print(f"Startup evidence retained at {self.root}", file=sys.stderr)
            if hasattr(self, "log"):
                print(self.log.read_text(), file=sys.stderr)
            raise
        else:
            shutil.rmtree(self.root)
            print("PASS configuration/preflight, CPU/helper affinity, admission ceilings, C/SDK, restart and startup cleanup")
        finally:
            if self.server is not None and self.server.poll() is None:
                self.server.kill()
                self.server.wait()


StartupTest(*sys.argv[1:4]).run()
