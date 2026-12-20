"""Offline regressions for the cloud billing, provisioning and measurement boundaries."""

from contextlib import redirect_stdout
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "deploy/aliyun"))
import cloud
import gpu_mini_cluster as gpu
import report
import observe
import lifecycle
import topology as t


def plan(profile=t.MINI):
    run = "a" * 32
    return dict(profile="test", run=run, stack="kyte-lab-" + run, commit="d" * 40, settings=dict(
        region=t.REGION, zone=t.ZONE, resource_group="rg-test", image_id="image", bucket="existing-bucket"),
        budget="52", campaign_budget="100", digests={"server.tar.gz": "a", "mini_cluster_bench": "b", "observe.py": "c"},
        layout=t.layout(profile), quote={"hourly_ceiling": "65.8336", "round_ceiling": "51.38"})


class MiniClusterTest(unittest.TestCase):
    def test_memory_for_connection_growth_and_foreground_work(self):
        for profile, depth, mib in ((t.SINGLE, 32, 512), (t.MINI, 64, 768)):
            tuning = profile.tuning
            self.assertEqual((tuning.connections_per_disk, tuning.sdk_rpc_depth, tuning.sdk_memory_mib), (8, depth, mib))
            self.assertGreater(mib * 1024 - depth * (8192 + 64), 128 * 1024)

    def test_cs_envelope_uses_effective_memory_before_planning_stacks(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, groups = Path(tmp)/"proc", Path(tmp)/"groups"
            (proc/"self").mkdir(parents=True)
            (groups/"parent/cs").mkdir(parents=True)
            (proc/"meminfo").write_text("MemTotal: 67108864 kB\n")
            (proc/"self/cgroup").write_text("0::/parent/cs\n")
            (groups/"parent/cs/memory.max").write_text("max\n")
            self.assertEqual(observe.cs_memory_budget(50, proc, groups), (32512, 32768))
            (groups/"parent/memory.max").write_text(str(8 << 30))
            self.assertEqual(observe.cs_memory_budget(50, proc, groups), (3840, 4096))
            (groups/"parent/memory.max").write_text(str(256 << 20))
            with self.assertRaises(ValueError):
                observe.cs_memory_budget(50, proc, groups)
            (proc/"self/cgroup").write_text("0::/../../host.slice/agent\n")
            (groups/"memory.max").write_text(str(16 << 30))
            self.assertEqual(observe.cs_memory_budget(50, proc, groups), (7936, 8192))
            (proc/"self/cgroup").write_text("9:memory:/slice/agent\n")
            (groups/"memory/slice/agent").mkdir(parents=True)
            (groups/"memory/slice/memory.limit_in_bytes").write_text(str(10 << 30))
            self.assertEqual(observe.cs_memory_budget(80, proc, groups), (7936, 8192))

    def test_systemd_enforces_only_the_planned_cs_envelope(self):
        # Exercise the guest unit writer with a private unit directory and a no-op systemctl.
        source = (ROOT / "deploy/aliyun/guest.sh").read_text()
        writer = source[source.index("unit() {"):source.index("retry() {")]
        with tempfile.TemporaryDirectory() as tmp:
            writer = writer.replace("/etc/systemd/system", tmp)
            subprocess.run(["bash", "-eu", "-c", writer + """
pkg=/example
systemctl() { :; }
unit cs root /mnt/test 4096 /example/cs-start
unit coordinator test /example 0 /example/bin/coordinator serve
"""], check=True)
            self.assertIn("MemoryMax=4096M\n", (Path(tmp)/"kyte-lab-cs.service").read_text())
            coordinator = (Path(tmp)/"kyte-lab-coordinator.service").read_text()
            self.assertNotIn("MemoryMax=", coordinator)
            self.assertIn("ExecStart=/example/bin/coordinator serve", coordinator)

    def test_two_pinned_profiles_share_the_read_workload(self):
        cmd = [sys.executable, str(ROOT / "deploy/aliyun/lab.py"), "bench", "--describe"]
        for profile, expected_hosts, lanes, workers, streams, completion in (
                (t.MINI, 13, 32, 2, 8, "eventfd"), (t.SINGLE, 1, 16, 2, 8, "eventfd")):
            output = subprocess.check_output([*cmd, "--mode", profile.mode], text=True)
            self.assertIn(profile.storage.sku, output)
            self.assertIn(f"{lanes} concurrent application lanes across {profile.sdks} SDK(s)", output)
            self.assertIn(f"{workers} I/O workers, {streams} connections per disk. Per CS: SPDK AIO {completion}, depth auto", output)
            self.assertEqual(sum(r.count for r in profile.roles), expected_hosts)
            self.assertEqual([(p.io_bytes, p.seconds) for p in profile.phases[1:]], [(4096, 120), (32768, 120)])
            self.assertEqual(profile.phases[0].io_bytes, 524288)
            self.assertLess(profile.image_gib, profile.storage.local_nvme_gib)
        self.assertIn("EC_UAW 4+2", subprocess.check_output(cmd, text=True))
        self.assertNotEqual(subprocess.run([*cmd, "--mode", "large-cluster"], capture_output=True).returncode, 0)
        self.assertEqual((t.SINGLE.sdks, t.SINGLE.replica_count, t.SINGLE.network), (1, 1, False))

    def test_tcp_starts_after_waiting_for_the_shared_clock(self):
        # A peer has an idle receive timeout. The original sender connected before a 45 s barrier, then
        # wrote to an already-closed socket. A fake clock advances only at the barrier and on an actual send.
        import threading
        now = threading.local()
        def wait(epoch):
            now.t = epoch
        class Socket:
            def __enter__(self): return self
            def __exit__(self, *_): pass
            def sendall(self, _): now.t += 1
        def connect(*_):
            self.assertEqual(getattr(now, "t", 0), 100)
            return Socket()
        with patch.object(observe, "until", wait), patch.object(observe.socket, "create_connection", connect), \
                patch.object(observe.time, "time", lambda: now.t):
            self.assertEqual(observe.send(100, 2, ["loopback"]), 4 * 2 * len(observe.BLOCK))

    def test_large_image_format_can_register_after_small_disk_deadline(self):
        # Run the actual guest ready command. Advance its 2 s polling clock without making the suite wait.
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            readiness = folder / "guest.sh"
            source = (ROOT / "deploy/aliyun/guest.sh").read_text().replace('work="/var/lib/kyte-lab-$run"',
                                                                         'work="$TEST_RUN_DIR"')
            readiness.write_text(source)
            targets = [f"172.27.1.{i}" for i in range(10,18)]
            good = ["ms=172.27.1.3:9800", *(f"disk=d{i} node=n{i} cs={ip}:19000 placement=1"
                                            for i, ip in enumerate(targets))]
            (folder / "registered").write_text("\n".join(good)+"\n")
            tools = {"sleep":"n=$(cat ticks); echo $((n+1)) >ticks",
                     "admin_tool":'if [ "$(cat ticks)" -ge 305 ]; then cat registered; fi'}
            (folder / "ticks").write_text("0")
            for name, command in tools.items():
                mock = folder / name
                mock.write_text("#!/bin/sh\n"+command+"\n")
                mock.chmod(0o755)
            env = dict(os.environ, PATH=tmp+":"+os.environ["PATH"], TEST_RUN_DIR=tmp)
            subprocess.run(["bash",readiness,"ready","a"*32,"172.27.1.3:9700","900",*targets],check=True,env=env,timeout=15)
            self.assertEqual((folder / "ticks").read_text().strip(), "305")

    def test_slow_format_cannot_consume_the_paid_measurement_window(self):
        p = plan(t.SINGLE)
        c = Mock()
        with tempfile.TemporaryDirectory() as tmp, patch.object(lifecycle.time, "time", return_value=1000):
            with self.assertRaisesRegex(cloud.CloudError, "insufficient resource lifetime"):
                lifecycle.measure(c, p, Path(tmp), {"single1": {"ip": "127.0.0.1"}}, 1570, {"phases": {}})
            c.guest.assert_not_called()
            c.guest.side_effect = RuntimeError("stop after checking the deadline")
            with self.assertRaisesRegex(RuntimeError, "checking the deadline"):
                lifecycle.measure(c, p, Path(tmp), {"single1": {"ip": "127.0.0.1"}}, 3000, {"phases": {}})
            self.assertEqual(c.guest.call_args.kwargs["seconds"], 1400)
            self.assertEqual(c.guest.call_args.args[3], 1395)

    def test_rtc_thread_rename_preserves_service_rss(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            program = proc / "kytestore_chunkserver"
            program.touch()
            pid = proc / "123"
            pid.mkdir()
            (pid / "exe").symlink_to(program)
            (pid / "comm").write_text("owner-thread")
            (pid / "statm").write_text("90 13 0 0")
            self.assertEqual(observe.processes(proc)[0], {program.name: 13 * os.sysconf("SC_PAGE_SIZE")})
            fields = ["0"] * 37
            fields[11], fields[12], fields[19], fields[36] = "32", "44", "9999", "3"
            (pid / "task/123").mkdir(parents=True)
            (pid / "task/123/stat").write_text("123 (kyte-owner) " + " ".join(fields))
            self.assertEqual(observe.processes(proc)[1], ("123", 9999, 3, 76))
            program.unlink()
            self.assertEqual(observe.processes(proc)[0], {})

    def test_concurrency_sweep_preserves_the_fixed_topology(self):
        cmd = [sys.executable, ROOT / "deploy/aliyun/lab.py", "bench", "--describe", "--lanes-per-client"]
        output = subprocess.check_output([*cmd, "24", "--sdk-workers", "4", "--connections-per-disk", "3",
                                          "--aio-completion", "eventfd", "--io-depth", "64"], text=True)
        self.assertIn("24 concurrent application lanes across 4 SDK", output)
        self.assertIn("4 I/O workers, 3 connections per disk. Per CS: SPDK AIO eventfd, depth 64", output)
        self.assertIn(t.CS.sku, output)
        self.assertNotEqual(subprocess.run([*cmd, "3"], capture_output=True).returncode, 0)
        self.assertNotEqual(subprocess.run([*cmd, "16", "--connections-per-disk", "-1"], capture_output=True).returncode, 0)

    def test_owner_load_distinguishes_irq_work_and_a_service_restart(self):
        first = dict(owner=("41", 500, 0, 300), cores=[(1010, 200, 20)])
        last = dict(owner=("41", 500, 0, 360), cores=[(1110, 295, 50)])
        self.assertEqual(observe.owner_load(first, last, 1, 100),
                         dict(core=0, thread_pct=60.0, core_busy_pct=95.0, softirq_pct=30.0))
        for identity in (("41", 501, 0, 10), ("41", 500, 1, 361), None):
            self.assertIsNone(observe.owner_load(first, dict(last, owner=identity), 1, 100))

    def test_baseline_image_is_pinned_before_any_allocation(self):
        c = cloud.Cloud(plan())
        def lookup(service, operation, **params):
            if service == "sts":
                return {"AccountId": "test"}
            if operation == "DescribeAvailableResource":
                if not stock:
                    return {"AvailableZones": {}}
                items = [{"Value": params["InstanceType"], "Status": "Available"}]
                return {"AvailableZones": {"AvailableZone": [{"ZoneId": t.ZONE, "AvailableResources": {
                    "AvailableResource": [{"SupportedResources": {"SupportedResource": items}}]}}]}}
            self.assertEqual((service, operation, params["ImageId"]), ("ecs", "DescribeImages", t.IMAGE_ID))
            return {"Images": {"Image": [{"ImageId": image} for image in available]}}
        c.api = Mock(side_effect=lookup)
        stock = True
        available = ["newer-image"]
        with self.assertRaisesRegex(cloud.CloudError, "benchmark image"):
            c.discover()
        available.append(t.IMAGE_ID)
        c.discover()
        self.assertEqual(c.s["image_id"], t.IMAGE_ID)
        stock = False
        with self.assertRaisesRegex(cloud.CloudError, "unavailable"):
            c.discover()
        self.assertEqual(t.selected_zone(t.SINGLE, c.s), "cn-hangzhou-j")
        self.assertEqual(t.selected_zone(t.MINI, c.s), t.ZONE)
        self.assertEqual(t.selected_zone(t.SINGLE, c.s, "cn-hangzhou-k"), "cn-hangzhou-k")
        self.assertEqual(t.selected_zone(t.SINGLE, dict(region="cn-beijing", zone="cn-beijing-a")), "cn-beijing-a")

    def test_stage_means_use_counter_deltas_with_the_physical_operation_labels(self):
        def exposition(read_samples, read_seconds):
            prefix = "kytestore_chunkserver_stage_duration_seconds_"
            return "\n".join([
                f'{prefix}sum{{operation="read",stage="backend_io"}} {read_seconds}',
                f'{prefix}count{{stage="backend_io",operation="read"}} {read_samples}',
                f'{prefix}count{{stage="receive",operation="append"}} 1000',
                f'{prefix}sum{{stage="receive",operation="append"}} 30',
                f'{prefix}bucket{{stage="backend_io",operation="read",le="1"}} 20'])
        start = observe.stage_counters(exposition(10, 0.01), "read")
        end = observe.stage_counters(exposition(15, 0.012), "read")
        self.assertEqual(observe.stage_means(start, end), {"backend_io": {"samples": 5, "mean_us": 400.0}})
        self.assertEqual(observe.stage_means(end, start), {})
        self.assertEqual(observe.stage_means(start, start), {})
        self.assertEqual(observe.stage_means({}, end), {})

    def test_clean_server_bundle_is_selected_after_build(self):
        import artifacts
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            commit = "a" * 40
            server = output / "release/server"
            sdk = output / "release/sdk"
            server.mkdir(parents=True)
            sdk.mkdir()
            archive = server / "kytestore-server-rel-v2.0.2-x86_64-libcxx.tar.gz"
            archive.touch()
            (sdk / archive.name.replace("server", "sdk")).touch()
            manifest = server / "manifest.json"
            manifest.write_text(json.dumps(dict(git_commit=commit, working_tree_changes_sha256=None)))
            self.assertEqual(artifacts.local_release(commit, output), archive)
            self.assertIsNone(artifacts.local_release("b" * 40, output))
            manifest.write_text(json.dumps(dict(git_commit=commit, working_tree_changes_sha256="dirty")))
            self.assertIsNone(artifacts.local_release(commit, output))

    def test_only_complete_benchmarks_get_a_public_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            destination = Path(tmp) / "reports"
            for partial in ({"status": "failed"}, {"status": "complete", "network_error": "unavailable"}):
                self.assertIsNone(report.write(destination, plan(), partial))
            self.assertFalse(destination.exists())

    @staticmethod
    def sample_result(profile):
        rows = {}
        for phase in profile.phases:
            row = dict(epoch=1000+phase.start, seconds=phase.seconds, phase=phase.operation, io_bytes=phase.io_bytes,
                       ops=2, bins_us=[2]+[0]*31, interval_ops=[2]+[0]*29, errors=0, late=0)
            rows[phase.name] = {h: dict(row) for h in t.labels(profile.load)}
        counts = dict(rx=0, tx=1e9, read_bytes=2**30, write_bytes=0, reads=1000, writes=0,
                      io_busy_pct=10, avg_queue=1, cpu_busy_pct=25)
        telemetry = {h: {phase: dict(counts) for phase in rows} for role in profile.roles for h in t.labels(role)}
        telemetry[t.labels(profile.storage)[0]]["append"]["stages"] = {"backend_io": {"mean_us": 42.5, "samples": 10}}
        receipt = dict(status="complete", started="2026-12-04T17:37:53Z", phases=rows, telemetry=telemetry,
                       workload=t.layout(profile), environment={"zone": t.ZONE, "image": t.IMAGE_ID})
        if profile.network:
            receipt["network"] = {h: {"epoch": 1000+t.NET_START, "seconds": t.NET_END-t.NET_START, "bytes": 1e9}
                                  for h in t.labels(profile.load)}
        return receipt

    def test_report_counts_actual_io_bytes_and_physical_hosts(self):
        for profile in (t.MINI, t.SINGLE):
            result = self.sample_result(profile)
            with tempfile.TemporaryDirectory() as tmp:
                path = report.write(tmp, plan(profile), result)
                self.assertEqual(path.name, "2026-12-05-013753-CST.md")
                body = path.read_text()
                self.assertIn(f"{profile.tuning.sdk_workers} I/O workers per SDK, "
                              f"{profile.tuning.connections_per_disk or 'automatic'} connections per SDK/disk", body)
                self.assertIn(f"SPDK AIO {profile.tuning.aio_completion}, depth auto", body)
                self.assertIn("| Random PRead | 4 | 120 |", body)
                self.assertIn("| Random PRead | 32 | 120 |", body)
                self.assertIn("| SPDK submit to completion | 42.50 | — | — |", body)
                if profile.network:
                    self.assertIn("4 client host(s) × 4 SDK(s)", body)
                    self.assertIn("| 0.00 / 32.00 | 0.00 / 64.00 | 8.00 / 0.00 | 8.00 / 0.00 |", body)
                else:
                    self.assertIn("| Coordinator + MS + PG + CS + SDK | 1 ×", body)
                    self.assertIn("| — | — | 1.00 / 0.00 |", body)
                    gib_s = 2 * 524288 / 2**30 / profile.phases[0].seconds
                    self.assertIn(f"| {4/gib_s:.2f} |", body)  # 25% * 16 vCPU counted once.
                clients = t.labels(profile.load)
                rows = result["phases"]
                for phase in profile.phases:
                    self.assertEqual(report.summary(rows[phase.name], clients, phase)["gib_s"],
                                     2*len(clients)*phase.io_bytes/2**30/phase.seconds)
                rows["pread_4k"][clients[0]]["errors"] = 1
                with self.assertRaisesRegex(ValueError, "failed or zero"):
                    report.write(tmp, plan(profile), result)

    def test_single_deploys_and_releases_one_host_with_all_roles(self):
        p = plan(t.SINGLE)
        p["layout"]["tuning"].update(io_depth=64, aio_completion="poll")
        c = Mock()
        c.quote.return_value = p["quote"]
        c.launch.side_effect = [[], ["i-single"]]
        c.inventory.return_value = {"single1": {"ip": "172.27.1.5"}}
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()), patch.object(lifecycle, "measure") as measure:
            lifecycle.execute(p, Path(tmp), Path(tmp)/"ledger", c)
        self.assertEqual([(r.args[0], r.args[-1]) for r in c.launch.call_args_list], [(t.SOLO, True), (t.SOLO, False)])
        self.assertEqual([r.args[1] for r in c.guest.call_args_list], ["install", "control", "storage"])
        self.assertEqual(c.guest.call_args.args[-5:], ("local-nvme-894", 768, 64, "poll", 50))
        measure.assert_called_once()
        c.release.assert_called_once()

    def test_measure_runs_both_reads_on_the_selected_hosts_and_checks_receipts(self):
        for profile in (t.SINGLE, t.MINI):
            p = plan(profile)
            p["layout"]["tuning"].update(sdk_workers=3, connections_per_disk=1)
            c = Mock()
            hosts = {h: {"ip": h} for role in profile.roles for h in t.labels(role)}
            def guest(host, stage, *args, **kwargs):
                if stage in ("net", "sample-result"):
                    return "{}"
                if stage not in ("append", "pread"):
                    return ""
                _, prefix, epoch, seconds, lanes, sdks, size, protection, limit, workers, streams, rpc_depth, memory_mib = args
                self.assertEqual((lanes, sdks, protection), (profile.tuning.lanes_per_client, profile.sdks, profile.protection))
                self.assertEqual((limit, workers, streams), (0, 3, 1))
                self.assertEqual((rpc_depth, memory_mib), (profile.tuning.sdk_rpc_depth, profile.tuning.sdk_memory_mib))
                clients = t.labels(profile.load)
                owner = host["ip"] if stage == "append" else clients[(clients.index(host["ip"])+1)%len(clients)]
                self.assertEqual(prefix, p["run"]+"-"+owner)
                return json.dumps(dict(epoch=epoch, seconds=seconds, phase=stage, io_bytes=size, first_error=0,
                                       ops=1, errors=0, late=1, published_blocks=2, bins_us=[1]+[0]*31,
                                       interval_ops=[1]+[0]*29))
            c.guest.side_effect = guest
            out = {"phases": {}}
            with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()), patch.object(lifecycle.time, "sleep"):
                lifecycle.measure(c, p, Path(tmp), hosts, 2**40, out)
            self.assertEqual(set(out["phases"]), {phase.name for phase in profile.phases})
            self.assertEqual("network" in out, profile.network)
            observers = {call.args[0]["ip"]: call.args[4:] for call in c.guest.call_args_list if call.args[1] == "observe"}
            self.assertEqual(set(observers), set(hosts))
            storage = t.labels(profile.storage)
            for name, endpoint in observers.items():
                self.assertEqual(endpoint, ("127.0.0.1",) if name in (storage[0], storage[-1]) else ())

    def test_stage_observer_waits_for_the_first_published_histogram(self):
        # The exporter refreshes its cache every 30 seconds. Zero-sample series are absent from a healthy scrape.
        now = [100.]
        def wait(epoch):
            now[0] = max(now[0], epoch)
        owner = ("123", 10, 0, 5)
        def counters():
            return dict(owner=owner, cores=[(int(now[0]), 1, 0)], cpu=1, busy=0, rx=0, tx=0,
                        reads=0, writes=0, read_bytes=0, write_bytes=0, io_ms=0, weighted_ms=0,
                        rss={}, available=4096)
        def scrape(address, operation):
            self.assertEqual((address, operation), ("127.0.0.1", "read"))
            if now[0] < 130:
                return {}
            count = 35 if now[0] >= 195 else 10
            return {"backend_io": {"count": count, "sum": count * .0004}}
        with tempfile.TemporaryDirectory() as tmp, patch.object(observe, "until", wait), \
                patch.object(observe.time, "time", lambda: now[0]), patch.object(observe.time, "monotonic", lambda: now[0]), \
                patch.object(observe, "counters", counters), patch.object(observe, "scrape_stages", scrape):
            previous = Path.cwd()
            # sample() writes its receipt in the guest working directory.
            os.chdir(tmp)
            try:
                observe.sample(100, {"pread_4k": (0, 120)}, "127.0.0.1")
                measured = json.loads((Path(tmp) / "telemetry.json").read_text())
            finally:
                os.chdir(previous)
        self.assertEqual(measured["pread_4k"]["stages"]["backend_io"], {"samples": 25, "mean_us": 400.})

    def test_report_marks_unavailable_stage_measurements(self):
        result = self.sample_result(t.SINGLE)
        result["telemetry"]["single1"]["append"].pop("stages")
        self.assertIn("No CS stage samples were available", "\n".join(report.stage_table(result["telemetry"], t.SINGLE)))

    def test_discounted_quote_includes_boot_and_bid_cap(self):
        c = cloud.Cloud(plan())
        def price(service, operation, **params):
            sku = params.get("InstanceType")
            amount = {None: ".084", t.CS.sku: "4.3142", t.CONTROL.sku: ".9212", t.CLIENT.sku: "7.4442"}[sku]
            return {"PriceInfo": {"Price": dict(Currency="CNY", TradePrice=amount, OriginalPrice="99")}}
        c.api = Mock(side_effect=price)
        quote = c.quote(52)
        self.assertEqual(quote["hourly"], "65.2116")
        self.assertEqual(quote["round_ceiling"], "51.38")
        with self.assertRaises(ValueError):
            c.quote(51)
        for value in ("NaN", "Infinity", "-1"):
            with self.assertRaises(ValueError):
                t.money(value)

    def test_cloud_command_retries_do_not_replay_another_read_window(self):
        c = cloud.Cloud(plan(t.SINGLE))
        calls = {}
        def api(_, op, **params):
            if op == "RunCommand":
                token, body = params["ClientToken"], params["CommandContent"]
                if token in calls and calls[token] != body:
                    raise cloud.CloudError("IdempotentParameterMismatch")
                calls[token] = body
                return {"InvokeId": token}
            return {"Invocation": {"InvocationResults": {"InvocationResult": [
                {"InvocationStatus": "Success", "ExitCode": 0, "Output": ""}]}}}
        c.api = api
        for phase in (t.SINGLE.phases[1], t.SINGLE.phases[1], t.SINGLE.phases[2]):
            c.guest({"id": "test"}, "pread", "coordinator", "prefix", phase.start, phase.seconds, 16, 1,
                    phase.io_bytes, "replica1")
        self.assertEqual(len(calls), 2)

    def test_quantity_dryrun_and_real_all_or_nothing(self):
        c = cloud.Cloud(plan())
        network = dict(Subnet="v", Group="g")
        c.api = Mock(side_effect=cloud.CloudError("ErrorCode: DryRunOperation"))
        c.launch(t.CS, network, 6000, True)
        self.assertEqual(c.api.call_args.kwargs["Amount"], 1)
        c.api = Mock(return_value={"InstanceIdSets": {"InstanceIdSet": list(map(str, range(8)))}})
        c.launch(t.CS, network, 6000, False)
        req = c.api.call_args.kwargs
        self.assertEqual((req["Amount"], req["MinAmount"], req["AutoReleaseTime"]), (8, 8, t.stamp(6000)))
        self.assertEqual(req["InternetMaxBandwidthOut"], 0)
        self.assertFalse(any(key.startswith("DataDisk") for key in req))
        c.api = Mock(side_effect=cloud.CloudError("InsufficientStock"))
        with self.assertRaisesRegex(cloud.CloudError, "InsufficientStock"):
            c.launch(t.CLIENT, network, 6000, True)

    def test_release_guard_across_a_billing_hour(self):
        for start in range(0,3600):
            end = t.release_deadline(start)
            hourly_minimum = max(0,120 - end%3600) if end//3600 != start//3600 and end%3600 else 0
            self.assertLessEqual(end-start+hourly_minimum, t.WALL_MINUTES*60)
            self.assertGreater(end-start, 40*60)

    def test_nvme_is_required_before_the_guest_formats_anything(self):
        boot = dict(Type="system", Category="cloud_essd", Size=40, PerformanceLevel="PL1",
                    DeleteWithInstance=True, DiskId="boot")
        nvme = dict(Type="data", Category="local_ssd_pro", Size=1788)
        self.assertEqual(cloud.Cloud.check_disks(t.CS, [boot,nvme]), "boot")
        with self.assertRaises(cloud.CloudError):
            cloud.Cloud.check_disks(t.CS, [boot])
        with self.assertRaises(cloud.CloudError):
            cloud.Cloud.check_disks(t.CS, [boot,dict(nvme,Category="cloud_essd")])
        with self.assertRaises(cloud.CloudError):
            cloud.Cloud.check_disks(t.CLIENT, [boot,nvme])

    def test_guest_finds_the_nvme_when_linux_swaps_device_order(self):
        # Exercise only discovery. Never invoke a filesystem or partitioning command in this test.
        source = (ROOT / "deploy/aliyun/guest.sh").read_text()
        function = source[source.index("local_nvme_device()"):source.index("mount_test_disk()")]
        gib = 2**30
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            for name,body in {"findmnt":'echo 259:3',
                              "lsblk":'case "$1" in -snrpo) echo "$ROOT_DEVICE";; -dnbrpo) cat "$DEVICE_LIST";; *) exit 2;; esac'}.items():
                path = folder / name
                path.write_text("#!/bin/sh\n"+body+"\n")
                path.chmod(0o755)
            for boot,data in (("/dev/nvme0n1","/dev/nvme1n1"),("/dev/nvme1n1","/dev/nvme0n1")):
                devices = folder / "disks"
                env = dict(os.environ,PATH=tmp+":"+os.environ["PATH"],ROOT_DEVICE=boot,DEVICE_LIST=str(devices))
                devices.write_text(f"{boot} disk {40*gib}\n{data} disk {1788*gib}\n")
                cmd = ["bash","-c",function + "\nlocal_nvme_device 1788"]
                self.assertEqual(subprocess.check_output(cmd,env=env,text=True).strip(),data)
                with devices.open("a") as out:
                    out.write(f"/dev/nvme2n1 disk {1788*gib}\n")
                self.assertNotEqual(subprocess.run(cmd,env=env,capture_output=True).returncode,0)

    def test_deleted_ros_tombstone_and_foreign_stack(self):
        p = plan()
        p["stack_id"] = "same"
        c = cloud.Cloud(p)
        row = dict(StackId="same", StackName=p["stack"], Status="DELETE_COMPLETE")
        c.api = Mock(return_value=row)
        self.assertIsNone(c.net())
        row["StackName"] = "somebody-else"
        with self.assertRaises(cloud.CloudError):
            c.net()

    def test_private_bucket_creation(self):
        c = cloud.Cloud(plan())
        xml = ("<BucketInfo><Bucket><Name>existing-bucket</Name><Location>oss-cn-hangzhou</Location>"
               "<AccessControlList><Grant>private</Grant></AccessControlList></Bucket></BucketInfo>")
        c.command = Mock(side_effect=[cloud.CloudError("NoSuchBucket"), "", xml])
        c.bucket()
        create = c.command.call_args_list[1].args[0]
        self.assertIn("--create-bucket-configuration", create)
        self.assertNotIn("--storage-class", create)
        c.command = Mock(return_value=xml.replace("private", "public-read"))
        with self.assertRaises(cloud.CloudError):
            c.bucket()

    def test_failed_second_role_releases_first_and_archives(self):
        p = plan()
        c = Mock()
        c.quote.return_value = p["quote"]
        c.launch.side_effect = [[], [], [], ["first"], cloud.CloudError("quota")]
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            folder = Path(tmp)
            with self.assertRaisesRegex(cloud.CloudError, "quota"):
                lifecycle.execute(p, folder, folder / "budget.json", c)
            c.release.assert_called_once()
            result = lifecycle.load(folder / "result.json")
            self.assertEqual(result["status"], "failed")
            self.assertTrue(result["release_verified"])
            self.assertEqual(c.upload.call_args.args[1], "result.json")
            self.assertLessEqual(t.money(lifecycle.load(folder / "budget.json")[p["run"]]), t.money("51.38"))

    def test_budget_blocks_retry_until_verified_settlement(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "budget.json"
            lifecycle.reserve(path, "first", "51.38", "100")
            with self.assertRaisesRegex(ValueError, "exhausted"):
                lifecycle.reserve(path, "second", "51.38", "100")
            lifecycle.reserve(path, "first", "7.38", "100", settle=True)
            lifecycle.reserve(path, "second", "51.38", "100")
            self.assertEqual(sum(map(Decimal, lifecycle.load(path).values())), Decimal("58.76"))

    def test_cross_client_eofs_include_late_acks_and_detect_a_missing_blob(self):
        writers = {"a": {"ops": 43, "late": 1, "errors": 0}, "b": {"ops": 40, "late": 2, "errors": 0}}
        reads = {"a": {"published_blocks": 42, "errors": 0}, "b": {"published_blocks": 44, "errors": 0}}
        lifecycle.check_published(writers, reads, ["a", "b"])
        reads["b"]["published_blocks"] -= 1
        with self.assertRaisesRegex(cloud.CloudError, "acknowledged appends"):
            lifecycle.check_published(writers, reads, ["a", "b"])

    def test_invalid_receipt_cannot_pass(self):
        r = dict(ops=4, bins_us=[4] + [0]*31, interval_ops=[4] + [0]*29)
        self.assertEqual(lifecycle.receipt(json.dumps(r)), r)
        r["ops"] = 5
        with self.assertRaises(ValueError):
            lifecycle.receipt(json.dumps(r))

    def test_report_rejects_a_different_size_or_clock(self):
        profile = t.MINI
        phase = profile.phases[1]
        rows = self.sample_result(profile)["phases"][phase.name]
        clients = t.labels(profile.load)
        rows["client1"]["io_bytes"] = 524288
        with self.assertRaises(ValueError):
            report.summary(rows, clients, phase)
        rows["client1"].update(epoch=0, io_bytes=phase.io_bytes)
        with self.assertRaises(ValueError):
            report.summary(rows, clients, phase)

    def test_regressions_compare_like_environments(self):
        baseline = self.sample_result(t.MINI)
        self.assertIn("+0.00%", report.compare(baseline, baseline))
        changed = dict(baseline["workload"], tuning=dict(baseline["workload"]["tuning"], io_depth=64))
        for invalid in (dict(baseline, status="failed"), dict(baseline, environment={"zone": "elsewhere"}),
                        dict(baseline, workload=changed), self.sample_result(t.SINGLE)):
            with self.assertRaises(ValueError):
                report.compare(baseline, invalid)


class GpuMiniClusterTest(unittest.TestCase):
    def setUp(self):
        self.template = json.loads(gpu.TEMPLATE.read_text())
        self.zone = self.template["Parameters"]["ZoneId"]["Default"]
        self.image = self.template["Parameters"]["ImageId"]["Default"]
        self.storage = self.template["Resources"]["StorageNodes"]["Properties"]
        self.metadata = self.template["Resources"]["MetadataNode"]["Properties"]
        self.api = cloud.AliyunApi(dict(region="cn-hangzhou", zone=self.zone), "test")

    def test_describe_works_offline_and_matches_the_private_template(self):
        with tempfile.TemporaryDirectory() as tmp:
            cmd = [sys.executable, str(ROOT / "deploy/aliyun/lab.py"), "gpu-mini-cluster",
                   "--settings", str(Path(tmp) / "missing.json")]
            output = subprocess.check_output([*cmd, "--describe"], text=True)
            self.assertIn("StorageNodes | 3 x ecs.gn8is.4xlarge", output)
            self.assertIn("MetadataNode | 1 x ecs.gn8is.4xlarge", output)
            self.assertIn("1024 GiB elastic_ephemeral_disk_premium", output)
            self.assertIn("2 replicas per cache Blob", output)
            result = subprocess.run([*cmd, "--preview"], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("init", result.stderr)
        for group in (self.storage, self.metadata):
            self.assertFalse(group["AllocatePublicIP"])
            self.assertEqual(group["InternetMaxBandwidthOut"], 0)
            self.assertEqual(group["AutoReleaseTime"], {"Ref": "AutoReleaseTime"})
        self.assertNotIn("Default", self.template["Parameters"]["AutoReleaseTime"])

    def test_stack_exports_all_clients_and_the_three_storage_hosts(self):
        outputs = self.template["Outputs"]
        for attr in ("InstanceIds", "PrivateIps"):
            expected = [{"Fn::Select": [i, {"Fn::GetAtt": [role, attr]}]}
                        for role, group in (("StorageNodes", self.storage), ("MetadataNode", self.metadata))
                        for i in range(group["MaxAmount"])]
            self.assertEqual(outputs[attr]["Value"], expected)
        self.assertEqual(outputs["StoragePrivateIps"]["Value"], {"Fn::GetAtt": ["StorageNodes", "PrivateIps"]})
        metadata_ip = {"Fn::Select": [0, {"Fn::GetAtt": ["MetadataNode", "PrivateIps"]}]}
        self.assertEqual(outputs["MetadataPrivateIp"]["Value"], metadata_ip)
        self.assertEqual(outputs["CoordinatorEndpoint"]["Value"], {"Fn::Join": [":", [metadata_ip, "9700"]]})
        self.assertEqual(outputs["CacheReplicaCount"]["Value"], 2)
        self.assertEqual(self.metadata.get("DiskMappings", []), [])

    def test_preview_prices_only_storage_data_disks_and_rejects_unavailable_resources(self):
        sku = self.storage["InstanceType"]
        disk = self.storage["DiskMappings"][0]
        categories = dict(InstanceType=sku, SystemDisk=self.storage["SystemDiskCategory"], DataDisk=disk["Category"])
        rejected = None
        billed = []
        def lookup(service, operation, **params):
            self.assertEqual(service, "ecs")
            if operation == "DescribeImages":
                self.assertEqual((params["ImageId"], params["InstanceType"]), (self.image, sku))
                return {"Images": {"Image": [{"ImageId": self.image}]}}
            self.assertEqual(params["ZoneId"], self.zone)
            if operation == "DescribeAvailableResource":
                resource = params["DestinationResource"]
                self.assertEqual((params["InstanceType"], params["InstanceChargeType"]), (sku, "PostPaid"))
                zones = []
                for zone in (self.zone, "another-zone"):
                    status = "SoldOut" if zone == self.zone and resource == rejected else "Available"
                    row = {"Value": categories[resource], "Status": status}
                    zones.append({"ZoneId": zone, "AvailableResources": {"AvailableResource": [
                        {"SupportedResources": {"SupportedResource": [row]}}]}})
                return {"AvailableZones": {"AvailableZone": zones}}
            self.assertEqual(operation, "DescribePrice")
            self.assertIsNone(rejected)
            self.assertEqual((params["PriceUnit"], params["Period"], params["SpotStrategy"]), ("Hour", 1, "NoSpot"))
            self.assertEqual((params["SystemDisk.Size"], params["SystemDisk.PerformanceLevel"]), (128, "PL1"))
            has_data_disk = any(key.startswith("DataDisk.") for key in params)
            if has_data_disk:
                self.assertEqual((params["DataDisk.1.Category"], params["DataDisk.1.Size"]), (disk["Category"], "1024"))
            billed.append((params["Amount"], has_data_disk))
            price = {(1, True): "17.83208", (3, True): "53.496243", (1, False): "16.125414"}[billed[-1]]
            return {"PriceInfo": {"Price": {"Currency": "CNY", "TradePrice": price}}}
        self.api.api = Mock(side_effect=lookup)
        with tempfile.TemporaryDirectory() as tmp:
            settings = Path(tmp) / "lab.json"
            settings.write_text(json.dumps(dict(region="cn-hangzhou", zone=self.zone, profile="test")))
            args = SimpleNamespace(settings=settings, zone=None, image_id=None, preview=True)
            with patch.object(gpu, "AliyunApi", return_value=self.api), redirect_stdout(io.StringIO()) as output:
                gpu.show(args)
            self.assertIn("CNY 69.621657/hour for the cluster", output.getvalue())
            self.assertCountEqual(billed, [(1, True), (3, True), (1, False)])
        for rejected in categories:
            with self.subTest(rejected=rejected), self.assertRaisesRegex(cloud.CloudError, "unavailable"):
                gpu.quote(self.api, self.storage, self.image)


def load_tests(loader, tests, pattern):
    import aliyun_cluster_test
    import aliyun_dev_profile_test
    tests.addTests(loader.loadTestsFromModule(aliyun_cluster_test))
    tests.addTests(loader.loadTestsFromModule(aliyun_dev_profile_test))
    return tests


if __name__ == "__main__":
    unittest.main()
