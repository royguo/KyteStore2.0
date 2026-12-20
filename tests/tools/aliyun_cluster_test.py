"""Offline admission, deployment, failure and billing tests for the FDB lab presets."""

import base64
from contextlib import redirect_stdout
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

LAB = Path(__file__).resolve().parents[2] / "deploy/aliyun"
sys.path.insert(0, str(LAB))
import cloud
import cluster_guest as guest
import dev_cloud
import lifecycle
import observe
import report
import topology as t


def plan(profile):
    run = "a" * 32
    return dict(run=run, stack="kyte-lab-" + run, profile="test", commit="b"*40, layout=t.layout(profile),
                settings=dict(region=t.REGION, zone=t.ZONE, resource_group="rg-test", image_id=t.IMAGE_ID),
                digests={k: "c"*64 for k in ("server.tar.gz", "mini_cluster_bench", "observe.py", "cluster.tar.gz")},
                budget="530", campaign_budget="1060", quote=dict(round_ceiling="473.86", hourly_ceiling="629.1465"))


def hosts(profile):
    names = [n for r in profile.roles for n in t.labels(r)]
    return {n: dict(ip=f"172.27.1.{i}", id=n) for i, n in enumerate(names, 1)}


class ClusterTest(unittest.TestCase):
    def test_distinct_hosts_and_client_scaling(self):
        for profile, count, disks in ((t.STANDARD, 9, 16), (t.FULL, 16, 36), (t.select(t.FULL.mode, 9), 21, 36)):
            self.assertEqual(t.from_layout(t.layout(profile)), profile)
            self.assertEqual(len(hosts(profile)), count)
            self.assertEqual(len(profile.storage_hosts) * profile.storage.nvme_count, disks)
            self.assertEqual(profile.phases[-1].io_bytes, 512 << 10)
            clients = t.labels(profile.load)
            targets = [t.calibration_targets(profile.storage_hosts, clients, name) for name in clients]
            self.assertTrue(all(targets))
            self.assertCountEqual(sum(targets, []), profile.storage_hosts)
            self.assertEqual(len(set(t.labels(profile.control)) & set(profile.storage_hosts)), 3)
        for mode, clients in ((t.STANDARD.mode, 1), (t.STANDARD.mode, 5), (t.FULL.mode, 10), (t.MINI.mode, 4)):
            with self.assertRaises(ValueError):
                t.select(mode, clients)
        with self.assertRaisesRegex(ValueError, "independent"):
            t.select(t.STANDARD.mode, protection="ec-uaw-4-2")
        self.assertEqual(t.select(t.FULL.mode, protection="replica3").protection, "replica3")

    def test_registration_budget_scales_with_all_sdks(self):
        full = t.select(t.FULL.mode, 9, "rdma")
        self.assertEqual(t.layout(full)["rdma_budget_mib"], 64 + 9 * 4 * 8 * 8)
        self.assertEqual(t.layout(t.STANDARD)["rdma_budget_mib"], 0)
        with self.assertRaisesRegex(ValueError, "per-CS memory"):
            t.layout(full, t.replace(full.tuning, cs_memory_percent=1))
        with self.assertRaisesRegex(ValueError, "per-CS memory"):
            t.layout(full, t.replace(full.tuning, connections_per_disk=4096, sdk_rpc_depth=4096))

    def test_network_and_hardware_preflight(self):
        p = plan(t.select(t.FULL.mode, 9, "rdma"))
        c = cloud.Cloud(p)
        ports = c.network_template()["Resources"]["Group"]["Properties"]["SecurityGroupIngress"]
        self.assertTrue(all(x["SourceCidrIp"] == t.CIDR for x in ports))
        self.assertTrue({"4500/4500", "19030/19030", "19032/19032"} <= {x["PortRange"] for x in ports})
        dev = dict(p)
        del dev["layout"]
        self.assertIn("Group", dev_cloud.DevCloud(dev).network_template()["Resources"])
        c.require_available = Mock()
        def api(_, operation, **args):
            if operation == "GetCallerIdentity":
                return {"AccountId": "test"}
            if operation == "DescribeImages":
                return {"Images": {"Image": [dict(ImageId=t.IMAGE_ID)]}}
            return {"InstanceTypes": {"InstanceType": [dict(InstanceTypeId=t.I5.sku, LocalStorageCapacity=3576,
                                                            LocalStorageAmount=4, EriQuantity=0)]}}
        c.api = api
        with self.assertRaisesRegex(cloud.CloudError, "eRDMA"):
            c.discover()

    def test_price_launch_and_eri_share_roles(self):
        p = plan(t.select(t.FULL.mode, 9, "rdma"))
        c = cloud.Cloud(p)
        def price(amount=1, **opts):
            if "InstanceType" not in opts:
                return t.money("0.084")
            unit = "4.0607" if opts["InstanceType"] == t.MS.sku else (
                "36.0258" if opts.get("DataDisk.1.Size") == 500 else "33.9258")
            return t.money(unit)*amount
        c.hourly_price = price
        self.assertEqual(c.quote("474")["round_ceiling"], "473.86")
        with self.assertRaises(ValueError):
            c.quote("473.85")
        c.api = Mock(return_value={})
        for role in c.profile.roles:
            c.launch(role, {"Subnet": "s", "Group": "g"}, 10000, True)
            opts = c.api.call_args.kwargs
            self.assertEqual("NetworkInterface.1.VSwitchId" in opts, role != t.MS)
            self.assertEqual("VSwitchId" in opts, role == t.MS)
            self.assertEqual("DataDisk.1.Size" in opts, role == t.MIXED)
            if role == t.MIXED:
                self.assertEqual(opts["DataDisk.1.DeleteWithInstance"], "true")
                self.assertEqual(opts["DataDisk.1.PerformanceLevel"], "PL2")
            self.assertEqual(opts["DryRun"], "true")

    def test_only_expected_disks_can_be_formatted(self):
        system = dict(Type="system", Category="cloud_essd", Size=40, DeleteWithInstance=True,
                      PerformanceLevel="PL1", DiskId="system")
        extra = dict(system, Type="data", PerformanceLevel="PL2", Size=500, DiskId="fdb")
        disks = [dict(Type="data", Category="local_ssd_pro", Size=3576, DiskId=f"local{i}") for i in range(4)]
        self.assertEqual(cloud.Cloud.check_disks(t.MIXED, [system, extra, *disks]), "system")
        self.assertEqual(cloud.Cloud.check_disks(t.FULL.load, [system, *disks]), "system")
        for bad in ([], [system, extra, *disks[:3]], [system, *disks], [system, extra, extra, *disks],
                    [system, dict(extra, DeleteWithInstance=False), *disks], [system, dict(extra, Size=600), *disks]):
            with self.assertRaises(cloud.CloudError):
                cloud.Cloud.check_disks(t.MIXED, bad)
        rows = [dict(type="disk", path=f"/dev/nvme{i}n1", size=size << 30)
                for i, size in enumerate([3576, 40, 3576, 500, 3576, 3576])]
        boot = {rows[1]["path"]}
        mapping = guest.select_disks(list(reversed(rows)), boot, t.MIXED)
        self.assertEqual(mapping["fdb"], rows[3]["path"])
        self.assertEqual(len(mapping), 5)
        self.assertFalse(set(mapping.values()) & boot)
        for inventory in (rows[:-1], [*rows, rows[0]], [*rows, dict(rows[0], path="/dev/nvme9n1")]):
            with self.assertRaises(ValueError):
                guest.select_disks(inventory, boot, t.MIXED)
        with self.assertRaises(ValueError):
            guest.select_disks(rows, set(), t.MIXED)

    def test_memory_and_cpu_are_shared_across_disk_processes(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            (p / "self").mkdir()
            (p / "self/cgroup").write_text("0::/\n")
            (p / "meminfo").write_text(f"MemTotal: {512<<20} kB\n")
            self.assertEqual(observe.cs_memory_budget(75, p, p, 4), (96*1024-256, 96*1024))
            (p / "memory.max").write_text(str(1<<30))
            with self.assertRaises(ValueError):
                observe.cs_memory_budget(75, p, p, 4)

    def test_disk_cpu_pool_excludes_control_plane_siblings(self):
        cpus = list(range(64))
        with tempfile.TemporaryDirectory() as tmp:
            for smt in (False, True):
                for cpu in cpus:
                    topology = Path(tmp) / f"cpu{cpu}/topology"
                    topology.mkdir(parents=True, exist_ok=True)
                    siblings = f"{cpu % 32},{cpu % 32 + 32}" if smt else str(cpu)
                    (topology / "thread_siblings_list").write_text(siblings + "\n")
                expected = cpus[:16] + cpus[32:48] if smt else cpus[:48]
                self.assertEqual(observe.cs_cpu_budget(4, expected, Path(tmp)), 4 if smt else 12)
                self.assertEqual(observe.cs_cpu_budget(4, cpus[:5], Path(tmp)), 2)
                with self.assertRaisesRegex(ValueError, "no helper core"):
                    observe.cs_cpu_budget(4, cpus[:4], Path(tmp))
                for i in range(4):
                    self.assertEqual(guest.affinity(f"cs-{i}", cpus, Path(tmp)), " ".join(map(str, expected)))
                self.assertEqual(guest.affinity("fdb", cpus), "48 49 50 51 52 53 54 55")
                self.assertEqual(guest.affinity("coordinator", cpus), "56 57")

    def test_private_bundle_can_run_under_the_service_user(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            script = (LAB / "guest.sh").read_text()
            script = script.replace('work="/var/lib/kyte-lab-$run"', 'work="$TEST_RUN_DIR"')
            script = script.replace('pkg="/opt/kyte-lab-$run"', 'pkg="$TEST_RUN_DIR/runtime"')
            script = script.replace('case "$stage" in', """
curl() { while [[ $1 != --output ]]; do shift; done; cp "$3" "$2"; }
case "$stage" in""")
            (work / "guest.sh").write_text(script)
            src = work / "private.tar.gz"
            with tarfile.open(src, "w:gz") as tar:
                for name, mode in (("bin", 0o700), ("bin/kytestore_metaserver", 0o700),
                                   ("libs", 0o700), ("libs/libfdb_c.so", 0o600)):
                    entry = tarfile.TarInfo("package/" + name)
                    entry.mode = mode
                    if "/" not in name:
                        entry.type = tarfile.DIRTYPE
                    tar.addfile(entry)
            digest = hashlib.sha256(src.read_bytes()).hexdigest()
            subprocess.run(["bash", "guest.sh", "install", "e"*32, *([digest]*3), *([str(src)]*3)],
                           cwd=tmp, check=True, env=dict(os.environ, TEST_RUN_DIR=tmp), umask=0o077,
                           stdout=subprocess.DEVNULL)
            for path in ("", "bin", "bin/kytestore_metaserver", "libs"):
                self.assertEqual((work / "runtime" / path).stat().st_mode & 5, 5)
            self.assertEqual((work / "runtime/libs/libfdb_c.so").stat().st_mode & 4, 4)
            self.assertEqual((work / "server.tar.gz").stat().st_mode & 0o077, 0)

    def test_disk_units_use_distinct_paths_and_one_node(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            script = (LAB / "guest.sh").read_text()
            script = script.replace('work="/var/lib/kyte-lab-$run"', 'work="$TEST_RUN_DIR"')
            script = script.replace("/etc/systemd/system", tmp).replace("/mnt/kyte-lab-data-", tmp + "/data-")
            script = script.replace('case "$stage" in', """
systemctl() { :; }
mountpoint() { :; }
case "$stage" in""")
            (work / "guest.sh").write_text(script)
            (work / "observe.py").write_text("import sys\nprint(4 if sys.argv[1] == 'cs-cpus' else '97664 97920')")
            for index in range(4):
                port, admin, rdma = t.cs_ports(index)
                depth = ["auto", "1", "32", "64"][index]
                command = ["bash", "guest.sh", "storage", "f"*32, "172.27.1.1", "a:9700,b:9700", "mounted",
                           "2048", depth, "eventfd", "75", str(index), str(port), str(rdma), "4", "2368"]
                env = dict(os.environ, TEST_RUN_DIR=tmp, KYTE_LAB_CPUS="1 2")
                subprocess.run(command, check=True, cwd=tmp, env=env)
                image = work / f"data-{index}/data/device.img"
                self.assertEqual(image.stat().st_size, 2048 << 30)
                self.assertLess(image.stat().st_blocks * 512, 1 << 20)
                if not index:
                    image.write_bytes(b"existing")
                    (image.parents[1] / "initial-format").unlink()
                    subprocess.run(command, check=True, cwd=tmp, env=env)
                    self.assertEqual(image.read_bytes(), b"existing")
                    self.assertFalse((image.parents[1] / "initial-format").exists())
                startup = (work / f"cs-{index}-start").read_text()
                self.assertIn(f"--cpus={2 if depth == '1' else 4} ", startup)
                self.assertIn(f"--io-depth={depth} --spdk-aio-interrupts=true", startup)
                self.assertNotIn("--max-inflight=", startup)
                self.assertIn(f"--disk-data-dir={work}/data-{index}/data", startup)
                self.assertIn(f"--node-config-dir={work}/node", startup)
                self.assertIn("--coordinator-endpoints=a:9700,b:9700", startup)
                self.assertIn(f"--admin-port={admin}", startup)
                self.assertIn(f"--rdma-port={rdma}", startup)
                self.assertIn("--rdma-buffer-budget-mib=2368", startup)
                unit = (work / f"kyte-lab-cs-{index}.service").read_text()
                self.assertIn("MemoryMax=97920M", unit)
                self.assertIn("CPUAffinity=1 2", unit)

    def test_readiness_rejects_incomplete_or_collapsed_failure_domains(self):
        profile = t.select(t.STANDARD.mode, transport="rdma")
        spec = dict(ms=["m1", "m2", "m3"], storage=["s1", "s2", "s3", "s4"], cluster=12, layout=t.layout(profile))
        lines = ["cluster_id=12", *(f"ms={ip}:9800" for ip in spec["ms"])]
        for ip in spec["storage"]:
            for index in range(4):
                tcp, _, rdma = t.cs_ports(index)
                lines.append(f"disk={ip}-{index} node={ip} cs={ip}:{tcp} rdma={ip}:{rdma} placement=1")
        good = "\n".join(lines)
        self.assertEqual(len(guest.check_directory(good, spec)), 4)
        for old, new in (("cluster_id=12", "cluster_id=2"), ("ms=m1:9800", ""), ("node=s1", "node=s2"),
                         ("node=s1", "node=other"), ("s1-1", "s2-1"), ("placement=1", "placement=0"),
                         ("rdma=s1:19002", ""), ("cs=s1:19000", "cs=s1:19010")):
            with self.assertRaises(ValueError):
                guest.check_directory(good.replace(old, new, -1 if new == "node=s2" else 1), spec)

    def test_ready_checks_active_ms_and_sdk_after_directory_converges(self):
        spec = dict(ms=["m1", "m2", "m3"], ip="s1", co=["s1", "s2", "s3"],
                    storage=["s1", "s2", "s3", "s4"], layout=t.layout(t.STANDARD))
        health = [f"ms={ip}:9800 metrics=ok" for ip in spec["ms"]]
        with patch.object(guest, "check_directory", return_value={"s1": "id"}), patch.object(guest, "output") as run:
            run.side_effect = [""] * 3 + ["\n".join(health[:2])]
            with self.assertRaisesRegex(RuntimeError, "MS processes"):
                guest.deploy("a"*32, Path("/unused"), "ready", spec, ["1"])
            run.side_effect = [""] * 3 + ["\n".join(health), subprocess.TimeoutExpired("blob_tool", 1)]
            with self.assertRaisesRegex(RuntimeError, "blob_tool"):
                guest.deploy("a"*32, Path("/unused"), "ready", spec, ["1"])
            run.side_effect = [""] * 3 + ["\n".join(health), ""]
            with redirect_stdout(io.StringIO()):
                guest.deploy("a"*32, Path("/unused"), "ready", spec, ["1"])
            self.assertEqual(run.call_args.args[:2], ("blob_tool", "namespace-list"))

    def test_fdb_quorum_requires_independent_failure_zones(self):
        status = {"client": {"database_status": {"available": True}}, "cluster": {
            "configuration": {"redundancy_mode": "double", "storage_engine": "ssd-2"},
            "fault_tolerance": {"max_zone_failures_without_losing_availability": 1},
            "processes": {ip: {"address": f"{ip}:4500", "locality": {"zoneid": ip}} for ip in "abc"}}}
        guest.check_fdb(status, list("abc"))
        status["cluster"]["processes"]["a"]["locality"]["zoneid"] = "b"
        with self.assertRaises(ValueError):
            guest.check_fdb(status, list("abc"))
        status["cluster"]["fault_tolerance"]["max_zone_failures_without_losing_availability"] = 0
        with self.assertRaises(ValueError):
            guest.check_fdb(status, list("abc"))

    def test_no_silent_rdma_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            receipt = str(Path(tmp) / "append")
            summary = Path(receipt + ".json")
            log = Path(receipt + ".log")
            summary.write_text("{}")
            good = "chunk_transport_connected transport=RDMA host=127.0.0.1\n"
            for body in ("", good+"chunk_transport_fallback", good+good.replace("RDMA", "TCP")):
                log.write_text(body)
                with self.assertRaises(ValueError):
                    guest.verify_transport(receipt, "rdma")
            log.write_text(good)
            guest.verify_transport(receipt, "rdma")
            self.assertEqual(json.loads(summary.read_text()), {"transport": "rdma"})

    def test_failed_fdb_barrier_releases_all_groups_before_benchmark(self):
        p = plan(t.FULL)
        c = Mock()
        c.inventory.return_value = hosts(t.FULL)
        c.quote.return_value = p["quote"]
        c.launch.side_effect = lambda role, *args: t.labels(role)
        actions = []
        def call(host, stage, *args, **kwargs):
            if stage == "cluster":
                actions.append(args[0])
                if args[0] == "configure":
                    raise cloud.CloudError("no quorum")
        c.guest.side_effect = call
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(cloud.CloudError, "no quorum"):
                lifecycle.execute(p, Path(tmp), Path(tmp)/"ledger", c)
            result = lifecycle.load(Path(tmp) / "result.json")
            self.assertEqual(result["failed_stage"], "cluster configure")
            self.assertTrue(result["release_verified"])
        self.assertEqual(actions, ["prepare"]*16 + ["fdb"]*3 + ["configure"])
        c.release.assert_called_once()
        c.remove_inputs.assert_called_once()

    def test_full_controller_disk_cannot_prevent_release(self):
        p, c = plan(t.FULL), Mock()
        c.inventory.return_value = hosts(t.FULL)
        c.quote.return_value = p["quote"]
        c.launch.side_effect = lambda role, *args: t.labels(role)
        original = lifecycle.save

        def save(path, data):
            if path.name == "result.json":
                raise OSError("disk full")
            original(path, data)

        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()), \
                patch.object(lifecycle, "save", save), patch.object(lifecycle, "measure"):
            with self.assertRaisesRegex(OSError, "disk full"):
                lifecycle.execute(p, Path(tmp), Path(tmp) / "ledger", c)
            # The worst-case reservation remains until a successful settlement.
            self.assertEqual(lifecycle.load(Path(tmp) / "ledger")[p["run"]], p["quote"]["round_ceiling"])
        c.release.assert_called_once()
        c.remove_inputs.assert_called_once()

    def test_observer_keeps_fdb_separate_from_local_nvme(self):
        rows = [f"259 {i} nvme{i}n1 {i} 0 3 0 5 0 7 0 0 8 9" for i in range(6)]
        devices = {f"nvme{i}n1": f"data-{i}" for i in range(4)}
        devices["nvme5n1"] = "fdb"
        result = observe.disk_counters(devices, rows)
        self.assertEqual(len(result), 5)
        self.assertEqual(sum(row["reads"] for k, row in result.items() if k != "fdb"), 6)
        self.assertEqual(result["fdb"]["read_bytes"], 1536)
        with self.assertRaises(ValueError):
            observe.disk_counters(devices, rows[:-1])

    def test_complete_peak_run_and_report(self):
        profile = t.select(t.FULL.mode, 9, "rdma")
        p = plan(profile)
        c = Mock()
        c.inventory.return_value = inventory = hosts(profile)
        c.quote.return_value = p["quote"]
        c.launch.side_effect = lambda role, *args: t.labels(role)
        events = []
        clients = t.labels(profile.load)
        calibration = []
        def call(host, stage, *args, **kwargs):
            name = host["id"]
            if stage == "cluster":
                events.append(args[0])
                if args[0] == "prepare":
                    spec = json.loads(args[1])
                    self.assertEqual((len(spec["co"]), len(spec["ms"]), len(spec["storage"])), (3, 3, 9))
                if args[0] == "ready":
                    return json.dumps({inventory[n]["ip"]: f"node-{n}" for n in profile.storage_hosts})
            if stage == "net":
                calibration.extend(args[2:])
                return json.dumps(dict(epoch=args[0], seconds=args[1], bytes=1024))
            if stage in ("append", "pread"):
                seeds, prefix, epoch, seconds, lanes, sdks, size, policy = args[:8]
                self.assertEqual((len(seeds.split(",")), lanes, sdks, policy, args[-1]), (3, 64, 4, "ec-uaw-4-2", "rdma"))
                owner = name if stage == "append" else clients[(clients.index(name)+1) % len(clients)]
                self.assertEqual(prefix, p["run"]+"-"+owner)
                return json.dumps(dict(phase=stage, epoch=epoch, seconds=seconds, io_bytes=size, transport="rdma",
                                       ops=1, late=1, errors=0, first_error=0, published_blocks=2,
                                       bins_us=[1]+[0]*31, interval_ops=[1]+[0]*29))
            if stage == "sample-result":
                row = dict(rx=1e9, tx=1e9, cpu_busy_pct=10, read_bytes=4<<30, write_bytes=0,
                           reads=4000, writes=0, io_busy_pct=10, avg_queue=1, rss_peak_mib={})
                if name in profile.storage_hosts:
                    drive = dict(row, read_bytes=1<<30, rss_peak_mib=10)
                    row["disks"] = {f"data-{i}": drive for i in range(4)}
                    if name.startswith("mixed"):
                        row["disks"]["fdb"] = dict(drive, read_bytes=90<<30)
                telemetry = {k: row for k in ["network", *(w.name for w in profile.phases)]}
                return base64.b64encode(gzip.compress(json.dumps(telemetry).encode())).decode()
        c.guest.side_effect = call
        with tempfile.TemporaryDirectory() as tmp, patch.object(lifecycle.time, "sleep"), redirect_stdout(io.StringIO()):
            lifecycle.execute(p, Path(tmp), Path(tmp)/"ledger", c)
            result = lifecycle.load(Path(tmp) / "result.json")
            self.assertEqual(result["status"], "complete")
            path = report.write(tmp, p, result)
            text = path.read_text()
            self.assertIn("9 client host(s)", text)
            self.assertIn("RDMA data", text)
            self.assertIn("mixed1 | fdb | append | 92160.00", text)
            self.assertIn("| 36.00 / 0.00 |", text)
            self.assertIn("Random PRead 512 KiB", report.compare(result, result))
            result["phases"]["append"]["client1"]["transport"] = "tcp"
            with self.assertRaisesRegex(ValueError, "transport"):
                report.render(p, result)
        self.assertCountEqual(calibration, [inventory[n]["ip"] for n in profile.storage_hosts])
        self.assertEqual(events, ["prepare"]*21 + ["fdb"]*3 + ["configure", "schema-coordinator"] +
                         ["coordinator"]*3 + ["schema-ms"] + ["ms"]*3 + ["storage"]*9 + ["ready"])
        c.release.assert_called_once()
        self.assertIn("cluster.tar.gz", c.remove_inputs.call_args.args[0])

    def test_boot_and_fdb_disk_release_are_both_verified(self):
        c = cloud.Cloud(plan(t.STANDARD))
        c.instances = Mock(side_effect=[[dict(InstanceId="id", Status="Running")], []])
        c.net = Mock(return_value=None)
        seen = []
        def api(_, operation, **args):
            if operation == "DeleteInstance":
                return {}
            if "DiskIds" in args:
                seen.extend(json.loads(args["DiskIds"]))
                return {"TotalCount": 0}
            return {"Disks": {"Disk": [dict(Type="system", DiskId="boot"),
                                       dict(Type="data", DiskId="db", Category="cloud_essd"),
                                       dict(Type="data", DiskId="nvme", Category="local_ssd_pro")]}}
        c.api = api
        with patch.object(cloud.time, "sleep"):
            c.release()
        self.assertCountEqual(seen, ["boot", "db"])
