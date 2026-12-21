"""Offline contracts for the parameterized ECS experiment and its fio measurement."""
import argparse
import base64
from contextlib import redirect_stdout
import csv
import gzip
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

LAB = Path(__file__).resolve().parents[2] / "deploy/aliyun"
sys.path[:0] = [str(LAB), str(LAB / "dev")]
import dev_profile as dev
from cloud import CloudError
from dev_cloud import DevCloud, batches
import fio_network as fio
import rdma_link
import rdma_report
import sdk_transport


class DevProfileTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.parser = argparse.ArgumentParser()
        self.parser.add_argument("--settings", type=Path, default=self.root / "missing-settings.json")
        dev.arguments(self.parser, self.root)
        self.cloud = Mock()
        self.cloud.account.return_value = "test-account"
        self.cloud.quote.return_value = dict(hourly_cny="1", estimated_max_cny="1.05")
        self.cloud.create_network.return_value = {"Subnet": "vsw-test", "Group": "sg-test"}
        self.cloud.launch_batch.side_effect = lambda role, offset, count, net, end, dry: [] if dry else [
            f"i-{role}-{n}" for n in range(offset, offset + count)]
        self.cloud.hosts.return_value = {"dev": [{"id": "i-dev-0", "ip": "172.27.0.10"}]}
        self.cloud.run_script.return_value = '{"ok":true}'
        mock = patch.object(dev, "DevCloud", return_value=self.cloud)
        self.factory = mock.start()
        self.addCleanup(mock.stop)

    def args(self, *args):
        return self.parser.parse_args(args)

    def invoke(self, *args):
        with redirect_stdout(io.StringIO()):
            dev.run(self.args(*args))

    def preview(self, *args):
        self.invoke("--preview", *args)
        path, = (self.root / "dev-runs").glob("*/state.json")
        return path

    def test_runtime_five(self):
        options = ["--experiment", "runtime-five"]
        spec = dev.spec_from(self.args(*options))
        self.assertEqual(spec["ttl_minutes"], 55)
        self.assertEqual({name: r["count"] for name, r in spec["roles"].items()},
                         {"store": 3, "meta": 1, "client": 1})
        self.assertEqual(spec["steps"][0]["role"], "*")
        self.assertEqual(spec["steps"][0]["name"], "preflight")
        self.assertTrue(all(not role["erdma"] for role in spec["roles"].values()))
        override = dev.spec_from(self.args(*options, "--role", "client=1@ecs.c9i.16xlarge"))
        self.assertEqual(override["roles"]["client"]["sku"], "ecs.c9i.16xlarge")
        self.assertEqual(spec["roles"]["client"]["sku"], "ecs.g9i.16xlarge")
        self.cloud.launch_batch.assert_not_called()

    def test_explicit_approval_and_one_time_execution(self):
        self.invoke()
        self.factory.assert_not_called()
        path = self.preview()
        self.cloud.launch_batch.assert_not_called()
        self.cloud.create_network.assert_not_called()
        run = path.parent.name
        self.invoke("--status", run)
        self.invoke("--release", run)
        self.cloud.release.assert_not_called()
        self.invoke("--approve", run)
        self.assertEqual([c.args[-1] for c in self.cloud.launch_batch.call_args_list], [True, False])
        self.cloud.release.assert_called_once()
        self.assertEqual(dev.load(path)["outcome"], "complete")
        result = dev.load(path.parent / "results" / "inventory" / "dev-0.json")
        self.assertEqual(result["output"], {"ok": True})
        with self.assertRaisesRegex(ValueError, "consumed"):
            self.invoke("--approve", run)
        self.invoke("--release", run)
        self.cloud.release.assert_called_once()

    def test_refuses_modified_expired_cross_account_or_repriced_plan(self):
        path = self.preview()
        original = dev.load(path)
        run = path.parent.name
        with self.assertRaisesRegex(ValueError, "exactly"):
            self.invoke("--approve", run, "--role", "dev=3@ecs.c8i.large")
        with patch.object(dev.time, "time", return_value=original["quoted_at"] + 901):
            with self.assertRaisesRegex(ValueError, "expired"):
                self.invoke("--approve", run)
        for changed in ({"budget": "999"}, {"quote": {"hourly_cny": "900"}}, {"spec": {"roles": {}}}):
            dev.save(path, dict(original, **changed))
            with self.assertRaisesRegex(ValueError, "changed"):
                self.invoke("--approve", run)
        dev.save(path, original)
        self.cloud.account.return_value = "different"
        with self.assertRaisesRegex(ValueError, "account"):
            self.invoke("--approve", run)
        self.cloud.account.return_value = "test-account"
        self.cloud.quote.return_value = dict(hourly_cny="1.01", estimated_max_cny="1.06")
        with self.assertRaisesRegex(CloudError, "price rose"):
            self.invoke("--approve", run)
        self.cloud.create_network.assert_not_called()
        self.cloud.launch_batch.assert_not_called()

    def test_releases_partial_allocation_and_guest_failure(self):
        path = self.preview("--role", "worker=1@ecs.c8i.xlarge")
        allocated = []
        def launch(role, offset, count, net, end, dry):
            if dry:
                return []
            if allocated:
                raise CloudError("capacity exhausted")
            allocated.append(role)
            return ["i-dev-0"]
        self.cloud.launch_batch.side_effect = launch
        with self.assertRaisesRegex(CloudError, "capacity exhausted"):
            self.invoke("--approve", path.parent.name)
        p = dev.load(path)
        self.assertEqual((p["stage"], p["outcome"]), ("released", "failed"))
        self.assertEqual(p["requested"][allocated[0]], ["i-dev-0"])
        self.cloud.release.assert_called_once()

    def test_guest_error_and_cleanup_retry(self):
        path = self.preview()
        self.cloud.run_script.side_effect = CloudError("engine failed")
        self.cloud.release.side_effect = [CloudError("cleanup unavailable"), None]
        with self.assertRaisesRegex(CloudError, "cleanup unavailable"):
            self.invoke("--approve", path.parent.name)
        self.assertEqual(dev.load(path)["error"], "engine failed")
        self.assertEqual(dev.load(path)["stage"], "releasing")
        self.invoke("--release", path.parent.name)
        self.assertEqual(dev.load(path)["stage"], "released")

    def test_custom_scripts_parameters_and_stage_order(self):
        self.cloud.run_script.side_effect = lambda host, step, script, seconds, cancelled: subprocess.check_output(
            ["bash"], input=script.replace("/var/tmp/", str(self.root) + "/"), text=True)
        program = self.root / "env.py"
        program.write_text("#!/usr/bin/env python3\nimport os,json\nprint(os.environ['KYTE_LAB_PARAMS'])\n")
        spec = {"name": "replication", "roles": {"dev": {"count": 1, "sku": "ecs.c8i.xlarge"}},
                "steps": [{"name": n, "role": "*", "script": "env.py"} for n in ("prepare", "measure")]}
        location = self.root / "recipe.json"
        location.write_text(json.dumps(spec))
        strange = "' text with spaces; $(exit 3) and unicode 零"
        path = self.preview("--spec", str(location), "--param", "label=" + strange)
        program.write_text("#!/bin/false\n")
        self.invoke("--approve", path.parent.name)
        self.assertEqual([c.args[1] for c in self.cloud.run_script.call_args_list], ["prepare", "measure"])
        result = dev.load(path.parent / "results" / "measure" / "dev-0.json")
        self.assertEqual(result["output"], {"label": strange})

    def test_changed_archive_stops_before_allocation(self):
        archive = self.root / "binaries.tar.gz"
        archive.write_bytes(b"approved bytes")
        state = self.preview("--bundle", str(archive))
        archive.write_bytes(b"different bytes")
        with self.assertRaisesRegex(ValueError, "differs"):
            self.invoke("--approve", state.parent.name)
        self.cloud.create_network.assert_not_called()
        self.cloud.launch_batch.assert_not_called()
        self.cloud.send_bundle.assert_not_called()

    def test_link_plan_validates_pair_and_captures_modules(self):
        spec = dev.spec_from(self.args("--experiment", "rdma-link", "--param", "suite=send-depth"))
        self.assertIn("def measurement", spec["modules"]["fio_network.py"])
        self.assertEqual(spec["roles"]["server"]["sku"], "ecs.c9i.xlarge")
        for overrides in (("--role", "client=2@ecs.c9i.large"), ("--param", "suite=unknown"),
                          ("--param", "size_mib=0")):
            with self.assertRaises(ValueError):
                dev.spec_from(self.args("--experiment", "rdma-link", *overrides))
        with self.assertRaisesRegex(ValueError, "requires --bundle"):
            self.invoke("--experiment", "rdma-link", "--preview")
        self.factory.assert_not_called()

    def test_sdk_transport_comparison_validates_before_purchase(self):
        base = ("--experiment", "sdk-transport", "--interactive")
        spec = dev.spec_from(self.args(*base, "--param", "compare_baseline=true"))
        self.assertEqual([s["name"] for s in spec["steps"]],
                         ["prepare", "services-baseline", "measure-baseline", "verify-baseline",
                          "services-candidate", "measure-candidate", "verify-candidate"])
        self.assertEqual(spec["params"]["batch_pages"], 64)
        for overrides in (("--role", "client=2@ecs.c9i.large"), ("--param", "large_mib=0"), ("--param", "batch_pages=257"),
                          ("--param", "rounds=5"), ("--param", "compare_baseline=maybe"), ("--param", "wire_trace=maybe")):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                dev.spec_from(self.args(*base, *overrides))
        import tarfile
        archive = self.root / "sdk.tar.gz"
        with tarfile.open(archive, "w:gz") as bundle:
            bundle.addfile(tarfile.TarInfo("bin/kytestore_chunkserver"))
        with self.assertRaisesRegex(ValueError, "baseline server and client"):
            self.preview(*base, "--param", "compare_baseline=true", "--bundle", str(archive))
        self.factory.assert_not_called()

    def test_sdk_pairs_concurrency_and_excludes_mixed_samples(self):
        from contextlib import chdir
        mixed = []
        def sample(name, block, size, op, pref, env, jobs):
            if pref == "RDMA" and op == "read" and not mixed:
                mixed.append(name)
                raise sdk_transport.TransportMismatch("mixed lanes")
            return dict(transport=pref, jobs=jobs, bs=block, bytes=size, rw=op,
                        ios=size // block, iops=1, mib_s=1, p50_us=1, p99_us=2, mean_inflight=jobs)
        with chdir(self.root), patch.object(sdk_transport, "run") as create, \
                patch.object(sdk_transport, "fio_sample", side_effect=sample), patch("time.sleep"):
            data = sdk_transport.measure("host", dict(concurrency=8, rounds=4, small_mib=8, large_mib=8))
        self.assertEqual(len(data["samples"]), 64)
        rows = [dict(zip(data["fields"], row)) for row in data["samples"]]
        self.assertEqual([rows[i]["jobs"] for i in (0, 31, 32, 63)], [1, 1, 8, 8])
        self.assertEqual([rows[i]["transport"] for i in (0, 4, 8, 12)], ["TCP", "RDMA", "RDMA", "TCP"])
        self.assertEqual(data["excluded"], [{"case": mixed[0], "reason": "mixed lanes"}])
        created = [call.args[3] for call in create.call_args_list]
        self.assertEqual(len(created), len(set(created)))

    def test_sdk_retries_readiness_on_the_existing_spdk_process(self):
        from contextlib import chdir
        with chdir(self.root), patch.object(sdk_transport.subprocess, "run", return_value=Mock(returncode=0)), \
                patch.object(sdk_transport, "start_unit") as start, patch.object(sdk_transport, "stats",
                return_value={"tcp_accepted": 0, "rdma_accepted": 0}):
            Path("cs-started").write_text("candidate")
            Path("cs.log").write_text("registered node=test")
            self.assertEqual(sdk_transport.services("host")["before"]["rdma_accepted"], 0)
            self.assertEqual(sdk_transport.services("host"), {"already_ready": True})
            start.assert_not_called()

    def test_sdk_concurrency_and_cpu_profile(self):
        base = ("--experiment", "sdk-transport", "--param", "concurrency=8")
        spec = dev.spec_from(self.args(*base, "--param", "cpu_profile=true"))
        self.assertEqual(spec["params"]["concurrency"], 8)
        self.assertEqual([(s["name"], s["role"]) for s in spec["steps"][-3:]],
                         [("cpustart-rdma", "server"), ("cpuwork-rdma", "client"), ("cpuend-rdma", "server")])
        with self.assertRaisesRegex(ValueError, "whole number"):
            dev.spec_from(self.args(*base, "--param", "large_mib=3"))
        self.assertEqual(len(set(sdk_transport.filenames("blob", 8))), 8)

    def test_sdk_reports_a_permanent_chunkserver_startup_error_immediately(self):
        from contextlib import chdir
        with chdir(self.root), patch.object(sdk_transport.subprocess, "run",
                side_effect=[Mock(returncode=0), Mock(returncode=3)]), patch.object(sdk_transport.time, "sleep") as sleep:
            Path("cs-started").write_text("candidate")
            Path("cs.log").write_text("invalid_argument: memory plan exceeds memory-limit-mib")
            with self.assertRaisesRegex(sdk_transport.ServiceExited, "memory plan exceeds"):
                sdk_transport.services("host")
            sleep.assert_not_called()

    def test_sdk_wire_diagnostics_follow_timed_candidate(self):
        for compare in ("false", "true"):
            spec = dev.spec_from(self.args("--experiment", "sdk-transport", "--param", "wire_trace=true",
                                           "--param", "compare_baseline=" + compare))
            self.assertEqual([(s["name"], s["role"]) for s in spec["steps"][-2:]],
                             [("diagnose", "client"), ("collect", "server")])
            self.assertIn("verify", spec["steps"][-3]["name"])

    def test_sdk_upload_retry_keeps_same_instances_and_expiry(self):
        self.cloud.hosts.return_value = {r: [{"id": "i-" + r, "ip": f"172.27.0.{i}"}]
                                         for i, r in enumerate(("client", "server"), 2)}
        archive = self.root / "tools.tar.gz"
        archive.write_bytes(b"sdk tools")
        state = self.preview("--experiment", "sdk-transport", "--interactive", "--bundle", str(archive))
        self.cloud.send_bundle.side_effect = [CloudError("upload interrupted"), None]
        terminal = io.StringIO("retry\n")
        terminal.isatty = lambda: True
        with patch.object(dev.sys, "stdin", terminal), patch.object(dev.select, "select", return_value=([True], [], [])):
            self.invoke("--approve", state.parent.name)
        self.assertEqual(dev.load(state)["outcome"], "complete")
        first, second = self.cloud.send_bundle.call_args_list
        self.assertEqual(first, second)
        self.cloud.create_network.assert_called_once()
        self.cloud.hosts.assert_called_once()
        self.cloud.release.assert_called_once()

    def test_sdk_transport_rejects_fallback_and_incomplete_measurements(self):
        name = str(self.root / "job")
        sample = {"io_bytes": 4096, "total_ios": 1, "iops": 20, "bw_bytes": 81920,
                  "lat_ns": {"mean": 1500, "percentile": {"50.000000": 1000, "99.000000": 2000}}}
        log = "chunk_transport_connected transport=RDMA"
        with patch.object(sdk_transport, "run", return_value=log) as run:
            def save_sample(bytes_read):
                job = {"error": 0, "read": dict(sample, io_bytes=bytes_read)}
                Path(name + "-read.json").write_text(json.dumps({"jobs": [job]}))
            save_sample(4096)
            self.assertEqual(sdk_transport.fio_sample(name, 4096, 4096, "read", "RDMA", {})["p99_us"], 2)
            self.assertEqual(run.call_args.kwargs["env"]["KYTE_TRANSPORT_PROTOCOL"], "RDMA")
            self.assertEqual(run.call_args.kwargs["env"]["KYTE_CHUNK_WIRE_TRACE_EVERY"], "0")
            with self.assertRaisesRegex(RuntimeError, "missing complete"):
                sdk_transport.fio_sample(name, 4096, 4096, "read", "RDMA", {}, trace=True)
            wire = "rpc_wire wire_id=17 side=client transport=RDMA operation=read frame_complete=1 io_errno=0"
            run.return_value = log + "\n[WARNING] " + wire
            self.assertIn(wire, sdk_transport.fio_sample(name, 4096, 4096, "read", "RDMA", {}, trace=True))
            self.assertEqual(run.call_args.kwargs["env"]["KYTE_CHUNK_WIRE_TRACE_EVERY"], "1")
            for bad in ("chunk_transport_connected transport=TCP", log + " chunk_transport_fallback", ""):
                run.return_value = bad
                with self.subTest(log=bad), self.assertRaisesRegex(RuntimeError, "requested RDMA"):
                    sdk_transport.fio_sample(name, 4096, 4096, "read", "RDMA", {})
            run.return_value = log
            save_sample(0)
            with self.assertRaisesRegex(RuntimeError, "incomplete"):
                sdk_transport.fio_sample(name, 4096, 4096, "read", "RDMA", {})

    def test_interactive_passes_share_nodes_and_keep_each_result(self):
        self.cloud.hosts.return_value = {r: [{"id": "i-" + r, "ip": f"172.27.0.{i}"}]
                                         for i, r in enumerate(("client", "server"), 2)}
        archive = self.root / "tools.tar.gz"
        archive.write_bytes(b"test bundle")
        path = self.preview("--experiment", "rdma-link", "--interactive", "--bundle", str(archive))
        def guest(host, step, script, timeout, cancelled):
            payload = script.split("gzip.decompress(base64.b64decode('")[1].split("'")[0]
            env = json.loads(gzip.decompress(base64.b64decode(payload)))["environment"]
            role = env["KYTE_LAB_ROLE"]
            self.assertEqual(host["id"], "i-" + role)
            if step == "verify" and env["KYTE_LAB_PASS"] == "2":
                raise CloudError("injected verification failure")
            if not step.startswith("round-"):
                return "{}"
            params = json.loads(env["KYTE_LAB_PARAMS"])
            number = int(step[-1])
            metrics = {"bytes": params["size_mib"] << 20, "bandwidth_Bps": 125000000, "p99_us": 11}
            cases = {name: {"ok": True, "peer_ok": True, "metrics": metrics, "counters": {}}
                     for name in rdma_link.cases(number, params["suite"])}
            return json.dumps({"round": number, "cases": cases})
        self.cloud.run_script.side_effect = guest
        requests = [dict(suite="send-depth", size_mib=64), dict(suite="send-depth", size_mib=128), None]
        with patch.object(dev.sys.stdin, "isatty", return_value=True), patch.object(dev, "next_link_measurement",
                                                                                side_effect=requests) as prompt:
            self.invoke("--approve", path.parent.name)
        p = dev.load(path)
        self.assertEqual((p["stage"], p["outcome"]), ("released", "complete"))
        self.assertEqual([entry["outcome"] for entry in p["passes"]], ["complete", "failed", "complete"])
        self.assertEqual([c.args[0] for c in prompt.call_args_list], [p["expiry"]] * 3)
        self.assertEqual([c.args[0] for c in self.cloud.launch_batch.call_args_list if not c.args[-1]],
                         ["client", "server"])
        self.assertEqual({c.args[4] for c in self.cloud.launch_batch.call_args_list if not c.args[-1]}, {p["expiry"]})
        self.cloud.create_network.assert_called_once()
        self.cloud.send_bundle.assert_called_once()
        self.cloud.release.assert_called_once()
        steps = [c.args[1] for c in self.cloud.run_script.call_args_list]
        self.assertEqual((steps.count("prepare"), steps.count("smc-probe"), steps.count("round-1")), (2, 2, 6))
        self.assertIn("injected", p["passes"][1]["error"])
        self.assertEqual(p["spec"]["params"]["size_mib"], 1024)
        self.assertEqual(dev.load(path.parent / "passes/2/state.json")["spec"]["params"]["size_mib"], 64)
        out = self.root / "samples.csv"
        with patch.object(sys, "argv", ["rdma_report", str(path.parent), "--csv", str(out)]), redirect_stdout(io.StringIO()):
            rdma_report.main()
        with out.open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 34)
        self.assertEqual({(r["session_pass"], r["bytes_sent"]) for r in rows if r["workload"] == "fio-tcp"},
                         {("1", str(1024 << 20)), ("3", str(128 << 20))})

    def test_session_console_finishes_on_deadline_eof_or_operator_request(self):
        future = time.time() + 300
        with patch.object(dev.select, "select") as ready, patch.object(dev.sys, "stdin") as stdin, redirect_stdout(io.StringIO()):
            self.assertIsNone(dev.next_link_measurement(time.time() + 100))
            ready.assert_not_called()
            ready.return_value = ([], [], [])
            self.assertIsNone(dev.next_link_measurement(future))
            stdin.readline.assert_not_called()
            ready.return_value = ([stdin], [], [])
            stdin.readline.side_effect = ["send-depth 0\n", "bad\n", "send-depth 128\n", "finish\n", ""]
            self.assertEqual(dev.next_link_measurement(future), {"suite": "send-depth", "size_mib": 128})
            self.assertIsNone(dev.next_link_measurement(future))
            self.assertIsNone(dev.next_link_measurement(future))

    def test_interactive_preconditions_before_purchase(self):
        with self.assertRaisesRegex(ValueError, "requires the rdma-link"):
            self.invoke("--interactive")
        archive = self.root / "tools"
        archive.write_bytes(b"test bundle")
        path = self.preview("--experiment", "rdma-link", "--interactive", "--bundle", str(archive))
        with patch.object(dev.sys.stdin, "isatty", return_value=False), self.assertRaisesRegex(ValueError, "terminal"):
            self.invoke("--approve", path.parent.name)
        self.cloud.create_network.assert_not_called()
        self.cloud.launch_batch.assert_not_called()
        self.assertEqual(dev.load(path)["stage"], "quoted")

    def test_fio_topology_and_validation(self):
        s = dev.spec_from(self.args("--experiment", "fio-rdma", "--role", "client=3@ecs.c9i.large", "--param", "rounds=2"))
        self.assertEqual(s["roles"]["client"]["count"], 3)
        self.assertTrue(s["roles"]["client"]["erdma"])
        self.assertEqual([x["name"] for x in s["steps"] if x["name"].startswith("run-")],
                         ["run-rdma-1", "run-tcp-1", "run-tcp-2", "run-rdma-2"])
        for args in (("--param", "rounds=0"), ("--param", "block_bytes=3"), ("--param", "unknown=1"),
                     ("--role", "client=4092@ecs.c9i.large"), ("--ttl-minutes", "25"),
                     ("--role", "client=3@ecs.c9i.large", "--param", "port=65535")):
            with self.subTest(args=args), self.assertRaises(ValueError):
                dev.spec_from(self.args("--experiment", "fio-rdma", *args))


class DevCloudTest(unittest.TestCase):
    def setUp(self):
        self.sku = "ecs.c9i.large"
        self.plan = dict(run="a"*32, profile="test", budget="5",
                         settings=dict(region="cn-hangzhou", zone="cn-hangzhou-b", resource_group="rg-test"),
                         spec=dict(roles=dict(client=dict(count=2, sku=self.sku, erdma=True)), boot_gib=40,
                                   ttl_minutes=60, image_id="image"))
        self.cloud = DevCloud(self.plan)
        self.cloud.api = Mock()
        self.cloud.require_available = Mock()

    def test_primary_eri_batch_and_deadline(self):
        self.assertEqual(list(batches(205)), [(0,100),(100,100),(200,5)])
        self.cloud.api.side_effect = [CloudError("DryRunOperation"), {"InstanceIdSets":{"InstanceIdSet":["i-1","i-2"]}}]
        network = dict(Subnet="private", Group="group")
        end = 1800000000
        self.assertEqual(self.cloud.launch_batch("client", 0, 2, network, end, True), [])
        self.assertEqual(self.cloud.launch_batch("client", 0, 2, network, end, False), ["i-1", "i-2"])
        dry, real = [c.kwargs for c in self.cloud.api.call_args_list]
        self.assertNotEqual(dry["ClientToken"], real["ClientToken"])
        self.assertEqual(real["NetworkInterface.1.NetworkInterfaceTrafficMode"], "HighPerformance")
        self.assertEqual(real["NetworkInterface.1.VSwitchId"], "private")
        self.assertNotIn("VSwitchId", real)
        self.assertEqual((real["InternetMaxBandwidthOut"], real["Amount"], real["MinAmount"]), (0, 2, 2))
        self.assertEqual(real["AutoReleaseTime"], dev.stamp(end))

    def test_binary_transfer_sends_identical_bounded_parts_to_both_nodes(self):
        contents = bytes(range(256)) * 235
        self.cloud.api.return_value = {"InvokeId": "accepted"}
        with tempfile.TemporaryDirectory() as root:
            archive = Path(root) / "tools.tar.gz"
            archive.write_bytes(contents)
            self.cloud.send_bundle(archive, {"client": [{"id": "c"}], "server": [{"id": "s"}]})
        parts = {}
        for call in self.cloud.api.call_args_list:
            self.assertEqual(call.args, ("ecs", "SendFile"))
            row = call.kwargs
            self.assertEqual((row["InstanceId.1"], row["InstanceId.2"]), ("c", "s"))
            self.assertLessEqual(len(row["Content"]), 32 * 1024)
            self.assertNotIn(row["Name"], parts)
            parts[row["Name"]] = base64.b64decode(row["Content"], validate=True)
        self.assertGreater(len(parts), 1)
        self.assertEqual(b"".join(parts[k] for k in sorted(parts)), contents)

    def test_transient_sendfile_reuses_token_but_denial_stops(self):
        hosts = {"client": [{"id": "c"}], "server": [{"id": "s"}]}
        self.cloud.api.side_effect = [CloudError("request failed"), {"InvokeId": "accepted"}]
        with tempfile.TemporaryDirectory() as root, patch("dev_cloud.time.sleep") as sleep:
            archive = Path(root) / "bin.tgz"
            archive.write_bytes(b"030")
            self.cloud.send_bundle(archive, hosts)
            first, second = self.cloud.api.call_args_list
            self.assertEqual(first, second)
            sleep.assert_called_once()
            self.cloud.api.reset_mock()
            self.cloud.api.side_effect = CloudError("Forbidden.RAM")
            with self.assertRaisesRegex(CloudError, "part 0: .*Forbidden"):
                self.cloud.send_bundle(archive, hosts)
            self.cloud.api.assert_called_once()

    def test_quote_fails_for_missing_driver_capability_or_over_budget(self):
        images = {"Images": {"Image": [{"ImageId": "image"}]}}
        def sku(eri):
            return {"InstanceTypes": {"InstanceType": [{"InstanceTypeId": self.sku, "EriQuantity":eri}]}}
        self.cloud.api.side_effect = [images,sku(0),images,sku(1),images,sku(1)]
        self.cloud.hourly_price = Mock(side_effect=[dev.money("9"),dev.money("1.20")])
        with self.assertRaisesRegex(CloudError,"RDMA interface"): self.cloud.quote()
        with self.assertRaisesRegex(CloudError,"budget"): self.cloud.quote()
        self.assertEqual(self.cloud.quote()["estimated_max_cny"], "1.26")


class FioTest(unittest.TestCase):
    def test_native_results_and_sweep_match_the_requested_operations(self):
        row = "    64  3000  10.0  68.0  16.0  16.2  0.9  19.9  24.0"
        self.assertEqual(rdma_link.native_result("send-lat", row), dict(iterations=3000, p50_us=16.0, p99_us=19.9))
        # Column two after the iteration count is the averaged bandwidth. The peak may be omitted by perftest.
        self.assertEqual(rdma_link.native_result("write-qd1", "65536 30000 0.0 10.92 0.020"),
                         dict(iterations=30000, gbps=10.92))
        for name, bad in (("send-lat", row.replace("19.9", "2.0")), ("write-qd1", "65536 1000 0 0 0"),
                          ("write-qd16", "could not connect"), ("send-lat", "64 0 10 20 12")):
            with self.assertRaises(ValueError):
                rdma_link.native_result(name, bad)
        orders = [rdma_link.cases(n, "send-depth") for n in (1, 2, 3)]
        self.assertEqual(len({order[0] for order in orders}), 3)
        for order in orders:
            self.assertCountEqual(order, ["fio-rdma-1", "fio-rdma-4", "fio-rdma-16", "fio-tcp"])
        for server in (True, False):
            args = rdma_link.command("fio-rdma-16", server, "172.27.0.8", 10020,
                                     dict(block_bytes=65536, size_mib=64), Path("sample.json"), "erdma_0")
            self.assertIn("--iodepth=16", args)
            self.assertIn("--verb=" + ("recv" if server else "send"), args)

    def test_reused_hosts_isolate_pass_ports_and_verification_receipts(self):
        from contextlib import chdir
        assigned = set()
        for number in range(1, 257):
            for round_number in (1, 2, 3):
                start = rdma_link.round_port(number, round_number)
                ports = set(range(start, start + 1 + len(rdma_link.cases(round_number))))
                self.assertFalse(ports & assigned)
                self.assertLess(max(ports), 32768)
                assigned.update(ports)
        env = {"KYTE_LAB_PASS": "2", "KYTE_LAB_HOSTS": '{"client":["a"],"server":["b"]}', "KYTE_LAB_ROLE": "client",
               "KYTE_LAB_STEP": "verify", "KYTE_LAB_PARAMS": '{"suite":"send-depth"}'}
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            for r in (1, 2, 3):
                cases = {name: {"ok": True, "peer_ok": True} for name in rdma_link.cases(r, "send-depth")}
                Path(f"pass-1-round-{r}.receipt").write_text(json.dumps({"cases": cases}))
            with self.assertRaisesRegex(FileNotFoundError, "pass-2-round-1.receipt"):
                rdma_link.main(env)
            self.assertEqual(rdma_link.main(dict(env, KYTE_LAB_PASS="1")), {"completed_cases": 12})

    def test_partial_bundle_never_extracts_and_bad_checksum_is_rejected(self):
        with tempfile.TemporaryDirectory() as root:
            from contextlib import chdir
            with chdir(root):
                parts = Path("parts")
                parts.mkdir()
                (parts / "part-00000").write_bytes(b"short")
                env = {"KYTE_LAB_BUNDLE_BYTES": "10", "KYTE_LAB_BUNDLE_SHA256": "0" * 64}
                with patch.object(rdma_link.time, "monotonic", side_effect=[0, 0, 101]), patch.object(rdma_link.time, "sleep"):
                    with self.assertRaisesRegex(RuntimeError, "incomplete"):
                        rdma_link.unpack(env)
                (parts / "part-00001").write_bytes(b"other")
                with self.assertRaisesRegex(ValueError, "SHA-256"):
                    rdma_link.unpack(env)
                self.assertFalse(Path("tools").exists())

    def test_report_and_verifier_reject_missing_or_unpaired_io(self):
        from contextlib import chdir
        with tempfile.TemporaryDirectory() as root:
            folder = Path(root)
            params = dict(suite="send-depth", size_mib=16)
            state = dict(run="r", spec={"params": params})
            (folder / "state.json").write_text(json.dumps(state))
            for n in (1, 2, 3):
                results = folder / "results" / f"round-{n}"
                results.mkdir(parents=True)
                for role in ("client", "server"):
                    cases = {name: {"ok": True, "peer_ok": True, "counters": {},
                                    "metrics": {"bytes": 16 << 20, "bandwidth_Bps": 125000000}}
                             for name in rdma_link.cases(n, "send-depth")}
                    receipt = dict(round=n, role=role, cases=cases)
                    (results / (role + "-0.json")).write_text(json.dumps({"output": receipt}))
                    if role == "client":
                        (folder / f"round-{n}.receipt").write_text(json.dumps(receipt))
            rows = rdma_report.samples(folder)
            self.assertEqual(len(rows), 12)
            self.assertEqual(rows[0]["gbps"], 1)
            env = {"KYTE_LAB_HOSTS": '{"client":["a"],"server":["b"]}', "KYTE_LAB_ROLE": "client",
                   "KYTE_LAB_STEP": "verify", "KYTE_LAB_PARAMS": json.dumps(params)}
            with chdir(root):
                self.assertEqual(rdma_link.main(env), {"completed_cases": 12})
                record = dev.load(Path("round-2.receipt"))
                record["cases"]["fio-rdma-4"]["peer_ok"] = False
                Path("round-2.receipt").write_text(json.dumps(record))
                with self.assertRaisesRegex(RuntimeError, "round 2 fio-rdma-4 failed"):
                    rdma_link.main(env)
            bad = folder / "results/round-2/server-0.json"
            entry = dev.load(bad)
            entry["output"]["cases"]["fio-rdma-4"]["metrics"]["bytes"] -= 1
            bad.write_text(json.dumps(entry))
            with self.assertRaisesRegex(ValueError, "partial fio-rdma-4"):
                rdma_report.samples(folder)

    def test_transport_pair_and_failed_measurement(self):
        cfg = {"block_bytes": 4096, "size_mib": 1}
        for engine in ("tcp", "rdma"):
            server = fio.job(engine, True, "", 18000, cfg, Path("out"))
            client = fio.job(engine, False, "172.27.0.2", 18000, cfg, Path("out"))
            self.assertTrue({"--size=1048576","--bs=4096","--iodepth=1","--port=18000"} <= set(server) & set(client))
            self.assertIn("--ioengine=" + ("rdma" if engine == "rdma" else "net"), client)
            self.assertIn("--verb=recv" if engine == "rdma" else "--ioengine=netsplice", server)
        active = "link erdma_0/1 state ACTIVE physical_state LINK_UP netdev eth0"
        self.assertEqual(fio.active_eri(active, "1 HCA found: erdma_0", "eth0"), "erdma_0")
        with self.assertRaises(RuntimeError):
            fio.active_eri(active.replace("ACTIVE", "DOWN") + "\nlink rxe0/1 state ACTIVE netdev eth0", "erdma_0 rxe0", "eth0")
        with self.assertRaises(RuntimeError): fio.active_eri(active, "erdma_0", "eth1")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "client.json"
            stats = dict(io_bytes=1<<20, iops=8, bw_bytes=32768, lat_ns={"percentile":{"99.000000":2000}})
            row = {"error":0,"write":stats}
            def write():
                path.write_text("fio: waiting for connection\n"+json.dumps({"fio version":"fio-3","jobs":[row]}))
            write()
            self.assertEqual(fio.measurement(path, "write", cfg)["p99_us"], 2)
            stats["io_bytes"] -= 1
            write()
            with self.assertRaises(RuntimeError): fio.measurement(path, "write", cfg)
            stats["io_bytes"] += 1
            row["error"] = 5
            write()
            with self.assertRaises(RuntimeError): fio.measurement(path, "write", cfg)


if __name__ == "__main__":
    unittest.main()
