"""Exercise operator tools and the real fio SDK engine against a private loopback cluster."""
from contextlib import ExitStack
from pathlib import Path
import json
import os
import re
import secrets
import tempfile
from unittest.mock import patch
import subprocess
import sys
import time
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut/integration"))
from run_coordinator import TEST_CLUSTER_ID, call, membership_cs, running, wait_placement_disks


def run(*args, ok=True):
    p = subprocess.run(args, capture_output=True, text=True, timeout=45)
    assert (p.returncode == 0) == ok, (args, p.returncode, p.stdout[-1800:], p.stderr[-2000:])
    return p.stdout


def verify_fdb_trace_directory(repo):
    sys.path.insert(0, str(repo / "tools/bench_tool"))
    from metastore_ms_compare import fdb_server

    def launch(command, **kwargs):
        logs = Path(command[command.index("-L") + 1])
        (logs / "trace.xml").write_text("<Trace/>")
        raise InterruptedError("stop after opening the server trace")

    with tempfile.TemporaryDirectory() as disk, patch("subprocess.Popen", side_effect=launch):
        try:
            with fdb_server(Path(disk), "fdbserver", "fdbcli"):
                raise AssertionError("interrupted server launch succeeded")
        except InterruptedError:
            pass
        assert not list(Path(disk).iterdir()), "failed launch left a private FDB cluster behind"


def main(coordinator, ms, cs, blob, admin, *fio):
    from admin_package import verify
    from cs_bench_test import verify as verify_cs_bench
    repo = Path(__file__).resolve().parents[2]
    verify_fdb_trace_directory(repo)
    verify(repo)
    tools = Path(admin).parent
    field = tools / "bench_tool" if tools.name in ("bin", "tools") else tools
    verify_cs_bench(field / "cs_bench")
    run(coordinator, "schema", "apply", f"--cluster-id={TEST_CLUSTER_ID}")
    with ExitStack() as stack:
        token = Path(stack.enter_context(tempfile.TemporaryDirectory())) / "admin"
        token.write_text(secrets.token_hex(16))
        stack.enter_context(patch.dict(os.environ, KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE=str(token)))
        port = stack.enter_context(running(coordinator))
        seeds = os.environ["KYTE_COORDINATOR_ENDPOINTS"] = f"127.0.0.1:{port}"
        arg = "--coordinator-endpoints=" + seeds
        run(ms, "schema", "apply", arg)
        meta = subprocess.Popen([ms, "serve", "--port=0", arg], stdout=subprocess.DEVNULL)
        def stop_ms():
            meta.terminate()
            assert meta.wait(timeout=10) == 0
        stack.callback(stop_ms)
        deadline = time.monotonic() + 15
        while not (endpoints := call(port, ["DISCOVER", "", 0, 64])[7]):
            assert meta.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        disk_process = stack.enter_context(ExitStack())
        _, wait = disk_process.enter_context(membership_cs(cs, seeds))
        node, disk = wait(r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})")
        wait_placement_disks(port, {(node, disk)}, lambda: None)
        cs_port, = wait(r"listening 127\.0\.0\.1:(\d+)")
        endpoint = os.environ["KYTE_CS_ENDPOINT"] = f"127.0.0.1:{cs_port}"
        target = ("--node-id", node, "--disk-id", disk)
        assert endpoint in run(admin, "disk", *target)
        run(admin, "disk", "--node-id", node, "--disk-id", "f"*32, ok=False)
        assert "health=ok" in run(admin, "health", "--min-writable", "1")
        assert "health=degraded" in run(admin, "health", "--min-writable", "2", ok=False)
        aiops = tools.parent / "aiops/aiops" if tools.name in ("bin", "tools") else Path(__file__).resolve().parents[2] / "tools/aiops/aiops.py"
        health = json.dumps(dict(version=1, action="health", args={}))
        assert "health" in json.loads(run(aiops, "capabilities"))["actions"]
        assert run(aiops, "plan", health).strip() == json.dumps(json.loads(health), sort_keys=True)
        assert "health=ok" in run(aiops, "run", health, "--tools-dir", tools, "--coordinator", seeds)
        run(aiops, "plan", '{"version":1,"action":"chunk-repair","args":{}}', ok=False)
        run(aiops, "plan", '{"version":1,"action":"health","args":{"--coordinator":"injected"}}', ok=False)
        with tempfile.TemporaryDirectory() as tmp:
            adapter = Path(tmp) / "adapter"
            adapter.write_text("#!/usr/bin/env python3\nimport json,sys\nassert 'health' in json.load(sys.stdin)['capabilities']['actions']\nprint(" + repr(health) + ")\n")
            adapter.chmod(0o700)
            assert json.loads(run(aiops, "ask", "--adapter", adapter, "check cluster")) == json.loads(health)
        assert f"disk={disk} node={node}" in run(admin, "topology")
        policy = [admin, "disk-policy", "--disk", disk, "--ip", "127.0.0.1"]
        assert "mode=active revision=0" in run(*policy)
        run(*policy, "--node", "f" * 32, "--mode", "offline", ok=False)
        run(*policy, "--mode", "typo", ok=False)
        assert "mode=no-allocate revision=1" in run(*policy, "--mode", "no-allocate")
        assert f"disk={disk}" in run(admin, "disks", "--restricted", "1")
        assert "placement=0" in run(admin, "disks", "--limit", "1")
        assert "prior_lease_remaining_us=0" in run(*policy, "--wait-ms", "5000")
        run(*policy, "--mode", "offline", "--revision", "0", ok=False)
        assert "mode=active revision=2" in run(*policy, "--mode", "active", "--revision", "1")
        # Coordinator commits the desired revision before the next CS heartbeat opens local Create admission.
        wait(rf"event=disk_policy_applied disk={disk} mode=active revision=2\b")
        wait_placement_disks(port, {(node, disk)}, lambda: None)
        assert f"after={disk}" in run(admin, "disks", "--limit", "1")
        assert run(admin, "disks", "--after", disk) == ""
        metrics = run(admin, "metrics", "--endpoint", "%s:%d" % endpoints[0])
        assert metrics.endswith("# EOF\n") and "kytestore_metaserver_physical_inflight_limit 128\n" in metrics
        assert "kytestore_metaserver_physical_peak_inflight_packets " in metrics
        run(admin, "metrics", "--endpoint", "127.0.0.1:1", ok=False)
        assert run(admin, "logs", "--file", __file__, "--bytes", "16") == Path(__file__).read_text()[-16:]
        run(admin, "logs", "--file", __file__, "--bytes", "0", ok=False)
        def create(name):
            value = run(blob, "create", "--name", name, "--capacity", "4194304", "--copies", "1").strip()
            assert re.fullmatch("[0-9a-f]{32}", value)
            return value
        first = create("tool/")
        second = create("tool/z")
        other = create("other")
        occupied = create("publish")
        move = [blob, "rename", "--id", other, "--name", "other", "--new-name", "publish"]
        run(*move, ok=False)
        run(*move, "--mode", "typo", ok=False)
        assert run(blob, "lookup", "--name", "publish").strip() == occupied
        run(*move, "--mode", "replace-existing")
        assert run(blob, "lookup", "--name", "publish").strip() == other
        run(blob, "stat", "--id", occupied, ok=False)
        run(blob, "link", "--id", first, "--name", "tool/link")
        ns = ("--namespace-id", "42")
        run(blob, "namespace-create", *ns, "--name", "orders", "--description", "Order events")
        scoped = run(blob, "create", *ns, "--name", "tool/z", "--capacity", "4096").strip()
        assert scoped != second and run(blob, "lookup", *ns, "--name", "tool/z").strip() == scoped
        assert run(blob, "list", *ns).splitlines() == [scoped + "\ttool/z", "has_more=0"]
        assert run(blob, "list", "--prefix", "tool/z", "--limit", "1").splitlines() == [second + "\ttool/z", "has_more=0"]
        run(blob, "namespace-rename", *ns, "--name", "billing")
        run(blob, "namespace-delete", *ns)
        registry = run(blob, "namespace-list", "--after-id", "41", "--limit", "1").splitlines()
        assert registry == ["id\tname\tsoft_deleted\tdescription", "42\tbilling\ttrue\tOrder%20events", "has_more=0"]
        run(blob, "create", *ns, "--name", "tool/late", "--capacity", "4096")
        run(blob, "namespace-create", "--namespace-id", "43", "--name", "billing", ok=False)
        assert run(blob, "list", "--prefix", "tool/", "--limit", "2").splitlines() == [
            first + "\ttool/", first + "\ttool/link", "has_more=1"]
        run(blob, "rename", "--id", first, "--name", "tool/link", "--new-name", "new-name")
        assert run(blob, "list", "--prefix", "tool/", "--after", "tool/link").splitlines() == [
            second + "\ttool/z", "has_more=0"]
        assert run(blob,"list","--prefix","absent") == "has_more=0\n"
        run(blob, "list", "--prefix", "tool/", "--after", "other", ok=False)
        run(blob, "list", "--limit", "257", ok=False)
        assert run(blob, "lookup", "--name", "new-name").strip() == first
        assert "readable_bytes=0" in run(blob, "check", "--id", first)
        metrics = run(admin, "metrics", "--endpoint", "%s:%d" % endpoints[0])
        assert metrics.count("# EOF\n") == 1 and len(metrics) < (1 << 24)
        # The catalog fast path and streamed read-map path both reach the same node-level counters.
        for operation in ("create_blob", "lookup_blob", "list_blobs", "open_read"):
            assert re.search(rf'kytestore_metaserver_rpc_requests_total\{{operation="{operation}",'
                             r'outcome="ok"\} [1-9]\d*\n', metrics), (operation, metrics)

        if fio:
            base = [fio[0], "--name=blob", "--filename=tool/z", "--size=64k", "--bs=4k",
                    "--iodepth=4", "--thread=1", "--output-format=json", "--verify=crc32c",
                    "--verify_state_save=0", "--verify_state_load=0"]
            def amount(direction, *opts):
                result = json.loads(run(*base, *opts))
                job = result["jobs"][0]
                assert job["error"] == 0 and job[direction]["io_bytes"] == 65536, job
            amount("write", "--rw=write", "--do_verify=0")
            assert "readable_bytes=65536" in run(blob, "check", "--id", second)
            amount("read", "--rw=randread")
            run(*base, "--rw=randwrite", ok=False)
            run(*base, "--rw=write", ok=False)
            assert "eof=65536" in run(blob,"stat","--id",second)
        if len(fio) == 2:
            chunk = "8800000011"
            flags = ["--name=chunk", "--filename=" + chunk, "--size=64k", "--bs=4k", "--iodepth=1",
                     "--thread=1", "--output-format=json", "--verify=crc32c", "--verify_state_save=0",
                     "--verify_state_load=0"]
            for rw in ("write", "randread"):
                report = json.loads(run(fio[1], *flags, "--rw=" + rw, *(["--do_verify=0"] if rw == "write" else [])))
                job, = report["jobs"]
                assert not job["error"] and job["write" if rw == "write" else "read"]["io_bytes"] == 65536
            info = json.loads(run(admin, "chunk-info", *target, "--chunk", chunk))
            assert info["observed_eof"] == 65536
            run(fio[1], *flags, "--rw=write", ok=False)
            run(fio[1], *flags, "--rw=randwrite", ok=False)
            run(admin, "chunk-repair", *target, "--chunk", chunk, "--kind", "pages", "--page-count", "0", ok=False)
            run(admin, "chunk-repair", *target, "--chunk", chunk, "--kind", "pages", "--first-page", "0", "--page-count", "1", ok=False)
            verified = json.loads(run(admin, "chunk-verify", *target, "--chunk", chunk, "--length", "65536"))
            assert verified["verified_bytes"] == 65536
            page = json.loads(run(admin,"inventory",*target,"--limit","1"))
            seen = []
            while True:
                seen.extend(unit["chunk_id"] for unit in page["units"])
                if page["done"]:
                    break
                cursor = [item for key in ("incarnation","position","ceiling") for item in ("--"+key,str(page[key]))]
                page = json.loads(run(admin,"inventory",*target,"--limit","1",*cursor))
            assert seen.count(int(chunk)) == 1 and len(set(seen)) == len(seen)
            run(admin,"inventory",*target,"--position","1",ok=False)
            run(admin,"inventory",*target,"--limit","129",ok=False)
        opts = ["--workers","2","--operations","3","--delay-us","25"]
        for name, mode, flags in (
                ("coordinator", "discover", []), ("coordinator", "heartbeat", ["--test-endpoint", "127.0.0.1:61000"]), ("ms", "create", []),
                ("cs", "append", ["--endpoint", endpoint, "--first-id", "8800000200", "--bytes", "4096"]),
                ("cs", "pread", ["--endpoint", endpoint, "--first-id", "8800000210", "--working-set", "4"]),
                ("blob", "pread", ["--working-set", "3", "--copies", "1", "--bytes", "4096", "--verify", "after", "--io-threads", "2"])):
            row = json.loads(run(field / (name + "_bench"), mode, *flags, *opts))
            assert row["successful"] == row["delayed"] == 6 and row["errors"] == 0, row
        row = json.loads(run(field / "coordinator_bench", "disks", "--fault-ppm", "1000000", *opts))
        assert row["successful"] == 0 and row["injected"] == 6
        run(blob,"unlink","--id",first,"--name","new-name")
        run(blob,"delete","--id",first)
        run(blob,"lookup","--name","tool/",ok=False)
        assert run(blob,"list","--prefix","tool/").splitlines() == [second+"\ttool/z","has_more=0"]
        if fio:
            # The metadata stays available. A missing sole copy must never be reported as readable.
            disk_process.close()
            run(blob, "check", "--id", second, ok=False)


if __name__ == "__main__":
    main(*sys.argv[1:])
