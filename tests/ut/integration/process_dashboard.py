"""Verify read-only process diagnostics with real RPC listeners, PostgreSQL and SPDK AIO."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from aio_image import create_image, disk_args, FRESH_DISK_START_SECONDS


def until(check, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.08)
    raise AssertionError(f"Timed out waiting for {check}")


class Process:
    def __init__(self, stack, path, binary, args):
        self.path = path
        self.log = stack.enter_context(path.open("w"))
        self.child = subprocess.Popen([binary, *args, "--dashboard-port=0"], stdout=self.log, stderr=subprocess.STDOUT)
        stack.callback(self.stop)
        self.http = self.match(r"dashboard_ready role=\w+ address=127\.0\.0\.1 port=(\d+)")

    def stop(self):
        self.child.terminate()
        try:
            assert self.child.wait(timeout=12) == 0
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait()
            raise

    def match(self, pattern):
        def check():
            output = self.path.read_text(errors="replace")
            assert self.child.poll() is None, output[-4000:]
            match = re.search(pattern, output)
            return int(match[1]) if match else None

        return until(check, FRESH_DISK_START_SECONDS)

    def get(self, route, code=200, method="GET", pending=None):
        try:
            response = urlopen(Request(f"http://127.0.0.1:{self.http}{route}", method=method), timeout=3)
        except HTTPError as error:
            response = error
        with response:
            if response.status == pending:
                return None
            data = response.read().decode()
            assert response.status == code, (route, response.status, data[:300])
            return json.loads(data) if "application/json" in response.headers["Content-Type"] else data

    def serving(self):
        def check():
            view = self.get("/api/status")
            return view if view["phase"] == "serving" else None

        return until(check)


def main(coordinator, ms, cs, console):
    with tempfile.TemporaryDirectory(dir=os.environ.get("KYTE_TEST_DATA")) as tmp, ExitStack() as stack:
        path = Path(tmp)
        # The offline probes must work before schema creation. Credentials must never appear in any output.
        marker = "private-credential-probe"
        for binary, option in [(coordinator, "--cluster-id=7411"), (ms, "--coordinator-endpoints=127.0.0.1:1")]:
            for action in ("--generate-config", "--help", "--check-config", "--dump-config", "--dump-config=json"):
                probe = subprocess.run([binary, option, action], capture_output=True, text=True, timeout=10,
                                       env=dict(os.environ, KYTE_PG_PASSWORD=marker))
                assert probe.returncode == 0 and marker not in probe.stdout + probe.stderr, action
                if action == "--dump-config=json":
                    values = {r["name"]: r for r in json.loads(probe.stdout)["settings"]}
                    assert values["metastore-password"]["sensitive"]
                    assert values["metastore-password"]["source"] == "environment"
        history = path / "operator.log"
        history.write_text("".join(f"line {i}\n" for i in range(250)))
        coordinator_process = Process(stack, path / "coordinator.log", coordinator,
                       ["serve", "--port=0", "--cluster-id=7411", f"--dashboard-log-file={history}"])
        port = coordinator_process.match(r"listening 127\.0\.0\.1 (\d+)")
        seed = f"--coordinator-endpoints=127.0.0.1:{port}"
        meta = Process(stack, path / "ms.log", ms,
                       ["serve", "--port=0", seed, "--heartbeat-interval-seconds=1", "--physical-workers=4", "--physical-claim-workers=8"])
        assert coordinator_process.get("/api/status")["phase"] == "waiting for metastore schema"
        assert meta.get("/api/status")["phase"].startswith("waiting")
        for p in (coordinator_process, meta):
            assert "Earlier entries" in p.get("/dashboard")
            p.get("/api/config", 405, "POST")
            p.get("/absent", 404)
            assert p.get("/metrics").endswith("# EOF\n")
        page = coordinator_process.get("/api/logs")
        assert page["text"].splitlines() == [f"line {i}" for i in range(150, 250)]
        before = page["before"]
        with history.open("a") as log:
            log.write("new tail\n")
        second = coordinator_process.get("/api/logs?before=" + before)
        assert second["text"].splitlines() == [f"line {i}" for i in range(50, 150)]
        assert coordinator_process.get("/api/logs?before=" + second["before"])["text"].splitlines() == [f"line {i}" for i in range(50)]
        assert coordinator_process.get("/api/logs")["text"].endswith("new tail\n")
        history.rename(path / "old.log")
        history.write_text("replacement\n")
        assert coordinator_process.get("/api/logs?before=" + before, 409)
        assert coordinator_process.get("/api/logs")["text"] == "replacement\n"
        assert meta.get("/api/logs")["source"] == "file"
        subprocess.run([coordinator, "schema", "apply", "--cluster-id=7411"], check=True, timeout=15)
        coordinator_view = coordinator_process.serving()
        assert coordinator_view["queues"][0][0:2] == ["Busy RPC workers", "Control RPC listener threads"]
        subprocess.run([ms, "schema", "apply", seed], check=True, timeout=25)
        ms_view = meta.serving()
        assert any(q[0] == "Physical RPC" and q[3] == 4 for q in ms_view["queues"])
        physical = {r[0]: r for r in meta.get("/api/config")}["physical-max-inflight"]
        details = meta.get("/api/config/details")
        assert details["version"] == 1
        workers = {r["name"]: r for r in details["settings"]}["physical-claim-workers"]
        assert workers["requested"] == "8" and workers["value"] == "4" and workers["reason"] == "physical-max-inflight"
        assert physical[1:3] == ["4", "command-line"]
        assert ms_view["rss_bytes"] > 0 and ms_view["threads"] > 1
        rows = {r[0]: r for r in coordinator_process.get("/api/config")}
        assert rows["cluster-id"][1:] == ["7411", "command-line", False]
        assert rows["metastore-password"][1] in ("unset", "configured (redacted)")
        password = {r["name"]: r for r in coordinator_process.get("/api/config/details")["settings"]}["metastore-password"]
        assert password["sensitive"] and password["requested"] in (None, "unset", "configured (redacted)")
        assert rows["metastore-host"][2] == "environment"
        # Two disks deliberately share both node identity and Prometheus instance label.
        disks = []
        ids = set()
        node_ids = set()
        for i in range(2):
            data = path / f"data{i}"
            create_image(data, 128)
            args = [*disk_args(data), "--format-spdk", "--spdk-chunk-mib=8", f"--node-config-dir={path / 'node'}", seed, "--heartbeat-interval-seconds=1",
                    "--metrics-node=same-host", "--metrics-interval-seconds=1"]
            disks.append(Process(stack, path / f"cs{i}.log", cs, args))
        for disk in disks:
            view = disk.serving()
            assert view["usable_bytes"] == view["free_bytes"] + view["used_bytes"] and view["usable_bytes"] > 0
            assert view["logical_bytes"] == 0 and any(q[0] == "I/O outstanding" for q in view["queues"])
            ids.add(view["disk_id"])
            node_ids.add(view["node_id"])
            for line in until(lambda: disk.get("/metrics", pending=503)).splitlines():
                if not line.startswith("#"):
                    assert f'disk_id="{view["disk_id"]}"' in line and 'instance="same-host"' in line
            admin = disk.match(r"admin 127\.0\.0\.1:(\d+)")
            update = Request(f"http://127.0.0.1:{admin}/config", b"read_mib_per_second=75", method="PUT",
                             headers={"Content-Type": "application/x-www-form-urlencoded"})
            with urlopen(update, timeout=3) as response:
                assert response.read().startswith(b"OK")
            rows = {r[0]: r for r in disk.get("/api/config")}
            live = {r["name"]: r for r in disk.get("/api/config/details")["settings"]}["read-mib-per-second"]
            assert live["value"] == "75" and live["source"] == "runtime" and live["dynamic"]
            assert rows["read-mib-per-second"][1:] == ["75", "runtime", True]
            assert rows["dashboard-bound-port"][1] == str(disk.http) and rows["admin-bound-port"][1] == str(admin)
        assert len(ids) == 2 and len(node_ids) == 1 and all(ids) and all(node_ids)
        if browser := os.environ.get("KYTE_TEST_DASHBOARD_BROWSER"):
            from process_dashboard_browser import verify_browser
            verify_browser(browser, coordinator_process, meta, disks[0], history)
        from cluster_admin import verify_console
        verify_console(path, console, coordinator_process, port, disks, ids, until, Path(cs).with_name("kyte_chunk_demo"))


if __name__ == "__main__":
    main(*sys.argv[1:])
