"""Exercise cluster discovery and diagnostics through the installed HTTP and RPC protocols."""

from contextlib import contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
import socket
import subprocess
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import urlopen

from admin_dashboards import expand, verify_queries
from postgres_fixture import sql


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def response(url, timeout=3):
    try:
        resource = urlopen(url, timeout=timeout)
    except HTTPError as error:
        resource = error
    except (URLError, TimeoutError):
        return 0, "", {}
    with resource:
        return resource.status, resource.read().decode(), resource.headers


@contextmanager
def running(binary, config, path):
    with (path / "console.log").open("a") as log:
        process = subprocess.Popen([binary, "serve", "--config", config, "--state", path / "state"],
                                   stdout=log, stderr=subprocess.STDOUT)
        try:
            yield process
        except Exception:
            print((path / "console.log").read_text()[-2000:], flush=True)
            raise
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise
            if process.returncode:
                raise AssertionError((path / "console.log").read_text()[-1500:])


def verify_console(path, binary, coordinator_process, rpc_port, disks, ids, until, chunk_demo):
    port = free_port()
    uri = ("postgres://" + quote(os.environ["KYTE_PG_USER"], safe="") + ":" +
           quote(os.environ["KYTE_PG_PASSWORD"], safe="") + "@" + os.environ["KYTE_PG_HOST"] +
           ":" + os.environ["KYTE_PG_PORT"] + "/" + os.environ["KYTE_PG_DATABASE"] + "?sslmode=disable")
    config = path / "admin.json"
    args = ["--coordinator", f"127.0.0.1:{free_port()},127.0.0.1:{rpc_port}", "--listen", f"127.0.0.1:{port}",
            "--config", config]
    env = dict(os.environ, KYTE_ADMIN_PG=uri)
    if bundle := os.environ.get("KYTE_TEST_ADMIN_BUNDLE"):
        binary = Path(bundle) / "bin/kytestore-admin"
        prom, graf = free_port(), free_port()
        args.extend(["--monitoring", "--prometheus-port", str(prom), "--grafana-port", str(graf)])
    if bundle or os.environ.get("KYTESTORE_TEST_PROMETHEUS"):
        tool = (Path(bundle) / "monitoring/prometheus/promtool" if bundle else
                Path(os.environ["KYTESTORE_TEST_PROMETHEUS"]).with_name("promtool"))
        verify_queries(tool, path)
    subprocess.run([binary, "configure", *args], env=env, check=True)
    assert config.stat().st_mode & 0o777 == 0o600
    offline = subprocess.run([binary, "serve", "--config", config, "--dump-config=json"], check=True,
                             capture_output=True, text=True, timeout=5)
    assert uri not in offline.stdout + offline.stderr
    pg = {r["name"]: r for r in json.loads(offline.stdout)["settings"]}["pg"]
    assert pg["sensitive"] and pg["value"] == pg["requested"] == "configured (redacted)"
    origin = f"http://127.0.0.1:{port}"

    def overview(predicate):
        status, text, _ = response(origin + "/api/v1/cluster")
        if status == 200:
            view = json.loads(text)
            if predicate(view):
                return view
        return None

    with running(binary, config, path):
        view = until(lambda: overview(lambda v: v["live"] and len(v["samples"] or {}) == 4))
        assert view["catalog"]["cluster"] == "7411"
        local = response(origin + "/api/v1/config")[1]
        assert uri not in local and json.loads(local) == json.loads(offline.stdout)
        rows = view["catalog"]["targets"]
        assert {r["disk"] for r in rows if r["role"] == "cs"} == ids
        assert sorted(r["role"] for r in rows) == ["coordinator", "cs", "cs", "ms"]
        summary = json.loads(response(origin + "/api/v1/cluster?view=summary")[1])
        assert not summary["catalog"]["targets"] and summary["counts"]["nodes"] == 1
        nodes = json.loads(response(origin + "/api/v1/cluster?view=nodes")[1])
        assert nodes["matches"] == 1 and nodes["nodes"][0]["registered"] == 2
        admin_metrics = response(origin + "/metrics")[1]
        assert 'kytestore_admin_registered_targets{kyte_cluster="7411",kyte_role="cs"} 2' in admin_metrics
        assert 'kytestore_admin_registered_targets{kyte_cluster="7411",kyte_role="coordinator"} 1' in admin_metrics
        assert admin_metrics.count("kytestore_admin_disk_used_bytes{") == 2
        assert "Cluster overview" in response(origin + "/")[1]
        assert "Blob inspector" in response(origin + "/blobs")[1]
        # Exercise the real AdminServer -> MS management path. Only a live MS
        # may report absence. An offline directory must fail the same lookup.
        lookup = origin + "/api/v1/blobs/inspect?namespace_id=1&name=nested%2Fmissing%2Bblob"
        assert response(lookup)[0] == 404
        assert response(lookup + "&slot=0")[0] == 400
        assert response(origin + "/api/v1/blobs/inspect?id=00000000000000010001000000000001")[0] == 400
        page = json.loads(response(origin + "/api/v1/cluster?role=cs&offset=1")[1])
        assert page["matches"] == 2 and len(page["catalog"]["targets"]) == 1 and page["counts"]["cs"] == 2
        assert response(origin + "/api/v1/cluster?offset=-1")[0] == 400
        assert {json.loads(response(origin + "/api/v1/process/cs/" + disk + "/status")[1])["disk_id"]
                for disk in ids} == ids
        # The real MS and CS heartbeat every second. Even the default 30 s
        # sampling interval must keep their short management leases reachable.
        renewed = until(lambda: overview(lambda v: v["catalog"]["at"] != view["catalog"]["at"]), 8)
        assert renewed["live"] and renewed["counts"]["sampled_disks"] == 2
        assert len(json.loads(response(origin + "/api/v1/prometheus/targets")[1])) == 4
        source = origin + f"/api/v1/process/coordinator/127.0.0.1:{rpc_port}"
        assert "cluster-id" in response(source + "/config")[1]
        details = json.loads(response(source + "/config-details")[1])
        assert {r["name"]: r for r in details["settings"]}["cluster-id"]["value"] == "7411"
        assert "kytestore_coordinator_ready" in response(source + "/metrics")[1]
        assert "replacement" in response(source + "/logs")[1]
        assert response(source + "/logs?before=cursor&instance=old")[0] == 409
        assert response(source + "/delete")[0] == 404
        sd = json.loads(response(origin + "/api/v1/prometheus/targets")[1])
        assert sorted(group["labels"]["kyte_role"] for group in sd) == ["coordinator", "cs", "cs", "ms"]
        for group in sd:
            target = "http://" + group["targets"][0] + "/metrics?"
            assert response(target + urlencode({"instance": group["labels"]["__param_instance"]}))[0] == 200
            assert response(target + "instance=old")[0] == 409
        if bundle:
            until(lambda: response(origin + "/grafana/api/health")[0] == 200, 120)
            def dashboard(slug):
                status, body, _ = response(origin + "/grafana/api/dashboards/uid/kytestore-" + slug)
                return json.loads(body)["dashboard"] if status == 200 else None

            boards = {s: until(lambda: dashboard(s), 60) for s in ("cluster", "disks", "health", "control", "kitecache", "neofs")}
            assert sql(os.environ, "SELECT count(*) FROM data_source WHERE uid='kytestore-prometheus'") == "1"
            def prom_query(expr, starting=False):
                query = f"http://127.0.0.1:{prom}/api/v1/query?" + urlencode({"query": expr})
                status, body, _ = response(query)
                if starting and status in (0, 503):
                    return []
                assert status == 200, (expr, status, body)
                payload = json.loads(body)
                assert payload["status"] == "success", (expr, payload)
                return payload["data"]["result"]

            def four_scrapes():
                series = prom_query('sum(up{job="kytestore"})', starting=True)
                return series and series[0]["value"][1] == "4"

            until(four_scrapes, 90)
            def scalar(expr):
                series = prom_query(expr)
                return float(series[0]["value"][1]) if len(series) == 1 else None

            def expression(slug, title, idx=0, **filters):
                panel = next(p for p in boards[slug]["panels"] if p["title"] == title)
                return expand(panel["targets"][idx]["expr"], **filters)

            until(lambda: scalar(expression("cluster", "Capacity sample coverage")) == 100, 90)
            assert scalar(expression("disks", "Usable capacity distribution")) == 2
            assert scalar(expression("disks", "Usable capacity distribution", disk=next(iter(ids)))) == 1
            assert {r["metric"]["kyte_disk"] for r in prom_query(expression("disks", "Most utilized disks"))} == ids
            assert {r["metric"]["kyte_disk"] for r in prom_query(expression("disks", "Headroom to the configured write stop"))} == ids
            # Take a counter baseline before the demo issues successful and rejected RPCs to one real CS.
            target = next(row for row in rows if row["role"] == "cs")
            read_count = 'kytestore_chunkserver_completed_total{job="kytestore",operation="read",kyte_disk="' + target["disk"] + '"}'
            until(lambda: scalar(read_count) == 0, 60)
            subprocess.run([chunk_demo, "smoke", target["rpc"].rsplit(":", 1)[1]], check=True, timeout=45)

            def observed_errors():
                errors = prom_query(expression("cluster", "Read and append error rate", disk=target["disk"]))
                return {s["metric"]["operation"] for s in errors if 0 < float(s["value"][1]) < 100} == {"read", "append"}

            until(observed_errors, 90)
            # Compare the actual per-disk heatmap queries with the smoke workload.
            # Two 2 KiB appends and one 64 KiB append succeed. A stale append fails.
            for title in ("Read RPC", "Append RPC", "Backend read", "Backend write"):
                rows_by_size = prom_query(expression("disks", title + " size distribution", disk=target["disk"]))
                # Prometheus 3 normalizes integer bucket labels to OpenMetrics floats.
                rates = {float(row["metric"]["le"]): float(row["value"][1]) for row in rows_by_size}
                total = rates[float("inf")]
                assert total > 0 and rates[69632] <= rates[73728] <= total, rates
                if title == "Append RPC":
                    assert rates[1024] == 0 < rates[2048] < rates[65536] == total, rates
            assert scalar(expression("disks", "Logical Chunk allocation", 1, disk=target["disk"])) > 0
            # The exporter starts a latency histogram on the first observation.
            # Exercise the disk again after Prometheus has captured that baseline.
            subprocess.run([chunk_demo, "verify", target["rpc"].rsplit(":", 1)[1]], check=True, timeout=45)
            until(lambda: overview(lambda v: v["performance"] and
                                   v["performance"]["operations"]["read"].get("p99", 0) > 0), 90)
            for slug, board in boards.items():
                variables = {"service", "endpoint"} if slug == "control" else {"node", "disk"}
                if slug == "neofs":
                    variables = {"fs_host", "fs_cluster", "fs_namespace", "filesystem", "nm"}
                if slug == "kitecache":
                    variables = {"cache_host", "namespace", "shard", "sdk"}
                assert {v["name"] for v in board["templating"]["list"]} == variables
                for panel in board["panels"]:
                    for target in panel["targets"]:
                        prom_query(expand(target["expr"]))
            capacity = prom_query('kytestore_chunkserver_disk_usable_bytes{kyte_role="cs",kyte_cluster="7411"}')
            assert {row["metric"]["kyte_disk"] for row in capacity if float(row["value"][1]) > 0} == ids
            assert len({row["metric"]["kyte_node"] for row in capacity}) == 1
            queues = prom_query('kytestore_chunkserver_queue_depth{kyte_role="cs"}')
            assert {row["metric"]["kyte_disk"] for row in queues} == ids
            proxy = origin + "/grafana/api/datasources/proxy/uid/kytestore-prometheus/api/v1/query?"
            assert json.loads(response(proxy + urlencode({"query": 'sum(up{job="kytestore"})'}))[1])["data"]["result"]
        if browser := os.environ.get("KYTE_TEST_DASHBOARD_BROWSER"):
            from cluster_admin_browser import verify_admin_browser
            verify_admin_browser(browser, origin, rows, bool(bundle))
        victim = disks[0].serving()["disk_id"]
        disks[0].stop()
        def expired(v):
            return any(r.get("disk") == victim and datetime.fromisoformat(r["expires"]) <= datetime.fromisoformat(v["now"]) for r in v["catalog"]["targets"])
        until(lambda: overview(expired))
        def observed_loss():
            metrics = response(origin + "/metrics")[1].splitlines()
            return any(line.startswith("kytestore_admin_disk_lease_losses_total{") and
                       f'kyte_disk="{victim}"' in line and line.endswith(" 1") for line in metrics)

        until(observed_loss)
        assert response(origin + "/api/v1/process/cs/" + victim + "/logs")[0] == 503
        if bundle:
            until(lambda: scalar(expression("cluster", "Expired disk leases")) == 50, 90)
            assert scalar(expression("cluster", "Capacity sample coverage")) == 50
            assert scalar(expression("disks", "Usable capacity distribution", disk=victim)) is None
            print("PASS six provisioned dashboards, successful and rejected read/append traffic, "
                  "two registered disks and 50% capacity coverage after one lease expired")
        assert sql(os.environ, "SELECT count(*) FROM kyte_admin.catalog_v1") == "1"

    # Restart on a saved catalog with its only live discovery seed offline.
    coordinator_process.stop()
    # The public name must not change the role code persisted in the directory.
    assert sql(os.environ, "SELECT snapshot #>> '{targets,0,role}' FROM kyte_admin.catalog_v1") == "rs"
    with running(binary, config, path):
        view = until(lambda: overview(lambda v: v["catalog"]["cluster"] == "7411" and not v["live"]))
        assert sorted(t["role"] for t in view["catalog"]["targets"]) == ["coordinator", "cs", "cs", "ms"]
        admin_metrics = response(origin + "/metrics")[1]
        assert 'kytestore_admin_inventory_live{kyte_cluster="7411"} 0' in admin_metrics
        assert 'kytestore_admin_registered_targets{kyte_cluster="7411",kyte_role="cs"} 2' in admin_metrics
        assert "kytestore_admin_disk_lease_live{" not in admin_metrics
        assert json.loads(response(origin + "/api/v1/prometheus/targets")[1]) == []
        assert response(lookup)[0] == 503
        assert response(origin + "/api/v1/process/cs/" + victim + "/logs")[0] == 503
