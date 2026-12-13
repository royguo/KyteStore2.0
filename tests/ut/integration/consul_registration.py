"""Exercise the Coordinator registration protocol and retry boundary using a loopback Consul agent double."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import queue
import subprocess
import tempfile
import threading


def exercise(coordinator, scope, running, expect, wait_ready, apply_schema):
    requests = queue.Queue()
    accepting = threading.Event()

    class Agent(BaseHTTPRequestHandler):
        def do_PUT(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            response = 200 if accepting.is_set() else 503
            self.send_response(response)
            self.end_headers()
            requests.put((self.path, json.loads(body) if body else None, self.headers.get("X-Consul-Token"), response))

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Agent) as agent, tempfile.TemporaryDirectory() as temp:
        thread = threading.Thread(target=agent.serve_forever, daemon=True)
        thread.start()
        try:
            config = Path(temp) / "coordinator.yml"
            token = Path(temp) / "token"
            token.write_text("test-acl-token\n")
            config.write_text(f"cluster-id: {scope}\nlisten: 0.0.0.0\nport: 1\nadvertise-address: 127.0.0.1\n"
                              f"discovery-consul-url: http://127.0.0.1:{agent.server_port}\n"
                              f"discovery-service-name: integration-coordinator\ndiscovery-refresh-seconds: 1\n"
                              f"discovery-token-file: {token}\n")
            with running(coordinator, ready=False, arguments=["--config", config, "--listen=127.0.0.1", "--port=0"]) as port:
                expect(port, ["LIST", "", 1], 11)
                assert requests.empty(), "instance published before metastore readiness"
                apply_schema()
                wait_ready(port)
                endpoint = "127.0.0.1"
                path, body, acl, status = requests.get(timeout=5)
                assert (path, acl, status) == ("/v1/agent/service/register", "test-acl-token", 503)
                assert (body["Name"], body["Address"], body["Port"]) == ("integration-coordinator", endpoint, port)
                assert body["Meta"]["cluster_id"] == str(scope) and body["Check"]["TCP"] == f"{endpoint}:{port}"
                assert body["Check"]["DeregisterCriticalServiceAfter"]
                # A registry failure leaves the ready Coordinator callable through its configured address.
                expect(port, ["LIST", "", 1])
                accepting.set()
                assert requests.get(timeout=5) == (path, body, acl, 200)
            while True:
                path, payload, _, _ = requests.get(timeout=5)
                if payload is None:
                    assert path == "/v1/agent/service/deregister/" + body["ID"]
                    break
            # Provisioning can use the same file as serve, including all connection settings, in a clean environment.
            env = dict(os.environ)
            with config.open("a") as settings:
                for key in ("HOST", "PORT", "DATABASE", "USER", "PASSWORD", "TLS_CA"):
                    if (value := env.pop("KYTE_PG_" + key, None)) is not None:
                        settings.write(f"metastore-{key.lower().replace('_', '-')}: {json.dumps(value)}\n")
            env.pop("KYTE_COORDINATOR_CLUSTER_ID", None)
            subprocess.run([coordinator, "schema", "check", "--config", config], env=env, check=True, timeout=10)
            assert requests.empty(), "schema command published a Coordinator instance"
        finally:
            agent.shutdown()
            thread.join()
