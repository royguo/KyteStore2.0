#!/usr/bin/env python3
"""Real ChunkServer HTTP/export/logging contract; optional real Prometheus ingestion."""
import ctypes
import http.client
import http.server
import json
import math
import os
from pathlib import Path
import re
import socket
import ssl
import struct
import subprocess
import sys
from aio_image import FRESH_DISK_START_SECONDS, SDK_CONTRACT_RATES, create_image, disk_args
import tempfile
import threading
import time
import urllib.parse


class Wire:
    library = ctypes.CDLL("libsnappy.so.1")
    library.snappy_uncompressed_length.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_size_t)]
    library.snappy_uncompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t)]

    @staticmethod
    def fields(data):
        pos = 0

        def integer():
            nonlocal pos
            value, shift = 0, 0
            while True:
                byte = data[pos]
                pos += 1
                value |= (byte & 127) << shift
                if byte < 128:
                    return value
                shift += 7
                assert shift < 70

        while pos < len(data):
            key = integer()
            kind = key & 7
            if kind == 0:
                value = integer()
            elif kind == 1:
                value = data[pos:pos + 8]
                pos += 8
            elif kind == 2:
                size = integer()
                value = data[pos:pos + size]
                pos += size
            else:
                raise AssertionError(f"unexpected protobuf wire type {kind}")
            yield key >> 3, value

    @classmethod
    def decode(cls, compressed):
        size = ctypes.c_size_t()
        assert cls.library.snappy_uncompressed_length(compressed, len(compressed), ctypes.byref(size)) == 0
        assert size.value <= 256 * 1024
        output = ctypes.create_string_buffer(size.value)
        assert cls.library.snappy_uncompress(compressed, len(compressed), output, ctypes.byref(size)) == 0
        result = []
        for number, series in cls.fields(output.raw[:size.value]):
            assert number == 1
            labels, samples = {}, []
            for field, value in cls.fields(series):
                if field == 1:
                    label = dict(cls.fields(value))
                    name, text = label[1].decode(), label[2].decode()
                    assert name not in labels and text
                    labels[name] = text
                elif field == 2:
                    sample = dict(cls.fields(value))
                    samples.append((sample.get(2, 0), struct.unpack('<d', sample.get(1, b'\0' * 8))[0]))
                else:
                    raise AssertionError(field)
            assert list(labels) == sorted(labels) and len(samples) == 1
            result.append((labels, *samples[0]))
        return result


class Receiver(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.records = []
        self.statuses = [503, 429, 204]
        self.status = 204
        self.delay = 0
        self.thread = threading.Thread(target=self.serve_forever, daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        self.shutdown()
        self.server_close()
        self.thread.join()


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        size = int(self.headers["Content-Length"])
        assert size <= 256 * 1024 and self.path == "/api/v1/write"
        body = self.rfile.read(size)
        assert self.headers["Content-Type"] == "application/x-protobuf"
        assert self.headers["Content-Encoding"] == "snappy"
        assert self.headers["X-Prometheus-Remote-Write-Version"] == "0.1.0"
        assert self.headers["User-Agent"].startswith("kytestore-metrics/")
        status = self.server.statuses.pop(0) if self.server.statuses else self.server.status
        self.server.records.append((time.monotonic(), body, status, dict(self.headers)))
        time.sleep(self.server.delay)
        try:
            self.send_response(status)
            self.send_header("Content-Length", "0")
            if status == 429:
                self.send_header("Retry-After", "1")
            self.end_headers()
        except (BrokenPipeError, ConnectionResetError):
            pass


class MetricsProcess:
    def __init__(self, server, binary, build):
        self.server_binary, self.binary = server, binary
        self.root = Path(tempfile.mkdtemp(prefix="metrics-process.", dir=build))
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("KYTE_")}
        self.env["KYTE_NODE_CONFIG_DIR"] = str(self.root / "node-config")
        self.process = None
        self.image = None
        self.counter = 0

    @staticmethod
    def wait(predicate, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.03)
        raise AssertionError("metrics condition timed out")

    def start(self, url="", extra=()):
        self.counter += 1
        disk = self.root / f"disk-{self.counter}"
        # The C client exercise creates four 64 MiB Chunks and three small units.
        self.image = create_image(disk, mib=384)
        self.log = self.root / f"server-{self.counter}.log"
        args = [self.server_binary, *disk_args(disk), *SDK_CONTRACT_RATES, "--format-spdk", "--metrics-interval-seconds=1", "--metrics-node=test-node",
                "--metrics-cluster=test-cluster", "--metrics-timeout-ms=200", "--chunk-meta-checkpoint-interval-us=0", *extra]
        if url:
            args.append("--metrics-remote-write-url=" + url)
        with self.log.open("w") as output:
            self.process = subprocess.Popen(args, stdout=output, stderr=subprocess.STDOUT, env=self.env)

        def ready():
            text = self.log.read_text()
            assert self.process.poll() is None, text
            port = re.search(r"listening 127\.0\.0\.1:(\d+)", text)
            admin = re.search(r"admin 127\.0\.0\.1:(\d+)", text)
            if port and admin:
                self.port, self.admin = port[1], int(admin[1])
                return True
        try:
            self.wait(ready, FRESH_DISK_START_SECONDS)
        except AssertionError as exc:
            raise AssertionError(f"CS did not become ready during format\n{self.log.read_text()[-4096:]}") from exc
        self.wait(self.snapshot_ready)

    def snapshot_ready(self):
        c = http.client.HTTPConnection("127.0.0.1", self.admin, timeout=3)
        c.request("GET", "/metrics")
        response = c.getresponse()
        response.read()
        c.close()
        assert response.status in (200, 503)
        return response.status == 200

    def stop(self):
        if self.process is not None:
            self.process.terminate()
            try:
                assert self.process.wait(timeout=8) == 0, self.log.read_text()
            finally:
                if self.process.poll() is None:
                    self.process.kill()
                    self.process.wait()
                self.process = None
        # Each telemetry scenario formats its own disk. Keep its logs and
        # release the backing blocks as soon as the last server using it exits.
        if self.image is not None:
            self.image.unlink()
            self.image = None

    def request(self, path="/metrics", body=None, status=200):
        c = http.client.HTTPConnection("127.0.0.1", self.admin, timeout=3)
        c.request("PUT" if body is not None else "GET", path, body=body,
                  headers={"Content-Type": "application/x-www-form-urlencoded"} if body else {})
        r = c.getresponse()
        text = r.read().decode()
        c.close()
        assert r.status == status, (r.status, text)
        if path == "/metrics" and status == 200:
            assert r.getheader("Content-Type") == "application/openmetrics-text; version=1.0.0; charset=utf-8"
            assert text.endswith("# EOF\n")
        return text

    def metric(self, name):
        text = self.request()
        match = re.search(r"^" + name + r"\{[^\n]*\} ([^\n]+)$", text, re.M)
        assert match, name
        return float(match[1])

    def exercise(self):
        subprocess.run([self.binary, "--case", "client_c", self.port], check=True, timeout=10,
                       stdout=subprocess.DEVNULL)

    def local_and_retry(self):
        receiver = Receiver()
        receiver.start()
        try:
            token = self.root / "token"
            token.write_text("test-token\n")
            self.start(f"http://127.0.0.1:{receiver.server_port}/api/v1/write",
                       ["--metrics-bearer-token-file=" + str(token)])
            self.wait(lambda: len(receiver.records) >= 3)
            records = receiver.records[:3]
            assert [r[2] for r in records] == [503, 429, 204]
            assert records[0][1] == records[1][1] == records[2][1], "retry mutated the original sample"
            assert records[2][0] - records[1][0] >= 0.95
            for record in records:
                assert record[3]["Authorization"] == "Bearer test-token"
            series = Wire.decode(records[0][1])
            trim = [(labels, value) for labels, _, value in series
                    if labels["__name__"].startswith("kytestore_chunkserver_trim_")]
            # Six fixed series and nine histogram series must exist before the first Trim.
            assert len(trim) == 15 and all(value == 0 for _, value in trim)
            assert 100 < len(series) <= 586 + 1 + 2 * 13 + len(trim)
            assert sum(labels["__name__"] == "kytestore_chunkserver_reclaim_unmapped_bytes_total"
                       for labels, _, _ in series) == 1
            assert all(labels["instance"] == "test-node" for labels, _, _ in series)
            assert len({stamp for _, stamp, _ in series}) == 1
            receiver.delay = 0.5  # Greater than the configured 200 ms transfer deadline.
            self.wait(lambda: self.metric("kytestore_metrics_last_http_status") == 0)
            # Real C SDK IO remains usable while the telemetry response stalls.
            self.exercise()
            receiver.delay = 0
            self.wait(lambda: self.metric("kytestore_chunkserver_chunk_journal_sn") > 0)
            self.wait(lambda: "metrics_operation" in self.log.read_text())
            text = self.log.read_text()
            for key in ("metrics_summary", "metrics_operation", "metrics_resources", "metrics_delivery", "metrics_metadata"):
                assert key in text, key
            assert not re.search(r"metrics_operation [^\n]* requests=0 completed=0 failed=0 io_bytes=0 ", text)
            assert re.search(r"metrics_metadata [^\n]* broken_readonly=\d+ broken_not_available=\d+ ", text)
            assert 0 < self.metric("kytestore_chunkserver_metadata_bytes") <= self.metric("kytestore_chunkserver_metadata_byte_limit")
            assert self.metric("kytestore_chunkserver_metadata_records") <= self.metric("kytestore_chunkserver_metadata_record_limit")
            assert "test-token" not in text
            assert self.metric("kytestore_metrics_send_successes_total") >= 1
            # A period-only update must not reset admission. Mixed updates are atomic.
            self.request("/config", "max_control_qps=123&metrics_interval_seconds=0", 400)
            assert "max_control_qps=123 " not in self.request("/config")
            self.request("/config", "metrics_interval_seconds=3")
            before = self.log.read_text().count("metrics_summary")
            time.sleep(1.2)
            assert self.log.read_text().count("metrics_summary") == before
            self.wait(lambda: self.log.read_text().count("metrics_summary") > before, 4)
            self.request("/config", "metrics_interval_seconds=1")
            # Shrinking the interval also shrinks the freshness window. The
            # previous 3-second snapshot may expire before the next publication.
            self.wait(self.snapshot_ready, 3)
            # Backpressure must bound retained snapshots and keep logging/scraping alive.
            skipped_before = self.metric("kytestore_metrics_queue_skips_total")
            receiver.status = 503
            self.wait(lambda: self.metric("kytestore_metrics_queue_skips_total") > skipped_before, 15)
            assert self.metric("kytestore_metrics_queue_snapshots") <= 4
            assert self.metric("kytestore_metrics_queue_capacity") == 4
            assert self.metric("kytestore_metrics_queue_peak") == 4
            assert self.metric("kytestore_metrics_queue_oldest_seconds") >= 1
            assert self.metric("kytestore_metrics_snapshot_queue_depth") <= 4
            assert self.metric("kytestore_memory_used_bytes") < self.metric("kytestore_memory_budget_bytes")
            # The remote queue may already contain snapshots when 503 responses start.
            # Observe five local publications independently of when the first queue skip occurs.
            self.wait(lambda: self.log.read_text().count("metrics_summary") >= before + 5, 10)
            # Permanent rejections retire each batch rather than retrying forever.
            receiver.status = 400
            self.wait(lambda: self.metric("kytestore_metrics_permanent_failures_total") > 0, 20)
            receiver.status = 204
            self.wait(lambda: self.metric("kytestore_metrics_queue_snapshots") <= 1, 10)
            self.stop()
            self.wait(lambda: any(math.isnan(v) for _, _, v in Wire.decode(receiver.records[-1][1])))
            stale = Wire.decode(receiver.records[-1][1])
            assert all(struct.pack('<d', value) == struct.pack('<Q', 0x7ff0000000000002) for _, _, value in stale)
        finally:
            self.stop()
            receiver.stop()
        self.start()
        try:
            self.exercise()
            self.wait(lambda: "metrics_summary" in self.log.read_text())
            assert self.metric("kytestore_metrics_send_attempts_total") == 0
            assert "metrics_interval_seconds=1" in self.request("/config")
        finally:
            self.stop()
        print("PASS Remote Write/Snappy/protobuf, immutable retries, 429 backoff, bounded queue, 4xx retirement, interval updates, local logs and stale markers")

    def tls(self):
        cert, key = self.root / "cert.pem", self.root / "key.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                        "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                        "-keyout", str(key), "-out", str(cert)], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        receiver = Receiver()
        receiver.statuses = []
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        receiver.socket = context.wrap_socket(receiver.socket, server_side=True)
        receiver.start()
        try:
            self.start(f"https://127.0.0.1:{receiver.server_port}/api/v1/write", ["--metrics-ca-file=" + str(cert)])
            self.wait(lambda: self.metric("kytestore_metrics_send_successes_total") > 0)
            assert receiver.records
        finally:
            self.stop()
            receiver.stop()
        print("PASS HTTPS with configured CA and hostname verification enabled")

    def prometheus(self, binary):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        text_path = self.root / "client.openmetrics"
        client_env = dict(self.env, KYTESTORE_CLIENT_METRICS_TEXT=str(text_path))
        subprocess.run([self.binary, "--case", "client_metrics"], env=client_env, check=True, timeout=30,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        client_body = text_path.read_bytes()
        class ClientExposition(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "application/openmetrics-text; version=1.0.0; charset=utf-8")
                self.send_header("Content-Length", str(len(client_body)))
                self.end_headers()
                self.wfile.write(client_body)
        exporter = http.server.ThreadingHTTPServer(("127.0.0.1", 0), ClientExposition)
        exporter_thread = threading.Thread(target=exporter.serve_forever, daemon=True)
        exporter_thread.start()
        config = self.root / "prometheus.yml"
        config.write_text("global:\n  scrape_interval: 1s\nscrape_configs: []\n")
        with (self.root / "prometheus.log").open("w") as log:
            prom = subprocess.Popen([binary, "--config.file=" + str(config),
                "--storage.tsdb.path=" + str(self.root / "prom-data"),
                f"--web.listen-address=127.0.0.1:{port}", "--web.enable-remote-write-receiver", "--web.enable-lifecycle"],
                stdout=log, stderr=subprocess.STDOUT)

        def get(path):
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                c.request("GET", path)
                response = c.getresponse()
                return response.status, response.read()
            finally:
                c.close()

        def query(expression):
            status, body = get("/api/v1/query?" + urllib.parse.urlencode({"query": expression}))
            assert status == 200, (status, body)
            return json.loads(body)["data"]["result"]

        try:
            def ready():
                if prom.poll() is not None:
                    raise AssertionError((self.root / "prometheus.log").read_text())
                try:
                    status, body = get("/-/ready")
                except (OSError, http.client.HTTPException):
                    return False
                if status == 503:
                    return False
                assert status == 200, (status, body)
                return True
            self.wait(ready)
            self.start(f"http://127.0.0.1:{port}/api/v1/write")
            self.exercise()
            expression = 'kytestore_chunkserver_io_bytes_total{instance="test-node",operation="append"}'
            self.wait(lambda: (values := query(expression)) and float(values[0]["value"][1]) > 0)
            assert query('kytestore_chunkserver_request_duration_seconds_bucket{operation="append",le="+Inf"}')
            self.stop()
            self.start()  # Pull independently; no double ingestion for one live node.
            config.write_text(f"global:\n  scrape_interval: 1s\nscrape_configs:\n  - job_name: test-pull\n    honor_labels: true\n    static_configs:\n      - targets: ['127.0.0.1:{self.admin}']\n  - job_name: sdk-test\n    static_configs:\n      - targets: ['127.0.0.1:{exporter.server_port}']\n")
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            c.request("POST", "/-/reload")
            response = c.getresponse()
            assert response.status == 200, response.read()
            response.read()
            c.close()
            self.exercise()
            self.wait(lambda: (values := query('up{job="test-pull"}')) and float(values[0]["value"][1]) == 1)
            self.wait(lambda: (values := query('up{job="sdk-test"}')) and float(values[0]["value"][1]) == 1)
            values = query('kytestore_client_group_stage_duration_seconds_count{operation="append",stage="request_crc"}')
            assert len(values) == 1 and float(values[0]["value"][1]) == 1
            values = query('kytestore_client_request_stage_duration_seconds_bucket{operation="append",stage="total",le="+Inf"}')
            assert len(values) == 1 and float(values[0]["value"][1]) == 1
            self.wait(lambda: (values := query(expression)) and float(values[0]["value"][1]) > 0)
        finally:
            self.stop()
            prom.terminate()
            prom.wait(timeout=10)
            exporter.shutdown()
            exporter_thread.join(timeout=5)
            exporter.server_close()
        print("PASS real Prometheus Remote Write ingestion/PromQL and independent server/SDK OpenMetrics scrape")


if __name__ == "__main__":
    test = MetricsProcess(*sys.argv[1:])
    try:
        test.local_and_retry()
        test.tls()
        if os.environ.get("KYTESTORE_TEST_PROMETHEUS"):
            test.prometheus(os.environ["KYTESTORE_TEST_PROMETHEUS"])
        print(f"Metrics evidence: {test.root}")
    finally:
        test.stop()
