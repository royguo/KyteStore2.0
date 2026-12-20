#!/usr/bin/env python3
"""SPDK AIO reliability tests with an independent byte oracle and process restarts."""
import hashlib
import concurrent.futures
import contextlib
import json
import mmap
import os
from pathlib import Path
import random
import re
import select
import socket
import struct
import subprocess
import sys
import tempfile
import shutil
import signal
import time
import urllib.parse
import urllib.request
import urllib.error

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut/integration"))
from aio_image import FRESH_DISK_START_SECONDS

# Reuse the current wire codec. Its CRC implementation is independent of C++.
from crash import (SEAL_FIELDS, seal_fields, DATA_HEADER, HEADER, LAYOUT_VERSION, PAGE, PAYLOAD, connect_target, crc, data_page_offset,
                   decode_info, disposition_summary, frame, response, response_with_offset, sealed_footer_offset)
NODES = []
IMAGE_ROOT = None


def replica_probe(build):
    # Scrub can also run against a release build with only the UT control probe.
    standalone = build / "chunkserver_chaos"
    return standalone if standalone.is_file() else build / "kytestore_ut"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def pattern(seed, chunk, length):
    return hashlib.shake_256(f"{seed}/{chunk}".encode()).digest(length)


class AioServer:
    def __init__(self, root, binary, seed, image_bytes=64 << 20, command_prefix=()):
        self.command_prefix = command_prefix
        self.root, self.binary, self.seed = root, binary, seed
        root.mkdir()
        self.image_directory = Path(tempfile.mkdtemp(prefix=root.name+".", dir=IMAGE_ROOT))
        self.image = self.image_directory / "data" / "device.img"
        self.image.parent.mkdir()
        (root / "image-path.txt").write_text(str(self.image) + "\n")
        with self.image.open("xb") as output:
            os.posix_fallocate(output.fileno(), 0, image_bytes)
        self.meta = self.image_directory / "meta"
        self.arm_path = root / "armed"
        self.armed_path = root / "armed.armed"
        self.process = None
        self.uids = {}
        self.starts = 0
        self.cpu = min(os.sched_getaffinity(0))
        self.logs = []
        NODES.append(self)

    def start(self, rules=(), extra=(), expected_error=None, arm_on_start=False, fault_read_offset=None, port=0):
        self.disarm()
        self.plan = self.root / f"plan-{self.starts}"
        self.plan.write_text("".join(" ".join(map(str, row)) + "\n" for row in rules))
        log_path = self.root / f"server-{self.starts}.log"
        self.logs.append(log_path)
        defaults = [f"--node-config-dir={self.image_directory / 'node-config'}",
                    f"--cpu-lock-file={self.image_directory / 'cpu.lock'}",
                    "--chunk-meta-checkpoint-interval-us=0", "--request-timeout-us=500000", "--metrics-interval-seconds=1"]
        if self.binary.name == "chunkserver_chaos":
            # Keep injected IO ordinals deterministic. Scrub-specific trials enable the task explicitly.
            defaults.append("--scrub-interval-us=0")
        # Multiple fault targets share a small image. Keep their physical reservations explicit.
        defaults.append("--spdk-chunk-mib=8")
        overridden = {option.split("=", 1)[0] for option in extra}
        runner = [*self.command_prefix, str(self.binary)]
        if self.binary.name == "kytestore_chunkserver":
            require(not rules and not arm_on_start, "use chunkserver_chaos to inject faults")
        else:
            runner.extend(["--serve", str(self.seed), str(self.plan), str(self.arm_path)])
        command = [*runner, str(port), f"--disk-data-dir={self.image.parent}", f"--disk-meta-dir={self.meta}", "--admin-port=0", f"--cpu={self.cpu}",
                   *(option for option in defaults if option.split("=", 1)[0] not in overridden), *extra]
        if self.starts == 0:
            command.append("--format-spdk")
        if arm_on_start:
            self.arm_path.touch()
        (self.root / f"command-{self.starts}.json").write_text(json.dumps(command) + "\n")
        self.starts += 1
        env = None if fault_read_offset is None else dict(os.environ, KYTE_CHAOS_READ_OFFSET=str(fault_read_offset))
        with log_path.open("x") as log:
            self.process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=env)
        # Fresh AIO stores clear the device. Large create fixtures also enumerate
        # their real Blobs on restart; both steps precede the first RPC.
        budget = 20 + self.image.stat().st_size / (64 << 20)
        if self.starts == 1 and not expected_error:
            budget = max(budget, FRESH_DISK_START_SECONDS)
        deadline = time.monotonic() + budget
        while time.monotonic() < deadline:
            log = log_path.read_text(errors="replace")
            code = self.process.poll()
            if code is not None:
                self.process = None
                require(expected_error and expected_error in log and code != 0,
                        f"startup exited {code}, expected {expected_error}, see {log_path}")
                return
            match = re.search(r"listening 127\.0\.0\.1:(\d+)", log)
            if match:
                require(expected_error is None, f"unexpected startup success, expected {expected_error}")
                identity = re.search(r"node_id=([0-9a-f]{32}) disk_id=([0-9a-f]{32})", log)
                require(identity, "mounted node/disk identity missing from startup log")
                self.node_id, self.disk_id = identity.groups()
                self.port = int(match[1])
                self.admin = int(re.search(r"admin 127\.0\.0\.1:(\d+)", log)[1])
                self.check_direct()
                return
            time.sleep(.01)
        raise RuntimeError(f"startup timed out, see {log_path}")

    def check_direct(self):
        image = self.image.stat()
        writer_found = False
        for fd in Path(f"/proc/{self.process.pid}/fd").iterdir():
            try:
                found = fd.stat()
                if (found.st_dev, found.st_ino) != (image.st_dev, image.st_ino):
                    continue
                info = Path(f"/proc/{self.process.pid}/fdinfo/{fd.name}").read_text()
                flags = int(re.search(r"flags:\s*(\d+)", info)[1], 8)
                # The exclusive flock descriptor only owns the image inode.
                if re.search(r"^lock:.*\bFLOCK\b.*\bWRITE\b", info, re.M) or (flags & os.O_ACCMODE) == os.O_RDONLY:
                    continue
                require(flags & os.O_DIRECT, f"AIO image writer fd {fd.name} lacks O_DIRECT")
                writer_found = True
            except FileNotFoundError:
                continue
        require(writer_found, "SPDK image writer descriptor missing")

    def arm(self):
        self.arm_path.touch()
        deadline = time.monotonic() + 2
        while not self.armed_path.exists():
            require(time.monotonic() < deadline, "chaos controller did not arm")
            time.sleep(.002)

    def wait_hit(self, site, hits=1, timeout=2):
        deadline = time.monotonic() + timeout
        pattern = rf"fault_hit site={re.escape(site)} call=\d+ hit={hits}\b"
        while not re.search(pattern, self.logs[-1].read_text(errors="replace")):
            require(time.monotonic() < deadline, f"fault site {site} was not reached")
            time.sleep(.001)

    def disarm(self):
        self.arm_path.unlink(missing_ok=True)
        if self.process is None:
            self.armed_path.unlink(missing_ok=True)
            return
        deadline = time.monotonic() + 2
        while self.armed_path.exists():
            require(time.monotonic() < deadline, "chaos controller did not release memory budget")
            time.sleep(.002)

    def stop(self, crash=False):
        if self.process is None:
            return
        self.process.kill() if crash else self.process.terminate()
        code = self.process.wait(timeout=10)
        self.process = None
        expected = -signal.SIGKILL if crash else 0
        require(code == expected, f"unexpected process exit {code}, expected {expected}, see {self.logs[-1]}")

    def managed_stop(self, stream, expect_kill):
        # Verify both a request waiting for IO and an independently established connection.
        script = Path(__file__).resolve().parents[2] / "scripts" / "stop-chunkserver.py"
        with self.connect() as idle:
            self.ok(7, 1, stream=idle)
            start = time.monotonic()
            with subprocess.Popen([sys.executable, str(script), str(self.process.pid)],
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as stopper:
                for connection in (stream, idle):
                    connection.settimeout(1.5)
                    try:
                        closed = connection.recv(1) == b""
                    except (ConnectionResetError, ConnectionAbortedError):
                        closed = True
                    require(closed, "response bytes arrived after shutdown")
                disconnect_ms = (time.monotonic() - start) * 1000
                until = time.monotonic() + .25
                while True:
                    try:
                        node_socket = self.connect(timeout=.1)
                    except ConnectionRefusedError:
                        break
                    node_socket.close()
                    require(time.monotonic() < until, "RPC listener remained open during drain")
                    time.sleep(.002)
                report, _ = stopper.communicate(timeout=5)
                require(stopper.returncode == (os.EX_TEMPFAIL if expect_kill else 0), report)
            exit_ms = (time.monotonic() - start) * 1000
        status = self.process.wait(timeout=1)
        require(status == (-signal.SIGKILL if expect_kill else 0), f"unexpected process exit {status}: {report}")
        self.process = None
        (self.root / "stop.log").write_text(report)
        return dict(client_disconnect_ms=disconnect_ms, exit_ms=exit_ms, forced=expect_kill, exit_status=status)

    def connect(self, timeout=2):
        return connect_target(self.port, timeout, (self.node_id, self.disk_id))

    def unique_id(self, chunk):
        uid = struct.unpack_from("!Q", self.ok(7, chunk), 13 * 8)[0]
        self.uids[chunk] = uid
        return uid

    def wait_reclaimed(self, chunk, timeout=12):
        until = time.monotonic() + timeout
        while True:
            code, body = self.call(7, chunk)
            if code == 2:
                return
            require(code == 0 and decode_info(body)[2] == 3 and time.monotonic() < until,
                    f"chunk {chunk} did not reach physical deletion: status={code}")
            time.sleep(.025)

    def append_frame(self, chunk, offset, length, body, *, unique_id=None, operation=2):
        if unique_id is None:
            unique_id = self.uids.get(chunk) or self.unique_id(chunk)
        return frame(operation, chunk, offset, length, body, unique_id=unique_id)

    def seal_frame(self, chunk, size, timestamp, uid, revision=1):
        body = seal_fields(revision, timestamp, uid)
        return frame(15, chunk, size, len(body), body)

    def seal_current(self, chunk, timestamp):
        from append_decision import info
        target = info(self, chunk)
        return self.call(15, chunk, target["eof"], SEAL_FIELDS.size, seal_fields(1, timestamp, target["uid"]))

    def seal_ok(self, chunk, timestamp):
        code, body = self.seal_current(chunk, timestamp)
        require(code == 0, f"seal returned {code}: {body!r}")

    def wait_for_sealed_decision(self, chunk, size, timestamp):
        from append_decision import info
        decision = info(self, chunk)
        require(decision["revision"] == 1 and decision["size"] == size, "lost durable seal decision")
        require(self.call(2, chunk, size, 1, b"x")[0] in (4, 19), "replayed seal intent allowed a new write")
        deadline = time.monotonic() + 9
        while self.info(chunk)[2] != 1:
            require(time.monotonic() < deadline, "maintainer did not finish the durable seal decision")
            time.sleep(.03)
        require(self.info(chunk)[3] == timestamp and self.call(2, chunk, size, 1, b"x")[0] == 19,
                "completed seal lost its timestamp or allowed a new write")

    def call(self, op, chunk, offset=0, length=0, body=b"", stream=None, *, unique_id=None):
        if (op & 255) in (4, 5, 6):
            require(unique_id is not None, "Sync, Delete and Trim require the observed instance UID")
            body = struct.pack("!Q", unique_id)
        if op & 255 == 2:
            packet = self.append_frame(chunk, offset, length, body, unique_id=unique_id, operation=op)
        else:
            packet = frame(op, chunk, offset, length, body)
        own = stream is None
        if own:
            if getattr(self, "rtc_workers", 0):
                from rtc import bind, owner
                stream = bind(self, self.rtc_workers, 0 if op & 255 == 8 else owner(chunk, self.rtc_workers))
            else:
                stream = self.connect()
        try:
            stream.sendall(packet)
            return response(stream)
        finally:
            if own:
                stream.close()

    def ok(self, *args, **kwargs):
        # Busy explicitly guarantees that the mutation did not start.
        deadline = time.monotonic() + 5
        while True:
            code, body = self.call(*args, **kwargs)
            if code != 8 or time.monotonic() >= deadline:
                require(code == 0, f"RPC {args[0]} returned {code}: {body[:200]!r}")
                if args[0] == 1:
                    self.uids[args[1]] = struct.unpack_from("!Q", self.ok(7, args[1], stream=kwargs.get("stream")), 104)[0]
                return body
            time.sleep(.02)

    def finalize(self, chunk, size, revision, timestamp):
        from append_decision import info, seal
        result = seal(self, chunk, size, revision, info(self,chunk)["uid"], timestamp)
        require(result == (0,size), f"FinalizeSeal returned {result}")

    def checkpoint_head(self):
        try:
            data = (self.meta / "chunk_meta_checkpoint.head").read_bytes()
        except FileNotFoundError:
            return 0, 0
        require(len(data) == PAGE and data[:8] == b"KYTECPH1" and
                crc(data[:-4]) == struct.unpack_from("<I", data, PAGE - 4)[0], "invalid checkpoint head")
        return struct.unpack_from("<QQ", data, 48)

    def full_info(self, chunk):
        return decode_info(self.ok(7, chunk))

    def info(self, chunk):
        return self.full_info(chunk)[:6]

    def put(self, chunk, data):
        self.ok(1, chunk)
        self.ok(2, chunk, 0, len(data), data)

    def create_many(self, count, connections):
        busy = 0
        with contextlib.ExitStack() as stack:
            streams = [stack.enter_context(self.connect(timeout=10)) for _ in range(connections)]
            start = time.monotonic()
            for first in range(1, count + 1, connections):
                pending = list(zip(streams, range(first, min(count + 1, first + connections))))
                deadline = time.monotonic() + 10
                while pending:
                    for stream, chunk in pending:
                        stream.sendall(frame(1, chunk, PAYLOAD))
                    retry = []
                    for stream, chunk in pending:
                        code, detail = response(stream)
                        if code:
                            require(code == 8 and time.monotonic() < deadline, f"create {chunk}: {code} {detail!r}")
                            retry.append((stream, chunk))
                    pending = retry
                    if pending:
                        busy += len(pending)
                        time.sleep(.002)
            return time.monotonic() - start, busy

    def text(self, path, timeout=1):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.admin}/{path}", timeout=timeout) as response:
            return response.read().decode()

    def configure(self, **settings):
        body = urllib.parse.urlencode(settings).encode()
        request = urllib.request.Request(f"http://127.0.0.1:{self.admin}/config", data=body, method="PUT")
        with urllib.request.urlopen(request, timeout=2) as response:
            return response.read().decode()

    def stats(self):
        return {key: int(value) for key, value in re.findall(r"([a-z_]+)=(\d+)\b", self.text("stats"))}

    def create_metrics(self):
        text = self.metrics(after=time.time())
        names = ("blob_creates_inflight", "blob_creates_peak", "blob_creates_limit",
                 "blob_creates_rejected_total", "handles_peak", "metadata_locators", "metadata_preparing")
        return {name: int(re.search(rf"^kytestore_chunkserver_{name}\{{[^\n]*\}} (\d+)$", text, re.M)[1])
                for name in names}

    def metrics(self, after=0):
        deadline = time.monotonic() + 5
        while True:
            try:
                output = self.text("metrics")
                stamp = re.search(r'^kytestore_metrics_snapshot_timestamp_seconds\{[^\n]*\} (\S+)', output, re.M)
                require(stamp is not None, "metrics snapshot timestamp missing")
                if float(stamp[1]) >= after:
                    return output
                require(time.monotonic() < deadline, "metrics snapshot did not advance")
                time.sleep(.05)
            except urllib.error.HTTPError as error:
                # The endpoint has no snapshot until the first reporting interval.
                if error.code != 503 or time.monotonic() >= deadline:
                    raise
                time.sleep(.05)

    def oracle(self, **chunks):
        # Persist before injecting/killing so a failed verification is independently inspectable.
        checksums = {}
        for chunk, data in chunks.items():
            (self.root / f"{chunk}.expected").write_bytes(data)
            checksums[chunk] = dict(length=len(data), sha256=hashlib.sha256(data).hexdigest())
        (self.root / "oracle.json").write_text(json.dumps(checksums, indent=2) + "\n")

    def mutate(self, change):
        require(self.process is None, "offline mutation requires stopped server")
        with self.image.open("r+b") as output, mmap.mmap(output.fileno(), 0) as image:
            change(image)
            image.flush()
            os.fsync(output.fileno())

    def corrupt_pages(self, chunk, uid, original, pages):
        def damage(image):
            for index in pages:
                image[data_page_offset(image, chunk, uid, index, original)] ^= 1
        self.mutate(damage)

    def footer_offset(self, chunk):
        with self.image.open("rb") as fd, mmap.mmap(fd.fileno(), 0, access=mmap.ACCESS_READ) as image:
            return sealed_footer_offset(image, chunk)

    def observe_corrupt_pages(self, chunk, pages):
        for page in pages:
            require(self.call(3, chunk, page*PAYLOAD, 1)[0] == 22, f"CRC damage not observed at page {page}")

    @staticmethod
    def locate(image, payload):
        pos = image.find(payload)
        require(pos >= DATA_HEADER and (pos - DATA_HEADER) % PAGE == 0 and image.find(payload, pos + 1) == -1,
                "fixture page was not uniquely located")
        return pos - DATA_HEADER

    def verify(self, chunk, attempted, minimum=0):
        length, _, state, _, chunk_journal_sn, flags, _, _, readable = self.full_info(chunk)
        require(length <= len(attempted), "recovery invented a logical extent")
        require(0 <= readable <= length, "invalid readable boundary")
        if minimum:
            require(state in (0, 1, 5), "healthy witness became unavailable")
        if state in (0, 1, 5):
            require(readable == length and length >= minimum, "durable/clean data lost")
            actual = self.ok(3, chunk, 0, length)
            require(actual == attempted[:length], f"SILENT DATA ERROR chunk={chunk} size={length}")
        elif state == 2:
            for offset in range(0, readable, PAYLOAD):
                count = min(PAYLOAD, readable-offset)
                code, body = self.call(3, chunk, offset, count)
                require((code == 0 and body == attempted[offset:offset+count]) or code in (22, 23),
                        f"invalid readonly page result chunk={chunk} offset={offset} code={code}")
            if readable < length:
                require(self.call(3, chunk, readable, 1)[0] == 17, "read accepted an untrusted suffix")
        else:
            require(readable == 0 and state in (3, 4) and self.call(3, chunk, 0, 1)[0] == (20 if state == 4 else 21),
                    "unavailable/deleted read returned incorrect status")
        return dict(chunk=chunk, length=length, state=state, chunk_journal_sn=chunk_journal_sn, flags=flags)


class ReliabilitySuite:
    def __init__(self, binary, root, seed):
        self.binary, self.root, self.seed = binary, root, seed
        self.rows = []
        self.gaps = []
        self.rng = random.Random(seed)

    def node(self, label, image_bytes=64 << 20):
        return AioServer(self.root / label, self.binary, self.rng.getrandbits(63), image_bytes)

    def record(self, name, **fields):
        row = dict(case=name, **fields)
        self.rows.append(row)
        with (self.root / "events.jsonl").open("a") as log:
            log.write(json.dumps(row) + "\n")
        print(json.dumps(row), flush=True)

    def integrity(self):
        node = self.node("integrity")
        node.start()
        a, b, c = [pattern(self.seed, i, PAYLOAD) for i in range(3)]
        node.put(1, a + b)
        node.seal_ok(1, 123)
        node.put(2, c)
        node.put(3, a + c)
        node.stop()
        def damage(image):
            y = AioServer.locate(image, b)
            x = y - PAGE
            require(image[x+DATA_HEADER:x+PAGE] == a, "noncontiguous test page placement")
            image[x:x+PAGE], image[y:y+PAGE] = image[y:y+PAGE], image[x:x+PAGE]
        node.mutate(damage)
        node.start()
        code, _ = node.call(3, 1, 0, 2 * PAYLOAD)
        require(code == 22, "CRC-valid misplaced page was returned as data")
        node.ok(5, 1, unique_id=node.unique_id(1))
        require(node.info(1)[2] == 3 and node.call(3, 1, 0, 1)[0] == 21,
                "Deleted must supersede volatile Broken fence")
        node.verify(2, c, len(c))
        node.verify(3, a + c, len(a + c))
        node.stop()
        node.start()
        require(node.info(1)[2] == 3, "deleted Chunk revived")
        node.stop()
        def substitute(image):
            # A valid page at the same index but from another Chunk is invalid too.
            y = image.find(c)
            x = image.find(a)
            while x >= 0 and image[x+PAGE:x+PAGE+len(c)] != c:
                x = image.find(a, x + 1)
            require(x >= DATA_HEADER and y >= DATA_HEADER, "cross-Chunk page locations")
            image[x-DATA_HEADER:x-DATA_HEADER+PAGE] = image[y-DATA_HEADER:y-DATA_HEADER+PAGE]
        node.mutate(substitute)
        node.start()
        require(node.call(3, 3, 0, PAYLOAD)[0] == 22, "startup did not isolate a misplaced page")
        node.verify(2, c, len(c))
        node.stop()
        self.record("page_swap_and_delete", crc_error=code, cross_chunk_recovery_error=22, deleted_state=3)

    def missing_journal(self):
        node = self.node("missing-journal")
        node.start()
        node.put(1, pattern(self.seed, 1, 100))
        node.seal_ok(1, 55)
        node.put(2, b"delete")
        node.ok(5, 2, unique_id=node.unique_id(2))
        node.stop()
        (node.meta / "chunk_op_journal").rename(node.image_directory / "saved-journal")
        node.start(expected_error="journal missing from initialized store")
        require(not (node.meta / "chunk_op_journal").exists(), "missing journal was recreated")
        (node.image_directory / "saved-journal").rename(node.meta / "chunk_op_journal")
        node.start()
        node.verify(1, pattern(self.seed, 1, 100), 100)
        require(node.info(2)[2] == 3, "lost tombstone")
        node.stop()
        self.record("missing_journal", refused=True, restored=True)

    def full_journal(self):
        node = self.node("full-journal")
        options = ["--journal-segment-records=3", "--spdk-chunk-mib=1"]
        node.start(extra=options)
        damaged = [pattern(self.seed, i + 60, PAYLOAD) for i in range(6)]
        for chunk, data in enumerate(damaged, 1):
            node.put(chunk, data)
        node.put(7, b"healthy")
        node.seal_ok(7, 33)
        node.ok(1, 8)  # Exactly fills the third segment before restart.
        node.stop()
        def damage(image):
            for data in damaged:
                pos = AioServer.locate(image, data)
                image[pos + 20] ^= 1
        node.mutate(damage)
        for _ in range(2):
            node.start(extra=options)
            for chunk in range(1, 7):
                require(node.info(chunk)[2] == 2, "recovery Broken transition was not durable")
            node.verify(7, b"healthy", 7)
            node.stop()
        self.record("full_journal_recovery", damaged_chunks=6, segment_records=3, restarted_twice=True)

    def network_crc(self):
        node = self.node("network-crc")
        node.start()
        data = pattern(self.seed, 70, PAYLOAD)
        node.put(1, data)
        for position in (31, 55, 56):
            request = bytearray(node.append_frame(1, len(data), len(data), data))
            request[position] ^= 1
            with node.connect() as stream:
                stream.sendall(request)
                require(response(stream)[0] == 22, "corrupted network request was accepted")
            node.verify(1, data, len(data))
        uid = node.unique_id(1)
        for op in (5, 6):
            request = bytearray(frame(op, 1, 0, PAYLOAD if op == 6 else 0, struct.pack("!Q", uid)))
            request[-1] ^= 1
            with node.connect() as stream:
                stream.sendall(request)
                require(response(stream)[0] == 22, "instance body was not covered by the frame CRC")
            node.verify(1, data, len(data))
        node.stop(crash=True)
        node.start()
        node.verify(1, data, len(data))
        node.stop()
        self.record("network_crc", rejected=5, data_unchanged=True)

    def geometry(self):
        node = self.node("geometry")
        # The first format must clear stale data, including future footer slots.
        def dirty_data_area(image):
            block = b"\xa5" * (1 << 20)
            for start in range(PAGE, len(image), len(block)):
                count = min(len(block), len(image)-start)
                image[start:start+count] = block[:count]
        node.mutate(dirty_data_area)
        node.start(extra=["--spdk-chunk-mib=2"])
        data = pattern(self.seed, 5, 1100 << 10)
        node.put(1, data)
        original_capacity = node.info(1)[1]
        node.seal_ok(1, 77)
        capacity = (1024 * 1024 // PAGE - 2) * PAYLOAD
        for chunk, reserve in [(2, 0), (3, 1)]:
            node.ok(1, chunk, capacity, reserve)
        initial_journal = (node.meta / "chunk_op_journal").stat().st_size
        initial = pattern(self.seed, 6, capacity)
        tail = pattern(self.seed, 7, 33)
        expected = initial + tail
        for chunk in (2, 3):
            node.ok(2, chunk, 0, capacity, initial)
            # The first crossing reuses the former footer page and grows the spdk blob.
            node.ok(2, chunk, capacity, len(tail), tail)
            require(node.call(2, chunk, len(expected), 1, b"x")[0] == 18, "append grew a full chunk")
            require(node.ok(3, chunk, 0, len(expected)) == expected, "incorrect capacity boundary or tail")
        require((node.meta / "chunk_op_journal").stat().st_size == initial_journal, "ordinary write entered journal")
        node.seal_ok(3, 78)
        node.stop(crash=True)
        journal = (node.meta / "chunk_op_journal").read_bytes()
        node.start(extra=["--spdk-chunk-mib=1"])
        require((node.meta / "chunk_op_journal").read_bytes() == journal, "default change mutated lifecycle")
        node.verify(1, data, len(data))
        require(node.info(1)[1] == original_capacity, "reopen changed existing default capacity")
        for chunk, reserve in [(2, 0), (3, 1)]:
            length, saved_capacity, state, _, _, _, saved_reserve = decode_info(node.ok(7, chunk))[:7]
            require((length, saved_capacity, state, saved_reserve) == (len(expected), capacity, reserve, reserve),
                    "lost creation options, footer or overflow extent")
            require(node.ok(3, chunk, 0, length) == expected, "restart returned wrong bytes")
        require(node.call(2, 2, len(expected), 1, b"z")[0] == 18, "append extended recovered EOF")
        node.ok(1, 4)
        require(node.info(4)[1] == capacity, "new chunk ignored new default")
        node.stop()
        self.record("capacity_change", mixed_policies=2, overflow_eof=len(expected), checked_bytes=2*len(expected),
                    old_and_new_defaults=True, growth_rejected_after_restart=True, dirty_first_format=True)

    def resize_failure_and_seal(self):
        node = self.node("resize-failure")
        node.start([("spdk.resize_sync", 1000000, 0, 2, 7, 0)])
        capacity = (1024 * 1024 // PAGE - 2) * PAYLOAD
        node.ok(1, 1, capacity, 1)
        node.ok(2, 1, 0, 3, b"old")
        node.arm()
        require(node.call(2, 1, 3, capacity, bytes(capacity))[0] == 7, "unsynced resize published a write")
        require(node.info(1)[0:3] == (3, capacity, 0) and node.ok(3,1,0,3) == b"old",
                "pre-submit geometry error isolated acknowledged data")
        node.disarm()
        node.stop(crash=True)
        node.start()
        require(node.info(1)[0:3] == (3, capacity, 0) and node.ok(3,1,0,3) == b"old",
                "pre-submit geometry failure changed recovered data")
        node.finalize(1,3,1,99)
        node.stop()
        self.record("resize_failure_and_seal", device_failure=7, old_bytes_verified=True)

    def concurrent_append(self):
        node = self.node("concurrent-append")
        node.start([("spdk.resume", 1000000, 0, 1, 24, 600000)],
                   extra=["--request-timeout-us=3000000"])
        old = pattern(self.seed, 71, 3 * PAYLOAD)
        new = pattern(self.seed, 72, 2 * PAYLOAD)
        node.put(1, old)
        node.arm()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            writer = pool.submit(node.call, 2, 1, len(old), len(new), new)
            node.wait_hit("spdk.resume")
            got = node.ok(3, 1, 0, len(old))
            require(got == old and not writer.done(), "confirmed prefix was unavailable during append")
            require(writer.result()[0] == 0, "delayed append failed")
        node.disarm()
        require(node.ok(3, 1, 0, len(old)+len(new)) == old+new, "incorrect bytes after append")
        node.ok(1, 2, 2, 0)
        require(node.call(2 | (1 << 8), 2, 0, 4, b"abcd")[0] == 18, "group crossed a caller boundary")
        require(node.info(2)[0] == 0, "rejected aggregate wrote bytes")
        node.ok(2, 2, 0, 3, b"abc")
        require(node.call(2, 2, 3, 1, b"d")[0] == 18, "second append extended overflow")
        node.stop()
        self.record("concurrent_append", same_chunk_read_during_write=True, grouped_crossing_rejected=True)

    def immutable_prefix(self):
        node = self.node("immutable-prefix")
        node.start()
        snapshots = {}
        rng = self.rng
        for chunk, preallocate in ((1, 0), (2, 1)):
            node.ok(1, chunk, 2 << 20, preallocate)
            expected = bytearray(b"acknowledged")
            node.ok(2, chunk, 0, len(expected), bytes(expected))
            for word in (254, 254 | (1 << 56)):
                require(node.call(word, chunk, 1, 2, b"xy")[0] == 26, "unassigned opcode accepted")
            for _ in range(48):
                payload = rng.randbytes(rng.randint(1, 2*PAYLOAD))
                require(node.call(2, chunk, rng.randrange(len(expected)), len(payload), payload)[0] == 16,
                        "an overlapping append replaced the prefix")
                node.ok(2, chunk, len(expected), len(payload), payload)
                expected.extend(payload)
            snapshots[chunk] = bytes(expected)
        node.stop(crash=True)
        node.start()
        for chunk, expected in snapshots.items():
            node.verify(chunk, expected, len(expected))
        node.stop()
        self.record("immutable_prefix", rejected_overlaps=96, rejected_unknown_operations=4, recovered_chunks=2)

    def allocation_pressure(self):
        node = self.node("allocation-pressure")
        options = ["--request-timeout-us=5000000"]
        node.start(extra=options)
        capacity = (8 * 1024 * 1024 // PAGE - 2) * PAYLOAD
        node.ok(1, 1, capacity, 0)
        node.ok(1, 3, capacity, 0)
        base = pattern(self.seed, 3, 317)
        node.ok(2, 3, 0, len(base), base)
        data = pattern(self.seed, 1, 255 * PAYLOAD)
        node.ok(2, 1, 0, len(data), data)
        # Fill up to the foreground watermark, including the last partial group of eight clusters.
        thick = []
        for size in (capacity, PAYLOAD):
            while True:
                chunk = 20 + len(thick)
                code, detail = node.call(1, chunk, size, 1)
                if code == 25:
                    break
                require(code == 0, f"unexpected allocation failure {code}: {detail!r}")
                thick.append(chunk)
        code, detail = node.call(1, 2, capacity, 0)
        require(thick and code == 25 and b"watermark 90%" in detail, "thin Create consumed the reserve")
        require(node.call(2, 1, len(data), 1, b"x")[0] == 25, "a second cluster consumed the reserve")
        # Reject a growing multi-batch Append before its first write, even if the first batch fits.
        payload = pattern(self.seed, 4, 384 * PAYLOAD)
        code, _ = node.call(2, 3, len(base), len(payload), payload)
        require(code == 25, "watermark rejection must be definite")
        info = node.info(3)
        require(info[0] == len(base) and not info[5] & 4, "watermark rejection changed EOF or requires recovery")
        node.configure(stop_writing_capacity_rate=50)
        require(node.call(2, 3, len(base), 1, b"x")[0] == 25, "append into an allocated cluster bypassed watermark")
        node.ok(2, 3, len(base), 0)
        require(node.ok(3, 3, 0, len(base)) == base, "watermark changed acknowledged bytes")
        from replica_faults import counter
        metrics = node.metrics(after=time.time())
        total = counter(metrics, "disk_usable_bytes")
        free = counter(metrics, "disk_free_bytes")
        require(free*100 >= total*10 and counter(metrics, "disk_stop_writing_percent")==50 and
                counter(metrics, "disk_write_watermark_rejections_total")>=4,
                f"invalid foreground reserve before Seal: free={free} total={total}")
        node.finalize(3,len(base),1,55)

        node.ok(5, thick[0], unique_id=node.unique_id(thick[0]))
        node.wait_reclaimed(thick[0])
        node.configure(stop_writing_capacity_rate=90)
        node.ok(2, 1, len(data), 1, b"x")
        node.verify(1, data + b"x", len(data) + 1)
        node.stop()
        node.start(extra=options)
        require(node.info(3)[0] == len(base) and not node.info(3)[5] & 4 and
                node.ok(3,3,0,len(base)) == base, "watermark rejection escaped the published bound")
        node.stop(crash=True)
        node.start(extra=options)
        require(node.info(3)[0] == len(base) and node.ok(3,3,0,len(base)) == base and
                node.call(3,3,len(base),1)[0] == 17, "discarded tentative suffix exposed")
        node.verify(1, data + b"x", len(data) + 1)
        node.stop()
        self.record("allocation_pressure", thick_reserved=len(thick), stop_writing_percent=90,
                    usable_bytes=total, free_bytes=free, multi_batch_rejected_code=code,
                    retry_after_delete=True, sealed_at_watermark=True, verified_acknowledged_prefix=True)

    def chunk_headers(self):
        node = self.node("chunk-headers")
        capacity = 16 * PAYLOAD  # A single 1 MiB spdk blob cluster, including its reserved footer.
        profiles = {i: (1, 0xffff) for i in range(1, 8)}
        profiles[5] = (3, 8)
        flags = {i: int(i != 5) | ((policy - 1) << 8) | ((0 if shard == 0xffff else shard + 1) << 16)
                 for i, (policy, shard) in profiles.items()}
        serials = {}

        def create(chunk):
            node.ok(1, chunk, capacity, flags[chunk])
            serials[chunk] = node.info(chunk)[4]

        def slots(image):
            journal = (node.meta / "chunk_op_journal").read_bytes()
            expected = {i: struct.unpack_from("<Q", journal, sn * PAGE + 104)[0] for i, sn in serials.items()}
            found = {}
            for pos in range(0, len(image), PAGE):
                if image[pos:pos+8] != b"KYTECHNK":
                    continue
                version, reserved, chunk, uid, created, size, policy, shard = struct.unpack_from("<IIQQQQHH", image, pos+8)
                if expected.get(chunk) != uid:
                    continue
                require(chunk not in found and uid and created and size == capacity and version == LAYOUT_VERSION and
                        reserved == flags[chunk] & 1 and (policy, shard) == profiles[chunk], "invalid header fields")
                require(image[pos+52:pos+4092] == bytes(4040) and
                        struct.unpack_from("<I", image, pos+4092)[0] == crc(image[pos:pos+4092]), "invalid chunk header CRC")
                found[chunk] = pos
            require(found.keys() == expected.keys() and len(set(expected.values())) == len(expected), "missing or duplicate identity")
            return found

        node.start()
        for i in profiles:
            create(i)
        old_data = pattern(self.seed, 16, 2 * PAYLOAD)
        node.ok(2, 6, 0, len(old_data), old_data)
        node.ok(2, 7, 0, 1, b"p")
        node.seal_ok(7, 101)
        node.stop(crash=True)
        with node.image.open("rb") as fd, mmap.mmap(fd.fileno(), 0, access=mmap.ACCESS_READ) as image:
            found = slots(image)
            headers = {i: image[pos:pos+PAGE] for i, pos in found.items()}
            require(node.locate(image, old_data[:PAYLOAD]) == found[6]+PAGE, "wrong first data slot")
            old_page = image[found[6]+2*PAGE:found[6]+3*PAGE]
            write_seq_sn = struct.unpack_from("<Q", old_page, 6)[0]
            require(write_seq_sn > 0 and
                    write_seq_sn == struct.unpack_from("<Q", image, found[6]+PAGE+6)[0],
                    "incorrect multi-page append write sequence")
            uid = struct.unpack_from("<Q", headers[6], 24)[0]
            require(crc(struct.pack("<4Q", LAYOUT_VERSION, 6, uid, 1) + old_page[4:]) == struct.unpack_from("<I", old_page)[0],
                    "incorrect identity or byte order in data CRC")
            old_footer = image[found[7]+255*PAGE:found[7]+256*PAGE]
            require(old_footer[8:21] == b"KYTE-SEALED-1" and old_footer[64:72] == headers[7][24:32],
                    "incorrect seal footer identity or position")

        node.start()
        for i in (1, 6, 7):
            node.ok(5, i, unique_id=node.unique_id(i))
            node.wait_reclaimed(i)
            create(i)
        new_data = pattern(self.seed, 26, 2 * PAYLOAD)
        node.ok(2, 6, 0, len(new_data), new_data)
        node.ok(2, 7, 0, 1, b"q")
        node.ok(2, 4, 0, len(new_data), new_data)
        node.seal_ok(4, 102)
        node.ok(6, 4, 0, PAYLOAD, unique_id=node.unique_id(4))
        node.stop(crash=True)

        def substitute(image):
            now = slots(image)
            for i in (1, 6, 7):
                require(image[now[i]+24:now[i]+32] != headers[i][24:32], "recreated chunk reused its unique_id")
            for i in (4, 5):
                require(image[now[i]:now[i]+PAGE] == headers[i], "permanent header changed")
            image[now[1]:now[1]+PAGE] = headers[1]
            image[now[2]:now[2]+PAGE] = headers[4]
            image[now[3]+4092] ^= 1
            image[now[6]+2*PAGE:now[6]+3*PAGE] = old_page
            image[now[7]+255*PAGE:now[7]+256*PAGE] = old_footer
        node.mutate(substitute)
        for attempt in range(2):
            node.start()
            for i in (1, 2, 3):
                require(node.info(i)[2] == 4 and node.call(3, i, 0, 1)[0] == 20, f"invalid identity {i} served data")
            require(node.info(6)[2] == 2 and node.ok(3, 6, 0, PAYLOAD) == new_data[:PAYLOAD] and
                    node.call(3, 6, PAYLOAD, 1)[0] == 22, "misplaced data page served")
            require(node.info(7)[2] == 2 and node.ok(3, 7, 0, 1) == b"q", "wrong footer hid good data")
            require(node.info(4)[2] == 1 and node.ok(3, 4, PAYLOAD, PAYLOAD) == new_data[PAYLOAD:], "healthy sealed chunk changed")
            if attempt == 0:
                require(node.info(5)[:3] == (0, capacity, 0), "healthy empty thin chunk was lost")
                node.ok(2, 5, 0, 1, b"k")
            require(node.ok(3, 5, 0, 1) == b"k", "healthy thin chunk returned incorrect data")
            node.stop(crash=attempt == 0)
        self.record("chunk_headers", broken=["stale header", "wrong ID", "header CRC", "stale data page", "stale footer"],
                    healthy=["thick sealed and trimmed", "thin writable"], profiles=["replica", "ec_aw"])

    def checkpoint_eof_hint(self):
        node = self.node("checkpoint-eof-hint")
        node.start(extra=["--chunk-meta-checkpoint-interval-us=50000"])
        node.put(1, b"a"*128)
        node.ok(1, 2)
        end = time.monotonic()+5
        while node.checkpoint_head()[0] != 2:
            require(time.monotonic() < end, "checkpoint did not sample the live EOF")
            time.sleep(.01)
        head = node.checkpoint_head()
        body = (node.meta / f"chunk_meta_checkpoint.{head[1]}").read_bytes()
        require(struct.unpack_from("<QQ", body, 256) == (1, 128), "expected a positive EOF sample")
        def noops():
            metrics = node.metrics(after=time.time())
            return int(re.search(r'^kytestore_chunkserver_chunk_meta_checkpoint_noops_total\{[^\n]*\} (\d+)$',
                                 metrics, re.M)[1])
        before = noops()
        tail = pattern(self.seed, 17, 3 * PAYLOAD + 17)
        node.ok(2, 1, 128, len(tail), tail)
        require(node.call(6, 1, 0, PAYLOAD, unique_id=node.unique_id(1))[0] == 4, "Writable accepted Trim")
        after = noops()
        require(after > before and head == node.checkpoint_head(), "pure appends changed the checkpoint cut")
        node.stop(crash=True)
        node.start()
        node.verify(1, b"a" * 128 + tail, 128 + len(tail))
        node.stop()
        self.record("checkpoint_eof_hint", sampled_eof=128, recovered_eof=128+len(tail),
                    observed_noop_intervals=after-before, lifecycle_cutoff=head[0])

    def crash_first_append(self):
        node = self.node("crash-first-data")
        node.start([("spdk.resume", 1000000, 0, 1, 7, 900000)], extra=["--batch-pages=1"])
        node.ok(1, 1, 1 << 20, 1)
        data = pattern(self.seed, 93, 3*PAYLOAD)
        with node.connect() as stream:
            node.arm()
            stream.sendall(node.append_frame(1, 0, len(data), data))
            node.wait_hit("spdk.resume")
            require(node.info(1)[0] == 0, "unacknowledged Append published its length")
            node.stop(crash=True)
        node.start()
        end = node.verify(1, data)["length"]
        require(end in (0, PAYLOAD) and node.info(1)[2] == 0, "invalid prefix after the first batch")
        node.ok(2, 1, end, len(data)-end, data[end:])
        require(node.ok(3, 1, 0, len(data)) == data, "recovered chunk cannot resume")
        node.stop()
        self.record("crash_first_append", recovered_prefix=end, verified_resumed_length=len(data))

    def broken_read_policy(self):
        node = self.node("broken-read-policy")
        content = {i:pattern(self.seed, 900+i, 3*PAYLOAD) for i in (1, 2, 3, 4)}
        node.start()
        for chunk, data in content.items():
            node.put(chunk, data)
            node.seal_ok(chunk, 42)
        seal_sn = node.info(4)[4]
        node.stop(crash=True)

        def damage(image):
            pos = node.locate(image, content[1][PAYLOAD:2*PAYLOAD])
            image[pos+DATA_HEADER+1] ^= 1
            # Model an older, correctly encoded page at its original logical address.
            uid = struct.unpack_from('<Q', (node.meta/'chunk_op_journal').read_bytes(), seal_sn*PAGE+104)[0]
            pos = node.locate(image, content[4][PAYLOAD:2*PAYLOAD])
            sn = struct.unpack_from('<Q', image, pos+6)[0]
            struct.pack_into('<Q', image, pos+6, sn-1)
            context = struct.pack('<4Q', LAYOUT_VERSION, 4, uid, 1)
            struct.pack_into('<I', image, pos, crc(context+image[pos+4:pos+PAGE]))
        node.mutate(damage)
        options = ["--tail-cache-mib=0"]
        node.start(rules=[("spdk.read",1000000,0,1,7,0)],extra=options)
        require(node.call(3,1,0,2*PAYLOAD)[0] == 22 and node.info(1)[2] == 2,
                "CRC failure did not isolate writes")
        readonly_sn = node.info(1)[4]
        for _ in range(2):
            require(node.call(3,1,PAYLOAD,1)[0] == 22 and node.info(1)[4] == readonly_sn,
                    "bad page returned bytes or repeated its journal transition")
            require(node.ok(3,1,2*PAYLOAD,PAYLOAD) == content[1][2*PAYLOAD:], "good page after bad page unavailable")
        require(node.call(2,1,len(content[1]),1,b"x")[0] == 20, "readonly allowed a write")
        require(node.info(4)[2] == 1 and node.call(3,4,0,2*PAYLOAD)[0] == 23, "read accepted decreasing sequence")
        require(node.info(4)[2] == 2 and node.full_info(4)[8] == PAYLOAD and node.info(4)[0] == len(content[4]), "read-only boundary lost after sequence regression")
        require(node.ok(3,4,0,PAYLOAD) == content[4][:PAYLOAD], "read lost trusted prefix")
        node.arm()
        require(node.call(3,1,0,1)[0] == 7 and node.info(1)[2] == 4, "device EIO did not escalate readonly")
        node.disarm()
        require(node.call(3,1,2*PAYLOAD,1)[0] == 20 and node.seal_current(1,42)[0] == 32, "unavailable chunk accepted IO")
        require(node.ok(3,2,0,PAYLOAD) == content[2][:PAYLOAD], "peer chunk affected by device isolation")
        node.stop(crash=True)
        node.start(extra=options)
        require(node.info(1)[2] == 4 and node.call(3,1,0,1)[0] == 20, "device fault state lost on restart")
        require(node.ok(3,3,0,PAYLOAD) == content[3][:PAYLOAD], "healthy control changed")
        require(node.info(4)[2] == 2 and node.call(3,4,PAYLOAD,1)[0] == 17 and
                node.ok(3,4,0,PAYLOAD) == content[4][:PAYLOAD], "regressed suffix reopened after restart")
        node.stop()
        self.record("broken_read_policy", repeated_crc_failures=2, intact_suffix=True, read_sequence_regression=True, device_error=7,
                    readonly_escalated=True, unavailable_persisted=True)

    def append_recovery(self):
        node = self.node("append-recovery")
        node.start()
        pages = [pattern(self.seed, i + 180, PAYLOAD) for i in range(5)]
        node.put(1, b"".join(pages[:3]))
        node.put(2, pages[3] + pages[4])
        node.put(3, bytes(PAYLOAD) + b"ok")
        node.stop(crash=True)

        def damage(image):
            slot = node.locate(image, pages[1])
            image[slot:slot+PAGE] = bytes(PAGE)
            slot = node.locate(image, pages[4])
            image[slot+27] ^= 1

        node.mutate(damage)
        node.start()
        node.verify(1, pages[0], PAYLOAD)
        require(node.call(3, 1, PAYLOAD, 1)[0] == 17, "read crossed recovered EOF")
        require(node.info(2)[2] == 2 and node.ok(3, 2, 0, PAYLOAD) == pages[3] and
                node.call(3, 2, PAYLOAD, 1)[0] == 22, "bad page or verified prefix returned incorrectly")
        node.verify(3, bytes(PAYLOAD) + b"ok", PAYLOAD + 2)

        def append(chunk, data, expected):
            with node.connect() as conn:
                conn.sendall(node.append_frame(chunk, expected, len(data), data))
                return response_with_offset(conn)

        code, start, _ = append(1, b"new", PAYLOAD)
        require((code, start) == (0, PAYLOAD), "server did not assign the recovered EOF")
        require(append(1, b"", PAYLOAD+3)[:2] == (0, PAYLOAD+3), "empty append returned wrong offset")
        require(append(1, b"!", PAYLOAD+3)[:2] == (0, PAYLOAD+3), "matching suggestion failed")
        prior = node.info(1)[4]
        code, _, detail = append(1, b"must never be written", 3*PAYLOAD)
        require(code == 16, "missing mismatch diagnostic")
        info = node.info(1)
        require(info[2] == 0 and info[0] == PAYLOAD+4 and info[4] == prior, "mismatch mutated state or journal")
        require(append(1, b"retry", PAYLOAD+4)[:2] == (0, PAYLOAD+4), "matching retry failed")
        require(node.ok(3, 1, 0, PAYLOAD) == pages[0], "mismatch hid acked data")

        node.ok(1, 4)
        values = [bytes([i+1]) * (8+i) for i in range(8)]
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            replies = list(pool.map(lambda data: append(4, data, 0), values))
        winners = [data for result, data in zip(replies, values) if result[0] == 0]
        require(len(winners) == 1 and all(r[0] in (0, 16) for r in replies), "concurrent offsets escaped comparison")
        expected = winners[0]
        node.stop(crash=True)
        with node.image.open("rb") as image_file, mmap.mmap(image_file.fileno(), 0, access=mmap.ACCESS_READ) as image:
            require(image.find(b"must never be written") < 0, "mismatched append wrote its payload")
        node.start()
        require(node.info(1)[2] == 0 and node.ok(3, 1, PAYLOAD+4, 5) == b"retry", "mismatch persisted a fence")
        require(node.info(2)[2] == 2 and node.call(3, 2, PAYLOAD, 1)[0] == 22, "readonly lost on restart")
        node.verify(4, expected, len(expected))
        node.stop()
        self.record("append_recovery", first_zero_eof=PAYLOAD, preserved_length_on_mismatch=info[0],
                    concurrent_writers=len(values), crc_readonly_and_matching_retry_survived_restart=True)

    def repair_page_sequences(self):
        from replica_lifecycle import control
        target, source = self.node("repair-page-sequences"), self.node("sequence-source")
        pages = [pattern(self.seed, 740+i, PAYLOAD) for i in range(6)]
        original = b"".join(pages)
        size = len(original)
        for node in (target, source):
            node.start()
            node.ok(1, 1, size)
            for i, data in enumerate(pages):
                node.ok(2, 1, i*PAYLOAD, PAYLOAD, data)
            node.finalize(1, size, 1, 73)
        uid = int.from_bytes(target.ok((1 << 56) | 12, 1)[:8], "big")
        target.stop()
        target.corrupt_pages(1, uid, original, (1, 2, 3))
        plan = target.root / "topology"
        plan.write_text(f"1 {size} {size} sealed 73 replica - 127.0.0.1 {source.port} 1 - 1 - {source.node_id} {source.disk_id}\n")
        target.start(extra=["--io-depth=1", "--scrub-interval-us=0", f"--mock-repair-topology={plan}"])
        target.observe_corrupt_pages(1, (1, 2, 3))
        probe = replica_probe(target.binary.parent)
        denied = control(probe, target, 1, 0, 0, 2)
        require(denied["code"] == 4 and denied["verified"] == 0, f"healthy page admitted: {denied}")
        for page in (2, 1, 3):
            receipt = control(probe, target, 1, 0, page, 1)
            require(receipt["code"] == 0 and receipt["uid"] == uid and receipt["verified"] == PAYLOAD
                    and receipt["published"] == (page == 3), str(receipt))
        target.stop(crash=True)
        with target.image.open("rb") as fd, mmap.mmap(fd.fileno(), 0, access=mmap.ACCESS_READ) as image:
            sns = [struct.unpack_from("<Q", image, target.locate(image, data)+6)[0] for data in pages]
            require(sns == sorted(sns) and sns[4] < sns[5], "out-of-order sequence after page repair")
        target.start()
        target.verify(1, original, size)
        target.stop()
        source.stop()
        self.record("repair_page_sequences", verified_pages=6, repaired_pages=3, io_depth=1)

    def write_sequence_barrier(self):
        node = self.node("write-sequence-barrier")
        node.start()
        node.put(1, b"first")
        node.stop(crash=True)
        # Let the initial device barrier pass, then fail the updated super
        # blob's reservation barrier before this process can serve an Append.
        node.start([("aio.flush_submit_error", 1000000, 1, 1, 7, 0)],
                   arm_on_start=True, expected_error="reserve disk write sequence")
        require("SPDK device flush" in node.logs[-1].read_text(), "reservation did not reach the device barrier")
        node.start()
        node.verify(1, b"first", 5)
        node.ok(2, 1, 5, 1, b"x")
        node.stop(crash=True)
        node.start()
        node.verify(1, b"firstx", 6)
        node.stop()
        self.record("write_sequence_barrier", failed_mount_rejected=True, recovered_bytes=6)

    def stale_suffix_sequence(self):
        node = self.node("stale-suffix-sequence")
        a, b, c, x = (pattern(self.seed, n, PAYLOAD) for n in range(710, 714))
        before_start = time.time_ns()
        node.start()
        after_start = time.time_ns()
        node.put(1, a)
        node.ok(2, 1, PAYLOAD, 2*PAYLOAD, b+c)
        node.put(2, b"healthy")
        node.stop(crash=True)

        first_sn = 0

        def remove_middle(image):
            nonlocal first_sn
            first_sn = struct.unpack_from("<Q", image, node.locate(image, a)+6)[0]
            require(before_start <= first_sn <= after_start, "first SN outside process startup interval")
            middle = node.locate(image, b)
            suffix = node.locate(image, c)
            sn = struct.unpack_from("<Q", image, middle+6)[0]
            require(sn == first_sn + 1 and sn == struct.unpack_from("<Q", image, suffix+6)[0], "B and C must share the original Append SN")
            image[middle:middle+PAGE] = bytes(PAGE)
        node.mutate(remove_middle)

        node.start(extra=["--chunk-meta-checkpoint-interval-us=50000"])
        node.verify(1, a, PAYLOAD)
        require(node.call(3, 1, PAYLOAD, 1)[0] == 17, "hidden suffix visible after first restart")
        node.ok(2, 1, PAYLOAD, PAYLOAD, x)
        node.verify(1, a+x, 2*PAYLOAD)
        node.ok(1, 3)
        cutoff = node.info(3)[4]
        deadline = time.monotonic()+5
        while True:
            sn, generation = node.checkpoint_head()
            if sn == cutoff:
                body = (node.meta / f"chunk_meta_checkpoint.{generation}").read_bytes()
                lengths = dict(struct.unpack_from("<QQ", body, off) for off in range(256, len(body)-256, 256))
                if lengths.get(1) == 2*PAYLOAD:
                    break
            require(time.monotonic() < deadline, "new EOF missing from checkpoint")
            time.sleep(.01)
        node.stop(crash=True)
        with node.image.open("rb") as fd, mmap.mmap(fd.fileno(), 0, access=mmap.ACCESS_READ) as image:
            new = struct.unpack_from("<Q", image, node.locate(image, x)+6)[0]
            old = struct.unpack_from("<Q", image, node.locate(image, c)+6)[0]
            require(new > old > 0, "new mount reused an old sequence")
        node.start()
        require(node.info(1)[2] == 2 and node.call(3, 1, 2*PAYLOAD, 1)[0] == 17, "CRC-valid stale suffix was served")
        require(f"chunk_recovery_write_seq_decreased chunk=1 page=2 previous_sn={new} write_seq_sn={old}"
                in node.logs[-1].read_text(), "missing sequence inversion diagnostic")
        node.verify(2, b"healthy", 7)
        node.stop(crash=True)

        def erase_suffix(image):
            pos = node.locate(image, c)
            image[pos:pos+PAGE] = bytes(PAGE)
        node.mutate(erase_suffix)
        node.start()
        require(node.info(1)[2] == 2 and node.ok(3, 1, 0, 2*PAYLOAD) == a+x, "readonly prefix changed after restart")
        node.verify(2, b"healthy", 7)
        node.stop()
        self.record("stale_suffix_sequence", first_sn=first_sn, new_sn=new, stale_sn=old, checkpoint_eof=2*PAYLOAD,
                    broken_persisted=True, healthy_witness=True)

    def zero_suffix(self):
        node = self.node("zero-suffix")
        node.start(extra=["--chunk-meta-checkpoint-interval-us=50000"])
        a, b, c = [pattern(self.seed, i + 10, PAYLOAD) for i in range(3)]
        node.put(1, a + b)
        node.put(2, c)
        node.ok(1, 3)
        deadline = time.monotonic() + 5
        while True:
            cutoff, generation = node.checkpoint_head()
            if cutoff == 3:
                break
            require(time.monotonic() < deadline, "checkpoint did not publish")
            time.sleep(.01)
        snapshot = (node.meta / f"chunk_meta_checkpoint.{generation}").read_bytes()
        lengths = {struct.unpack_from("<Q", snapshot, p)[0]: struct.unpack_from("<Q", snapshot, p+8)[0]
                   for p in range(64, len(snapshot)-64, 64)}
        require(lengths[1] == 2 * PAYLOAD and lengths[2] == PAYLOAD, "missing durable observed lengths")
        node.stop()
        def zero(image):
            for data in (b, c):
                pos = AioServer.locate(image, data)
                image[pos:pos+PAGE] = bytes(PAGE)
        node.mutate(zero)
        node.start()
        first, second = node.verify(1, a + b), node.verify(2, c)
        require(first["state"] == 0 and first["length"] == PAYLOAD and first["flags"] & 2,
                "known rollback past checkpoint was not reported")
        require(second["state"] == 0 and second["length"] == 0 and second["flags"] & 2,
                "physical zero at the checkpoint anchor must reopen at zero")
        node.stop()
        self.record("zero_suffix", recovered=[first, second])

    def fault_trial(self, number, site, operation, probability):
        node = self.node(f"fault-{number}")
        error = 28 if site.startswith("memory.") else self.rng.choice([7, 24, 25])
        delay = 200000 if site in ("spdk.poll", "aio.flush_delay", "rpc.send") else 0
        skip = 1 if site == "spdk.write_complete" else 0
        node.start(rules=[(site, probability, skip, 1, error, delay)],
                   extra=["--no-dma-cache"] if site == "memory.dma" else [])
        base = pattern(self.seed + number, 21, 3 * PAYLOAD + 17)
        suffix = pattern(self.seed + number, 22, 600 << 10)
        healthy = pattern(self.seed + number, 23, PAYLOAD)
        node.put(1, base)
        node.put(2, healthy)
        node.seal_ok(2, 98)
        attempted = base + suffix if operation == 2 else base
        node.oracle(chunk1=attempted, chunk2=healthy)
        before_rejected = node.stats()["memory_rejected"] if site == "memory.budget" else 0
        stream = node.connect()
        try:
            # Bind before arming so the operation under test runs on an established socket.
            uid = struct.unpack_from("!Q", node.ok(7, 1, stream=stream), 13 * 8)[0]
            node.arm()
            try:
                if operation == 2:
                    code, body = node.call(2, 1, len(base), len(suffix), suffix, stream)
                elif operation == 3:
                    code, body = node.call(3, 1, 0, len(base), stream=stream)
                    if code == 0:
                        require(body == base, "SILENT DATA ERROR during faulted read")
                elif operation == 1:
                    code, body = node.call(1, 3, stream=stream)
                elif operation == 15:
                    stream.sendall(node.seal_frame(1, len(base), 123, uid))
                    code, body = response(stream)
                else:
                    code, body = node.call(operation, 1, stream=stream, unique_id=uid)
            except (OSError, RuntimeError) as error:
                code = "transport_unknown"
                body = str(error).encode()
            if site=="spdk.delete" and probability==1000000:
                node.wait_hit(site,timeout=9)
            if site == "memory.budget" and "fault_hit site=memory.budget" in node.logs[-1].read_text():
                # A warm read can reuse its DMA buffers. New Chunk records consume managed memory on the same
                # socket. Use disposable IDs so the acknowledged data remains an independent recovery oracle.
                for probe_id in range(1000, 1032):
                    try:
                        status, _ = node.call(1, probe_id, stream=stream)
                    except (OSError, RuntimeError):
                        break
                    if status in (8, 28):
                        break
                    require(status == 0, f"unexpected status from metadata pressure probe: {status}")
                else:
                    raise AssertionError("new Chunk records escaped the armed process budget")
        finally:
            node.disarm()
            stream.close()
        log = node.logs[-1].read_text(errors="replace")
        hits = len(re.findall(r"fault_hit site=" + re.escape(site) + r"\b", log))
        require(probability != 1000000 or hits == 1, f"site not exercised: {site}")
        deadline = time.monotonic() + 3
        stats = node.stats()
        while stats["inflight"] and time.monotonic() < deadline:
            time.sleep(.01)
            stats = node.stats()
        require(stats["inflight"] == 0, "admission resources leaked after completed request")
        if site == "memory.budget" and hits:
            require(stats["memory_rejected"] > before_rejected, "process budget did not reject a new allocation")
        if site == "spdk.create_header" and hits:
            require(code != 0 and node.call(7, 3)[0] == 2, "failed header write published a Chunk")
            node.ok(1, 3)
            require(node.info(3)[0] == 0, "unpublished spdk blob blocked retry of the same ID")
        journal_failed = site.startswith("journal.") and hits
        metrics = node.metrics(after=time.time() if journal_failed else 0)
        if journal_failed:
            require(re.search(r'^kytestore_chunkserver_store_fenced\{[^\n]*\} 1\b', metrics, re.M),
                    "journal failure did not publish store_fenced")
            for chunk in (1, 2, 3):
                require(node.call(7, chunk)[0] == 27,
                        f"GetInfo({chunk}) must return JournalUnavailable until replay")
        (node.root / "metrics.txt").write_text(metrics)
        node.stop(crash=True)
        node.start()
        target = node.verify(1, attempted)
        require(operation == 5 or target["state"] != 3, "unrequested deletion after recovery")
        if operation in (15, 5) and code == 0:
            require(target["state"] == (1 if operation == 15 else 3), "acknowledged lifecycle state lost")
        good = node.verify(2, healthy, len(healthy))
        if journal_failed and operation == 1:
            if site == "journal.write":
                require(node.call(7, 3)[0] == 2, "Create without a journal record became visible")
                until = time.monotonic()+8
                while True:
                    create, detail = node.call(1, 3)
                    if create == 0:
                        break
                    require(create == 8 and time.monotonic()<until, f"unpublished Create stranded the ID: {create} {detail!r}")
                    time.sleep(.02)
                node.ok(2, 3, 0, 7, b"reusing")
                node.verify(3, b"reusing", 7)
            else:
                length, _, state, *_ = node.info(3)
                require(length == 0 and state == 0, "replayed Create must publish an empty Writable Chunk")
        if journal_failed and operation == 5:
            require(target["state"] == (3 if site == "journal.sync" else 0),
                    "recovered Delete disagrees with the journal record")
        node.stop()
        self.record("injection", trial=number, site=site, probability_ppm=probability,
                    hits=hits, result=code, recovered=target, healthy=good)

    def slow_write_admission(self):
        node = self.node("slow-write-admission")
        node.start(rules=[("spdk.resume", 1000000, 0, 1, 24, 600000)],
                   extra=["--request-timeout-us=3000000"])
        base = pattern(self.seed, 41, 2 * PAYLOAD)
        witness = pattern(self.seed, 42, 2 * PAYLOAD)
        suffix = pattern(self.seed, 43, PAYLOAD)
        node.put(1, base)
        node.put(2, witness)
        node.arm()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            slow = pool.submit(node.call, 2, 1, len(base), len(suffix), suffix)
            deadline = time.monotonic() + 2
            while "fault_hit site=spdk.resume" not in node.logs[-1].read_text(errors="replace"):
                require(time.monotonic() < deadline, "slow write did not reach its data IO")
                time.sleep(.001)
            time.sleep(.1)
            # Full logical pages at aligned offsets exercise SPDK IO on the other Chunk.
            require(node.call(3, 2, 0, PAYLOAD) == (0, witness[:PAYLOAD]), "read during slow write failed")
            code, body = node.call(2, 2, len(witness), len(suffix), suffix)
            require(code == 0, f"append during slow write failed: {code} {body!r}")
            require(node.call(3, 2, len(witness), PAYLOAD) == (0, suffix), "concurrent append readback mismatch")
            stats = node.stats()
            require(stats["inflight"] == 1 and stats["oldest_age_us"] > 50000 and not slow.done(),
                    "witness did not finish while the slow write was outstanding")
            require(slow.result()[0] == 0, "delayed write failed")
        node.disarm()
        node.verify(1, base + suffix, len(base) + len(suffix))
        node.verify(2, witness + suffix, len(witness) + len(suffix))
        node.stop()
        self.record("slow_write_admission", delay_us=600000, oldest_us=stats["oldest_age_us"],
                    concurrent_read_verified=True, concurrent_write_verified=True)

    def qps_limit(self):
        node = self.node("qps-limit")
        node.start(extra=["--max-write-qps=1"])
        node.ok(1, 1)
        uid = node.unique_id(1)
        payload = pattern(self.seed, 44, PAYLOAD)
        node.ok(2, 1, 0, len(payload), payload, unique_id=uid)
        code, body = node.call(2, 1, len(payload), len(payload), payload, unique_id=uid)
        require(code == 8 and b"QPS" in body, "expected an explicit write QPS rejection")
        require(node.call(3, 1, 0, len(payload)) == (0, payload), "write QPS restricted a read")
        time.sleep(1.05)
        node.ok(2, 1, len(payload), len(payload), payload, unique_id=uid)
        require(node.call(3, 1, 0, 2*len(payload)) == (0, payload * 2), "rejected append mutated the Chunk")
        metrics = node.metrics(after=time.time())
        require(re.search(r'kytestore_chunkserver_admission_decisions_total\{[^\n]*reason="rate"[^\n]*\} 1\b', metrics),
                "QPS rejection missing from metrics")
        require(any('operation="write"' in line and 'limit="qps"' in line and line.endswith(" 1")
                    for line in metrics.splitlines() if line.startswith("kytestore_chunkserver_foreground_throttled_total")),
                "missing directional write QPS rejection")
        self.record("qps_limit", max_write_qps=1, rejected_code=code, retry_verified=True)
        node.configure(max_write_qps=0, max_read_qps=-1, write_mib_per_second=1, read_mib_per_second=1)
        node.ok(1, 2)
        uid = node.unique_id(2)
        data = pattern(self.seed, 45, 256 << 10)
        node.ok(2, 2, 0, len(data), data, unique_id=uid)
        code, body = node.call(2, 2, len(data), 1, b"y", unique_id=uid)
        require(code == 8 and b"bandwidth" in body, "expected write bandwidth rejection")
        require(node.call(3, 2, 0, len(data)) == (0, data), "write bandwidth restricted a read")
        code, body = node.call(3, 2, 0, 4096)
        require(code == 8 and b"bandwidth" in body, "expected read bandwidth rejection")
        node.configure(write_mib_per_second=-1, read_mib_per_second=0)
        node.ok(2, 2, len(data), 1, b"y", unique_id=uid)
        require(node.call(3, 2, 0, len(data)+1) == (0, data+b"y"), "bandwidth-rejected append changed the offset")
        node.stop()
        self.record("directional_bandwidth", bytes=len(data), limit_mib_s=1, retry_verified=True)

    def adaptive_admission(self):
        node = self.node("adaptive-admission")
        # Hold one read forever. Leave the other admission for control, then
        # verify that a rejected append was drained but never reached storage.
        node.start([("aio.hang", 1000000, 0, 1, 24, 0)],
                   extra=["--backpressure=auto", "--max-inflight=2", "--request-timeout-us=3000000"])
        payload = pattern(self.seed, 638, 2 * PAYLOAD)
        node.put(1, payload)
        node.put(2, payload)
        suffix = b"never committed"
        with node.connect() as held, node.connect() as stream:
            node.arm()
            held.sendall(frame(3, 1, 0, PAYLOAD))
            node.wait_hit("aio.hang")
            code, _ = node.call(2, 2, len(payload), len(suffix), suffix, stream=stream)
            require(code == 8, "saturated append must return Busy before mutation")
            require(decode_info(node.ok(7, 2, stream=stream))[0] == len(payload), "control admission or framing lost")
            before = node.stats()
            require(before["pressure_expired"] == 1 and not before["pressure_queued"], "leaked expired waiter")
            node.configure(backpressure="observe")
            require(node.ok(3, 2, 0, PAYLOAD, stream=stream) == payload[:PAYLOAD], "observe blocked a healthy read")
            node.configure(backpressure="off")
            require(node.stats()["pressure_waits"] == before["pressure_waits"], "observe queued foreground IO")
            node.stop(crash=True)
        node.start(extra=["--backpressure=auto"])
        require(node.verify(2, payload, len(payload))["length"] == len(payload), "rejected append survived restart")
        node.ok(2, 2, len(payload), len(suffix), suffix)
        node.verify(2, payload + suffix, len(payload) + len(suffix))
        node.stop()
        self.record("adaptive_admission", recovered=True, busy_before_mutation=True, control_available=True)

    def hang(self, operation):
        node = self.node("no-completion-" + operation)
        node.start(rules=[("aio.hang", 1000000, 0, 1, 24, 0)])
        base = pattern(self.seed, 30, 2 * PAYLOAD)
        node.put(1, base)
        witness = pattern(self.seed, 31, 2 * PAYLOAD)
        node.put(2, witness)
        node.seal_ok(2, 88)
        suffix = pattern(self.seed, 32, PAYLOAD)
        node.put(3, witness)
        stream = node.connect(timeout=.8)
        node.arm()
        attempted = base
        if operation == "append":
            attempted += suffix
            stream.sendall(node.append_frame(1, len(base), len(suffix), suffix))
        else:
            stream.sendall(frame(3, 1, 0, len(base)))
        deadline = time.monotonic() + 2
        while "fault_hit site=aio.hang" not in node.logs[-1].read_text(errors="replace"):
            require(time.monotonic() < deadline, "target IO did not reach the hang injector")
            time.sleep(.001)
        healthy_code, healthy_body = node.call(3, 2, 0, PAYLOAD)
        require(healthy_code == 0 and healthy_body == witness[:PAYLOAD],
                "healthy full-page read failed during another Chunk's hang")
        node.ok(2, 3, len(witness), len(suffix), suffix)
        require(node.ok(3, 3, len(witness), len(suffix)) == suffix, "healthy write stalled or returned wrong bytes")
        stats = node.stats()
        metrics = node.metrics(after=time.time())
        (node.root / "metrics.txt").write_text(metrics)
        require(re.search(r'kytestore_chunkserver_queue_depth\{[^\n]*queue="io_pending"[^\n]*\} 1\b', metrics),
                "outstanding IO was not observable")
        require(stats["inflight"] == 1, "hang injector did not retain an outstanding IO")
        stop = node.managed_stop(stream, expect_kill=True)
        stream.close()
        node.start()
        target = node.verify(1, attempted, len(base))
        require(target["state"] == 0, "target lost its Writable state after restart")
        node.ok(2, 1, target["length"], len(suffix), suffix)
        recovered = attempted[:target["length"]] + suffix
        node.verify(1, recovered, len(recovered))
        node.verify(2, witness, len(witness))
        node.verify(3, witness + suffix, len(witness) + len(suffix))
        node.stop()
        self.record("io_hang", operation=operation, healthy_read_code=healthy_code,
                    healthy_write_verified=True, recovery_verified=True, target_append_after_restart=True, **stop)

    def shutdown_with_late_completion(self):
        node = self.node("shutdown-late-completion")
        node.start(rules=[("aio.flush_delay", 1000000, 0, 1, 7, 500000)])
        data = pattern(self.seed, 93, 2 * PAYLOAD)
        node.put(1, data)
        with node.connect() as stream:
            node.arm()
            stream.sendall(node.seal_frame(1,len(data),99,node.uids[1]))
            node.wait_hit("aio.flush_delay")
            stop = node.managed_stop(stream, expect_kill=False)
        node.start()
        after = node.verify(1, data, len(data))
        require(after["state"] == 1 and node.info(1)[3] == 99, "seal did not survive its delayed flush")
        node.stop()
        self.record("shutdown_late_completion", operation="seal", delay_site="aio.flush_delay", recovered=True, **stop)

    def concurrent_faults(self):
        node = self.node("concurrent")
        node.start(rules=[("spdk.write", 100000, 0, 4, 7, 0),
                          ("spdk.read", 100000, 0, 4, 24, 0),
                          ("rpc.send_error", 50000, 0, 3, 7, 0)],
                   extra=["--spdk-chunk-mib=1", "--chunk-meta-checkpoint-interval-us=10000", "--journal-segment-records=4"])
        data = {chunk: pattern(self.seed, chunk+100, PAYLOAD+100000) for chunk in range(1, 17)}
        for chunk, content in data.items():
            node.put(chunk, content[:PAYLOAD])
        node.put(17, b"sealed witness")
        node.seal_ok(17, 99)
        node.oracle(**{f"chunk{chunk}": content for chunk, content in data.items()})
        def worker(chunk):
            content = data[chunk]
            statuses = []
            try:
                statuses.append(node.call(2, chunk, PAYLOAD, len(content)-PAYLOAD, content[PAYLOAD:])[0])
                if statuses[-1] == 0:
                    code, output = node.call(3, chunk, 0, len(content))
                    statuses.append(code)
                    if code == 0:
                        require(output == content, "SILENT DATA ERROR in concurrent workload")
                    if chunk % 4 == 0:
                        statuses.append(node.call(5, chunk, unique_id=node.unique_id(chunk))[0])
            except (OSError, RuntimeError):
                statuses.append("transport_unknown")
            return dict(chunk=chunk, results=statuses)
        node.arm()
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                outcomes = list(pool.map(worker, data))
        finally:
            node.disarm()
        require(node.stats()["inflight"] == 0, "concurrent requests leaked admission")
        (node.root / "metrics.txt").write_text(node.metrics())
        node.stop(crash=True)
        node.start(extra=["--spdk-chunk-mib=1"])
        recovered = [node.verify(chunk, content) for chunk, content in data.items()]
        for row in recovered:
            require(row["chunk"] % 4 == 0 or row["state"] != 3, "unrequested deletion in concurrent workload")
        node.verify(17, b"sealed witness", len(b"sealed witness"))
        node.stop()
        self.record("concurrent_faults", workers=8, outcomes=outcomes, recovered=recovered)

    def flush_stall(self, stage):
        node = self.node("flush-" + stage)
        node.start(rules=[("aio.flush_delay", 1000000, 0, 1, 7, 200000)],
                   extra=["--max-open-handles=2", "--spdk-chunk-mib=1"])
        witness = pattern(self.seed, 74, 2 * PAYLOAD)
        node.put(2, witness)
        require(node.ok(3, 2, 0, PAYLOAD) == witness[:PAYLOAD], "peer baseline read")
        node.put(3, b"evict the peer")
        if stage == "seal":
            node.put(1, b"data")
        before = node.info(1) if stage == "seal" else None
        latencies = []
        with node.connect() as peer, concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            node.arm()
            started = time.monotonic()
            pending = (pool.submit(node.seal_current, 1, 88) if stage == "seal" else
                       pool.submit(node.call, 1, 1))
            node.wait_hit("aio.flush_delay")
            if stage == "seal":
                require(node.info(1)[:4] == before[:4], "seal published before its flush")
            else:
                require(node.call(7, 1)[0] in (2, 8), "new chunk published before header flush")
            begin = time.monotonic()
            require(node.call(3, 2, 0, PAYLOAD, stream=peer) == (0, witness[:PAYLOAD]), "cold peer read failed")
            peer_ms = (time.monotonic()-begin)*1000
            require(not pending.done(), "cold peer read stalled behind the barrier")
            for _ in range(120):
                begin = time.monotonic()
                node.stats()
                if pending.done():
                    break
                latencies.append((time.monotonic()-begin)*1000)
            require(bool(latencies), "no management request completed during delayed flush")
            require(pending.result()[0] == 0, "delayed operation failed")
            elapsed = (time.monotonic()-started)*1000
            require(elapsed >= 190, "operation acknowledged before delayed completion")
        node.disarm()
        node.stop(crash=True)
        node.start(extra=["--spdk-chunk-mib=1"])
        expected = b"data" if stage == "seal" else b""
        actual = node.verify(1, expected, len(expected))
        require(actual["state"] == int(stage == "seal"), "incorrect lifecycle after durable completion")
        node.stop()
        self.record("async_flush", stage=stage, held_ms=200, operation_ms=elapsed, cold_peer_read_ms=peer_ms,
                    admin_ms=latencies, restarted=True)

    def queued_deadline(self, queue):
        node = self.node("deadline-" + queue)
        node.start([("spdk.resume", 1000000, 0, 1, 24, 600000)],
                   ["--request-timeout-us=150000", "--io-depth=1"])
        base = pattern(self.seed, 75, PAYLOAD)
        data = pattern(self.seed, 76, PAYLOAD)
        for chunk in (1, 2):
            node.put(chunk, base)
        target = 1 if queue == "writer" else 2
        offset = 2 * PAYLOAD if target == 1 else PAYLOAD
        with node.connect() as first, node.connect() as second:
            node.arm()
            first.sendall(node.append_frame(1, PAYLOAD, PAYLOAD, data))
            node.wait_hit("spdk.resume")
            started = time.monotonic()
            code, _ = node.call(2, target, offset, PAYLOAD, data, second)
            elapsed = (time.monotonic()-started)*1000
            require(code == 10 and node.stats()["inflight"] == 1, "queued append did not expire independently")
            with node.connect() as lost:
                lost.sendall(node.append_frame(target, offset, PAYLOAD, data))
            deadline = time.monotonic()+2
            while node.stats()["inflight"]:
                require(time.monotonic()<deadline, "expired writer remained queued")
                time.sleep(.01)
        node.disarm()
        for restart in range(2):
            node.verify(1, base+data, 2*PAYLOAD)
            node.verify(2, base, PAYLOAD)
            if restart == 0:
                node.stop(crash=True)
                node.start()
        node.ok(2, target, offset, PAYLOAD, data)
        require(node.ok(3, target, offset, PAYLOAD) == data, "retry at original offset failed")
        node.stop()
        self.record("queued_deadline", queue=queue, deadline_ms=150, delayed_ms=600, reject_ms=elapsed,
                    code=code, disconnected_write_absent=True, recovered=True)

    def queued_read_deadline(self):
        node = self.node("queued-read-deadline")
        node.start([("aio.hang", 1000000, 0, 1, 24, 0)], ["--io-depth=1", "--request-timeout-us=150000"])
        data = {i: pattern(self.seed, i, 2 * PAYLOAD) for i in range(1, 6)}
        for i, value in data.items():
            node.put(i, value)
        node.arm()
        with node.connect() as held, contextlib.ExitStack() as queued:
            held.sendall(frame(3, 1, 0, PAYLOAD))
            node.wait_hit("aio.hang")
            baseline = node.stats()
            require(baseline["inflight"] == 1 and baseline["inflight_bytes"] > 0, "missing held request")
            dma_pattern = r"^kytestore_chunkserver_request_dma_bytes\{[^\n]*\} (\d+)$"
            held_dma = int(re.search(dma_pattern, node.metrics(after=time.time()), re.M)[1])
            readers = [queued.enter_context(node.connect()) for _ in range(4)]
            started = time.monotonic()
            for i, stream in enumerate(readers, 2):
                stream.sendall(frame(3, i, 0, PAYLOAD))
            while node.stats()["inflight"] != 5:
                require(time.monotonic() - started < 1, "four reads did not enter the IO queue")
                time.sleep(.002)
            for stream in readers:
                stream.close()
            while node.stats()["inflight"] != 1:
                require(time.monotonic() - started < 1, "disconnected readers kept their admission slots")
                time.sleep(.003)
            released_ms = round(1000 * (time.monotonic() - started), 1)
            stats = node.stats()
            require(stats["inflight_bytes"] == baseline["inflight_bytes"], "queued reads retained admission bytes")
            code, message = node.call(3, 2, 0, PAYLOAD)
            require(code == 10 and b"deadline" in message, "live client did not receive DeadlineExceeded")
            metrics = node.metrics(after=time.time())
            for queue, depth in (("io_wait", 0), ("io_pending", 1)):
                require(re.search(rf'^kytestore_chunkserver_queue_depth\{{[^\n]*queue="{queue}"[^\n]*\}} {depth}$',
                                  metrics, re.M), f"incorrect {queue} depth")
            require(held_dma > 0 and int(re.search(dma_pattern, metrics, re.M)[1]) == held_dma,
                    "queued reads retained DMA or the submitted read lost its lease")
            require(node.info(2)[0] == len(data[2]), "owner no longer serving")
        node.stop(crash=True)
        node.start([("spdk.resume", 1000000, 0, 1, 24, 500000)], ["--request-timeout-us=150000"])
        with node.connect() as late:
            node.arm()
            late.sendall(frame(3, 1, 0, len(data[1])))
            node.wait_hit("spdk.resume")
            time.sleep(.2)
            require(node.stats()["inflight"] == 1, "in-flight read was released before its owner resumed")
            late_code, message = response(late)
            require(late_code == 10 and b"deadline" in message, "late read returned payload or lost the connection")
            node.disarm()
            require(node.ok(3, 1, 0, len(data[1]), stream=late) == data[1], "retry on the same connection failed")
        require(int(re.search(dma_pattern, node.metrics(after=time.time()), re.M)[1]) == 0, "late DMA loan leaked")
        for i, value in data.items():
            require(node.ok(3, i, 0, len(value)) == value, "bytes changed across stuck IO and restart")
        node.stop()
        self.record("queued_read_deadline", deadline_ms=150, disconnected=4, released_ms=released_ms,
                    connected_read_code=code, io_wait=0, io_pending=1, remaining_inflight=stats["inflight"],
                    remaining_admission_bytes=stats["inflight_bytes"], remaining_dma_bytes=held_dma,
                    late_resume_code=late_code, final_dma_bytes=0, same_connection_retry_verified=True,
                    verified_chunks_after_restart=len(data))

    def deletion_checkpoint_space(self):
        node = self.node("deletion-checkpoint-space")
        capacity = 8 << 20
        def space():
            sample = node.metrics(after=time.time())
            values = []
            for name in ("logical_used", "logical_capacity", "physical_used"):
                match = re.search(rf'^kytestore_chunkserver_disk_{name}_bytes\{{[^\n]*disk_id="{node.disk_id}"[^\n]*\}} (\d+)$',
                                  sample, re.M)
                require(match, f"missing {name} gauge for target disk")
                values.append(int(match[1]))
            return tuple(values)

        node.start([("spdk.delete", 1000000, 0, 99, 7, 0)])
        node.ok(1, 1, capacity, 1)
        node.ok(2, 1, 0, 3, b"old")
        thick = space()
        node.ok(1, 2, capacity, 0)
        node.ok(2, 2, 0, 4, b"live")
        both = space()
        require(thick[:2] == (3, capacity) and both[:2] == (7, 2 * capacity) and
                0 < both[2] - thick[2] < capacity, "thin allocation or logical totals incorrect")
        uid = node.uids[1]
        node.arm()
        node.ok(5, 1, unique_id=uid)
        sn = node.info(1)[4]
        node.ok(5, 1, unique_id=uid)
        require(node.info(1)[4] == sn and space() == (4, capacity, both[2]),
                "logical deletion repeated the journal or prematurely released space")
        node.configure(chunk_meta_checkpoint_interval_us=50000)
        until = time.monotonic() + 5
        while node.checkpoint_head()[0] < sn:
            require(time.monotonic() < until, "logical deletion missing from checkpoint")
            time.sleep(.02)
        node.stop(crash=True)

        # The device frees the blob. The second journal record never reaches disk.
        node.start([("journal.write", 1000000, 0, 1, 7, 0)], arm_on_start=True)
        require(node.info(1)[2] == 3 and node.ok(3, 2, 0, 4) == b"live", "checkpoint lost deletion or witness")
        node.wait_hit("journal.write", timeout=12)
        after_device = space()
        require(after_device[:2] == (4, capacity) and both[2] - after_device[2] >= capacity,
                "backend usage did not reflect actual physical deletion")
        node.stop(crash=True)
        node.start()
        node.wait_reclaimed(1)
        require(space() == after_device and node.call(5, 1, unique_id=uid)[0] == 2,
                "replaying an already-free blob double-counted disk space")
        node.ok(1, 1, capacity, 0)
        require(node.uids[1] != uid, "Create reused the old local instance UID")
        from append_decision import append_receipt
        with node.connect() as stream:
            request = node.append_frame(1, 0, 3, b"old", unique_id=uid)
            stream.sendall(request[:HEADER.size])
            result = append_receipt(stream)
            require(result[:4] == (4, 0, 1, 0) and result[4] == (1 << 64) - 1,
                    "stale UID did not return the current EOF before body receipt")
            stream.sendall(request[HEADER.size:])
            node.ok(7, 1, stream=stream)
        node.ok(2, 1, 0, 3, b"new")
        require(node.ok(3, 1, 0, 3) == b"new" and node.ok(3, 2, 0, 4) == b"live", "instance or witness changed")
        node.stop()
        self.record("deletion_checkpoint_space", logical_bytes=[7, 4], physical_bytes=[both[2], after_device[2]],
                    logical_delete_sn=sn, stale_uid_rejected=True, restarts=2)

    def pending_delete_reclaim(self):
        node = self.node("pending-delete-reclaim")
        faults = [("spdk.delete", 1000000, 0, 999, 7, 0)]
        node.start(faults)
        original = pattern(self.seed, 81, PAYLOAD)
        healthy = pattern(self.seed, 82, 2 * PAYLOAD)
        node.put(1, original)
        node.put(2, healthy)
        node.arm()
        uid = node.unique_id(1)
        require(node.call(5, 1, unique_id=uid)[0] == 0, "logical Delete must commit before background IO")
        tombstone = node.info(1)[4]
        node.stop(crash=True)
        node.start(faults, arm_on_start=True)
        info = node.info(1)
        require(info[2] == 3 and info[4] == tombstone and node.call(3, 1, 0, 1)[0] == 21,
                "recovery lost the tombstone")
        require(node.call(1, 1)[0] == 8, "ID reused before physical reclamation")
        require(node.ok(3, 2, 0, len(healthy)) == healthy, "unrelated read failed during reclaim")
        node.put(3, original)
        limit = time.monotonic() + 9
        while "fault_hit site=spdk.delete" not in node.logs[-1].read_text():
            require(time.monotonic() < limit, "background did not retry the failed Delete")
            time.sleep(.025)
        gauge = r'^kytestore_chunkserver_reclaim_pending_chunks\{[^\n]*\} (\d+)$'
        require(re.search(gauge, node.metrics(after=time.time()), re.M)[1] == "1", "missing pending reclaim")
        require(node.info(1)[4] == tombstone and node.call(1, 1)[0] == 8, "failed retry changed the tombstone")
        journal = node.meta / "chunk_op_journal"
        committed = journal.read_bytes()
        node.disarm()
        limit = time.monotonic() + 9
        while re.search(gauge, node.metrics(after=time.time()), re.M)[1] != "0":
            require(time.monotonic() < limit, "background did not reclaim the Blob")
        node.wait_reclaimed(1, timeout=9)
        released = journal.read_bytes()
        require(released[:-PAGE] == committed and struct.unpack_from("<Q", released, len(committed) + 96)[0] == tombstone,
                "release must reference the original Delete exactly once")
        require(node.call(3, 1, 0, 1)[0] == node.call(5, 1, unique_id=uid)[0] == 2, "released ID did not return NotFound")
        node.stop(crash=True)
        node.start(faults)
        require(node.call(7, 1)[0] == 2, "released ID returned after restart")
        replacement = pattern(self.seed, 83, PAYLOAD)
        node.put(1, replacement)
        node.stop(crash=True)
        node.start(faults)
        for i, value in ((1, replacement), (2, healthy), (3, original)):
            require(node.ok(3, i, 0, len(value)) == value, "incorrect incarnation or witness bytes")
        # A worker on a clean restart also handles a foreground failure later in its lifetime.
        node.arm()
        require(node.call(5, 3, unique_id=node.unique_id(3))[0] == 0 and node.call(1, 3)[0] == 8, "runtime reclamation not fenced")
        node.disarm()
        limit = time.monotonic() + 9
        while True:
            code, _ = node.call(1, 3)
            if code == 0:
                break
            require(code == 8 and time.monotonic() < limit, "idle worker missed a new tombstone")
            time.sleep(.05)
        info = node.info(3)
        require(info[2] == 0 and info[0] == 0, "new object was not empty and Writable")
        node.stop()
        self.record("pending_delete_reclaim", foreground_delete_code=0, read_deleted_code=21, create_pending_code=8,
                    tombstone_chunk_journal_sn=tombstone, healthy_witnesses=2, reclaim_gauge=[1, 0],
                    exactly_one_release_record=True, release_survived_restart=True, clean_start_worker_verified=True)

    def fenced_recreate_delete(self, site):
        node = self.node("recreate-" + site)
        node.start(rules=[(site, 1_000_000, 0, 1, 7, 0)])
        target, witness = 11, 19
        healthy = pattern(self.seed, witness, 521)
        old = pattern(self.seed, target, 315)
        new = pattern(self.seed+1, target, 713)
        node.put(witness, healthy)
        node.put(target, old)
        node.oracle(healthy=healthy, old=old, new=new)
        observed = {target: node.unique_id(target), witness: node.unique_id(witness), 999: 1}
        node.ok(5, target, unique_id=observed[target])
        require(node.info(target)[2] == 3, "old tombstone must be present for this boundary")
        require(node.call(1,target,32768)[0]==8, "logical deletion must reserve the ID")
        node.wait_reclaimed(target)
        node.arm()
        require(node.call(1, target, 32768)[0] == (12 if site=="journal.sync" else 7), "recreate missed the injected journal failure")
        node.wait_hit(site)
        node.disarm()
        deletes = [node.call(5, id_, unique_id=observed[id_])[0] for id_ in (target, witness, 999)]
        require(deletes == [27, 27, 27] and node.call(7, target)[0] == 27,
                f"fenced Delete used stale directory state: {deletes}")
        node.stop(crash=True)
        node.start()
        if site == "journal.sync":
            eof, capacity, state, *_ = node.info(target)
            require((eof, capacity, state) == (0, 32768, 0), "replayed Create lost its physical object")
        else:
            code, body = node.call(7, target)
            require(code == 2 or (code == 0 and decode_info(body)[2] == 3), "unlogged recreate was published")
            until = time.monotonic()+12
            while True:
                code, _ = node.call(1, target, 32768)
                if code == 0:
                    break
                require(code == 8 and time.monotonic() < until, "uncommitted create blocked ID reuse")
                time.sleep(.05)
        node.unique_id(target)
        node.ok(2, target, 0, len(new), new)
        node.stop(crash=True)
        node.start()
        node.verify(target, new, len(new))
        node.verify(witness, healthy, len(healthy))
        node.stop()
        self.record("fenced_recreate_delete", site=site, deletes=deletes, replayed_create=site=="journal.sync",
                    verified_new_bytes=len(new), verified_witness_bytes=len(healthy))

    def append_failure_prefix(self, site):
        node = self.node("prefix-" + site)
        node.start([(site, 1000000, 0, 1, 25, 0)], ["--tail-cache-mib=0"])
        base = pattern(self.seed, 77, 2 * PAYLOAD + (13 if site == "spdk.write_complete" else 0))
        data = pattern(self.seed, 78, PAYLOAD)
        node.put(1, base)
        node.put(2, data)
        chunk_journal_sn = node.info(1)[4]
        node.arm()
        code, _ = node.call(2, 1, len(base), len(data), data)
        node.disarm()
        uncertain = site == "spdk.write_complete"
        require(code == (12 if uncertain else 25), "ENOSPC outcome classification lost")
        length, _, state, _, after_chunk_journal_sn, flags = node.info(1)
        require((length,state) == (len(base),0) and (after_chunk_journal_sn > chunk_journal_sn if uncertain else after_chunk_journal_sn == chunk_journal_sn), "incorrect pending-write journal or extent")
        require(node.ok(3,1,0,len(base)) == base, "published bytes unavailable after append failure")
        require(node.call(3,1,length,1)[0] == 17, "failed append published new data")
        require(node.ok(3,2,0,len(data)) == data, "unrelated data changed")
        if site == "aio.submit_error":
            require(not flags & 4, "untouched range requires recovery")
            node.ok(2,1,len(base),len(data),data)
        else:
            require(flags & 4 and node.call(2,1,len(base),len(data),data)[0] == 4,
                    "uncertain suffix accepted a retry")
            require(node.info(1)[0] == len(base), "uncertain suffix advanced EOF without a seal decision")
        node.stop(crash=True)
        node.start()
        if uncertain:
            from append_decision import info, seal
            observed = info(node, 1)
            require(observed["eof"] == len(base) and observed["flags"] & 4, "uncertain tail adopted at startup")
            require(seal(node,1,len(base)+len(data),1,observed["uid"])[0] == 0, "complete pending write failed verification")
            require(node.ok(3,1,0,len(base)+len(data)) == base+data, "reconciled payload differs")
        else:
            node.verify(1, base+data, len(base)+len(data))
        node.stop()
        self.record("append_failure_prefix", site=site, code=code, write_recovery_required=bool(flags&4),
                    published_prefix_verified=True, restarted=True)

    def flush_error(self, site):
        node = self.node("barrier-" + site)
        node.start([(site, 1000000, 0, 1, 7, 0)])
        node.put(1, b"old data")
        node.put(2, b"healthy")
        node.arm()
        code, _ = node.seal_current(1, 88)
        node.disarm()
        length, _, state, *_ = node.info(1)
        require(code == 12 and length == 8 and state == 4, "failed device barrier did not isolate Chunk")
        require(node.call(3, 1, 0, 8)[0] == 20, "failed Seal remained readable")
        node.stop(crash=True)
        node.start()
        require(node.info(1)[2] == 4 and node.call(3, 1, 0, 8)[0] == 20, "device error isolation lost at restart")
        node.verify(2, b"healthy", 7)
        node.stop()
        self.record("flush_error", site=site, code=code, unavailable_persisted=True, healthy_witness=True)

    def crash_during_flush(self):
        node = self.node("crash-during-flush")
        node.start([("aio.flush_delay",1000000,0,1,7,900000)])
        node.put(1,b"sealed bytes")
        before = node.info(1)
        node.arm()
        with node.connect() as writer:
            writer.sendall(node.seal_frame(1,12,88,node.uids[1]))
            node.wait_hit("aio.flush_delay")
            require(node.info(1)[:4] == before[:4], "Seal published before barrier delivery")
            node.stop(crash=True)
        node.start()
        node.wait_for_sealed_decision(1, 12, 88)
        row = node.verify(1,b"sealed bytes",12)
        node.stop()
        self.record("crash_during_flush", recovered=row)

    def crash_trial(self, number, mode=None):
        node = self.node(f"crash-{number}")
        node.start(extra=["--chunk-meta-checkpoint-interval-us=10000", "--journal-segment-records=4"])
        base = pattern(self.seed + number, 40, 2 * PAYLOAD + 17)
        suffix = pattern(self.seed + number, 41, 600 << 10)
        node.put(1, base)
        node.put(2, b"sealed witness")
        node.seal_ok(2, 99)
        mode = mode or self.rng.choice(["header", "partial", "sent", "acked", "delete", "seal"])
        node.oracle(chunk1=base+suffix, chunk2=b"sealed witness")
        stream = node.connect()
        attempted, acked = base, len(base)
        request = node.append_frame(1, len(base), len(suffix), suffix)
        if mode == "header":
            stream.sendall(request[:HEADER.size])
        elif mode == "partial":
            stream.sendall(request[:HEADER.size+self.rng.randrange(1, len(suffix))])
        elif mode in ("delete", "seal"):
            if mode == "delete":
                stream.sendall(frame(5, 1, body=struct.pack("!Q", node.unique_id(1))))
            else:
                stream.sendall(node.seal_frame(1,len(base),100,node.uids[1]))
            time.sleep(self.rng.random() * .01)
        else:
            attempted += suffix
            stream.sendall(request)
            if mode == "acked":
                require(response(stream)[0] == 0, "append not acknowledged")
                acked = len(attempted)
            else:
                time.sleep(self.rng.random() * .01)
        node.stop(crash=True)
        stream.close()
        node.start()
        result = node.verify(1, attempted)
        require(mode == "delete" or result["state"] != 3, "unrequested deletion after crash")
        node.verify(2, b"sealed witness", len(b"sealed witness"))
        from append_decision import info
        if mode == "seal" and info(node, 1)["revision"]:
            node.wait_for_sealed_decision(1, len(base), 100)
            result = node.verify(1, base, len(base))
        elif result["state"] == 0:
            node.ok(2, 1, result["length"], 6, b"resume")
            require(node.ok(3, 1, result["length"], 6) == b"resume", "post-recovery append")
        node.stop()
        self.record("random_crash", trial=number, mode=mode, acked=acked, recovered=result,
                    lost_acked_bytes=max(0, acked-result["length"]) if result["state"] != 3 else 0)

    def cpu_pressure(self):
        node = self.node("cpu")
        node.start()
        data = pattern(self.seed, 50, PAYLOAD * 16)
        node.put(1, data)
        workers = []
        started = time.monotonic()
        try:
            for _ in range(2):
                workers.append(subprocess.Popen(["taskset", "-c", str(node.cpu), sys.executable, "-c",
                    "import time\nend=time.monotonic()+3\nx=0\nwhile time.monotonic()<end: x=(x+1)%1000003"]))
            for _ in range(60):
                require(node.ok(3, 1, 0, len(data)) == data, "SILENT DATA ERROR under CPU pressure")
        finally:
            for process in workers:
                if process.poll() is None:
                    process.terminate()
                process.wait(timeout=5)
        node.verify(1, data, len(data))
        node.stop()
        self.record("cpu_pressure", owner_cpu=node.cpu, contenders=2, reads=60, seconds=time.monotonic()-started)

    def independent_creates(self):
        node = self.node("independent-creates")
        options = ["--io-depth=2", "--max-open-handles=4", "--request-timeout-us=8000000"]
        node.start(rules=[("aio.hang", 1000000, 0, 2, 24, 0)], extra=options)
        for chunk in range(1, 6):
            node.ok(1, chunk, PAYLOAD)
            node.ok(2, chunk, 0, 1, bytes([chunk]))
        with node.connect() as first, node.connect() as third:
            node.arm()
            first.sendall(frame(1, 101, PAYLOAD, 1))
            node.wait_hit("aio.hang")
            node.disarm()
            start = time.monotonic()
            node.ok(1, 102, PAYLOAD, 1)
            ack_ms = (time.monotonic() - start) * 1000
            node.ok(2, 102, 0, 3, b"ack")
            chunk_journal_sn = node.info(102)[4]
            node.arm()
            third.sendall(frame(1, 103, PAYLOAD))
            node.wait_hit("aio.hang", 2)
            require(node.call(1, 104, PAYLOAD)[0] == 8 and node.call(7, 104)[0] == 2,
                    "overload must return Busy and release the unpublished reservation")
            require(node.ok(3, 1, 0, 1) == b"\x01", "cold witness read with both create slots occupied")
            gauges = node.create_metrics()
            require(gauges["blob_creates_inflight"] == gauges["blob_creates_limit"] == 2 and
                    gauges["blob_creates_rejected_total"] >= 1, "outstanding creates and overload must be observable")
            require(not select.select([first, third], [], [], 0)[0], "missing CQE unexpectedly acknowledged")
            node.stop(crash=True)
        node.start(rules=[("aio.submit_error", 1000000, 0, 1, 25, 0)], extra=options)
        reopened = decode_info(node.ok(7, 102))[:7]
        require(reopened[4] == chunk_journal_sn and reopened[6] == 1 and node.ok(3, 102, 0, 3) == b"ack",
                "lost acknowledged thick Blob, provisioning policy or data")
        require(all(node.call(7, chunk)[0] == 2 for chunk in (101, 103, 104)), "published incomplete create")
        node.ok(1, 104, PAYLOAD)
        node.arm()
        failed, _ = node.call(1, 105, PAYLOAD)
        node.wait_hit("aio.submit_error")
        require(failed != 0 and node.call(7, 105)[0] == 2, "failed native create was published")
        node.disarm()
        node.ok(1, 105, PAYLOAD)
        with contextlib.ExitStack() as stack:
            streams = [stack.enter_context(node.connect()) for _ in range(8)]
            for stream in streams:
                stream.sendall(frame(1, 106, PAYLOAD))
            codes = sorted(response(stream)[0] for stream in streams)
            require(codes == [0] + [3] * 7, f"duplicate creates returned {codes}")
        node.stop(crash=True)
        node.start(extra=options)
        require(len({node.info(chunk)[4] for chunk in (102, 104, 105, 106)}) == 4, "lost create after retry")
        node.stop()
        self.record("independent_creates", independent_ack_ms=ack_ms, reopened_chunk_journal_sn=chunk_journal_sn,
                    native_create_failure=failed, duplicate_codes=codes, **gauges)

    def concurrent_creates(self, count=256, workers=32, depth=8, handles=16):
        # Allow one header cluster per replica, the foreground reserve and Blobstore metadata.
        image_mib = count + (count+3)//4 + 16
        node = self.node("concurrent-creates", image_mib << 20)
        options = [f"--io-depth={depth}", f"--max-open-handles={handles}", "--fiber-stack-kib=256",
                   "--connection-stack-kib=256", "--request-timeout-us=8000000"]
        node.start(extra=options)
        seconds, busy = node.create_many(count, workers)
        gauges = node.create_metrics()
        require(1 < gauges["blob_creates_peak"] <= min(handles, depth) == gauges["blob_creates_limit"],
                "expected overlapping bounded physical creates")
        require(gauges["blob_creates_inflight"] == gauges["metadata_preparing"] == 0 and
                gauges["metadata_locators"] == count and gauges["handles_peak"] <= handles, "leaked reservation")
        sample = (1, (count + 1) // 2, count)
        for chunk in sample:
            node.ok(2, chunk, 0, 8, struct.pack("!Q", chunk))
        require(node.call(1, count, PAYLOAD)[0] == 3, "duplicate create must report AlreadyExists")
        node.stop(crash=True)
        node.start(extra=options)
        chunk_journal_sns = set()
        with node.connect() as stream:
            for chunk in range(1, count + 1):
                length, capacity, state, _, chunk_journal_sn, _, thick = decode_info(node.ok(7, chunk, stream=stream))[:7]
                require((length, capacity, state, thick) == (8 if chunk in sample else 0, PAYLOAD, 0, 0),
                        f"incorrect reopened state for {chunk}")
                chunk_journal_sns.add(chunk_journal_sn)
            for chunk in sample:
                require(node.ok(3, chunk, 0, 8, stream=stream) == struct.pack("!Q", chunk), "reopened wrong bytes")
        require(chunk_journal_sns == set(range(1, count + 1)), "acknowledged creates must have distinct contiguous chunk_journal_sn")
        node.stop()
        self.record("concurrent_creates", chunks=count, connections=workers, busy_retries=busy,
                    create_seconds=seconds, verified_after_restart=len(chunk_journal_sns), **gauges)

    def retention_isolation(self):
        node = self.node("retention-isolation")
        node.start([("journal.retention.delay", 1000000, 0, 1, 7, 900000)],
                   extra=["--chunk-meta-checkpoint-interval-us=0", "--journal-segment-records=2"])
        healthy = pattern(self.seed, 501, PAYLOAD)
        node.put(1, healthy)
        node.ok(1, 2, PAYLOAD)
        node.arm()
        node.ok(1, 3, PAYLOAD)  # Forced rotation signals retention.
        node.wait_hit("journal.retention.delay")
        start = time.monotonic()
        node.seal_ok(2, 501)
        node.ok(5, 2, unique_id=node.unique_id(2))
        node.ok(1, 4, PAYLOAD)
        require(node.ok(3, 1, 0, len(healthy)) == healthy, "healthy read during slow retention")
        foreground_ms = (time.monotonic() - start) * 1000
        require(foreground_ms < 850, "foreground lifecycle serialized behind 900 ms retention")
        node.stop(crash=True)
        node.start()
        require(node.ok(3, 1, 0, len(healthy)) == healthy and node.info(4)[2] == 0, "restart after interrupted retention")
        metrics = node.metrics(after=time.time())
        for family in ("retention_pending", "blob_audit_passes_total"):
            match = re.search(rf'^kytestore_chunkserver_{family}\{{[^\n]*\}} (\d+)$', metrics, re.M)
            require(match and int(match[1]) == int(family == "blob_audit_passes_total"), "startup maintenance " + family)
        node.stop()
        self.record("retention_isolation", delay_ms=900, foreground_ms=round(foreground_ms, 2),
                    foreground_lifecycle_ops=3, startup_reconciliation=True, restart_bytes_verified=True)

    def checkpoint_publication_crash(self, stage):
        node = self.node("checkpoint-crash-" + stage)
        site = "chunk_meta_checkpoint." + stage + "_delay"
        options = ["--chunk-meta-checkpoint-interval-us=100000", "--journal-segment-records=2"]
        node.start([(site, 1000000, 0, 1, 7, 1000000)], extra=options)
        old, new = pattern(self.seed, 71, 170), pattern(self.seed, 72, 8500)
        node.ok(1, 7, 8192)
        node.ok(2, 7, 0, len(old), old)
        node.seal_ok(7, 71)
        node.ok(1, 8, PAYLOAD)
        node.ok(5, 7, unique_id=node.uids[7])
        logical_sn = node.info(7)[4]
        node.wait_reclaimed(7)
        deadline = time.monotonic() + 4
        while node.checkpoint_head()[0] < logical_sn + 1:
            require(time.monotonic() < deadline, "initial checkpoint head missing")
            time.sleep(.01)
        base = node.checkpoint_head()[0]
        node.arm()
        node.ok(1, 9, PAYLOAD)
        publishing = node.info(9)[4]
        node.wait_hit(site)
        start = time.monotonic()
        # Retire one live instance and recreate a previously reclaimed ID while publication is held.
        node.ok(5, 8, unique_id=node.uids[8])
        node.ok(1, 7, 32768)
        node.ok(2, 7, 0, len(new), new)
        node.seal_ok(7, 72)
        sealed = node.info(7)
        for chunk in range(10, 17):
            node.ok(1, chunk, PAYLOAD)
        tail = node.info(16)[4]
        cutoff, _ = node.checkpoint_head()
        require(cutoff == (base if stage == "before_head" else publishing) and tail >= publishing + 10,
                "invalid prefix/suffix at crash")
        require(time.monotonic() - start < .85, "lifecycle stalled at checkpoint publication")
        node.stop(crash=True)
        node.start(extra=options)
        require(node.info(7)[:5] == sealed[:5] and node.ok(3, 7, 0, len(new)) == new,
                "restart lost acknowledged replacement")
        code, detail = node.call(7, 8)
        require(code == 2 or (code == 0 and decode_info(detail)[2] == 3), "retired instance revived")
        for chunk in range(9, 17):
            require(node.info(chunk)[2] == 0, "missing acknowledged suffix ID")
        node.stop()
        self.record("checkpoint_publication_crash", stage=stage, cutoff=cutoff, tail=tail,
                    verified_new_capacity=sealed[1], verified_bytes=len(new))

    def maintenance_isolation(self):
        node = self.node("maintenance-isolation")
        # A foreground lifecycle ACK must arrive while the checkpoint worker is held.
        node.start([("chunk_meta_checkpoint.finish_delay", 1000000, 0, 1, 7, 900000)],
                   extra=["--chunk-meta-checkpoint-interval-us=100000", "--request-timeout-us=2500000"])
        target, healthy = (pattern(self.seed, i, 2 * PAYLOAD) for i in (401, 402))
        node.put(1, target)
        node.seal_ok(1, 4001)
        node.put(2, healthy)
        baseline_chunk_journal_sn = node.info(2)[4]
        deadline = time.monotonic() + 3
        while node.checkpoint_head()[0] < baseline_chunk_journal_sn:
            require(time.monotonic() < deadline, "initial chunk_meta_checkpoint did not cover fixture")
            time.sleep(.01)
        node.arm()
        node.ok(1, 3, PAYLOAD)
        node.wait_hit("chunk_meta_checkpoint.finish_delay")
        suffix = b"verified append"
        before = time.monotonic()
        with node.connect() as lifecycle:
            lifecycle.sendall(frame(1, 4, PAYLOAD))
            require(node.ok(3, 1, 0, len(target)) == target, "read blocked during chunk_meta_checkpoint")
            node.ok(2, 2, len(healthy), len(suffix), suffix)
            healthy += suffix
            require(node.ok(3, 2, 0, len(healthy)) == healthy, "incorrect data during chunk_meta_checkpoint")
            data_ms = (time.monotonic() - before) * 1000
            require(select.select([lifecycle], [], [], .5)[0], "foreground Create waited for checkpoint IO")
            require(response(lifecycle)[0] == 0, "Create during checkpoint failed")
            create_ms = (time.monotonic() - before) * 1000
            require(create_ms < 800 and node.checkpoint_head()[0] == baseline_chunk_journal_sn, "Create crossed the delayed publication")
        metrics = node.metrics(after=time.time())
        appends = re.search(r'^kytestore_chunkserver_chunk_meta_checkpoint_overlapping_appends_total\{[^\n]*\} (\d+)$', metrics, re.M)
        require(appends and int(appends[1]) >= 1, "no observed append during checkpoint")
        node.stop(crash=True)
        # Persist a retryable Broken target before arming the native IO completion hold.
        node.start([("spdk.read", 1000000, 0, 3, 7, 0)], arm_on_start=True, extra=["--io-depth=1"])
        require(node.info(1)[2] == 2 and node.info(1)[5] & 8, "missing recovery target")
        require(node.info(2)[2] == 0, "healthy witness damaged")
        node.stop(crash=True)
        # A cold Blob also issues metadata IO. Target the sealed footer page itself.
        footer = node.footer_offset(1)
        node.start([("aio.hang", 1000000, 0, 1, 24, 0)],
                   extra=["--chunk-meta-checkpoint-interval-us=100000", "--recovery-io-timeout-us=250000"],
                   fault_read_offset=footer)
        node.arm()
        node.wait_hit("aio.hang", timeout=9)  # No foreground data IO before the first five-second recheck.
        require(node.ok(3, 1, 0, 1) == target[:1], "readonly prefix unavailable during recheck")
        require(node.ok(3, 2, 0, len(healthy)) == healthy, "healthy read stalled behind recovery")
        node.ok(2, 2, len(healthy), len(suffix), suffix)
        healthy += suffix
        require(node.ok(3, 2, 0, len(healthy)) == healthy, "healthy append failed during recovery")
        node.ok(1, 5, PAYLOAD)
        cutoff = node.info(5)[4]
        deadline = time.monotonic() + 3
        while node.checkpoint_head()[0] < cutoff:
            require(time.monotonic() < deadline, "stalled recheck prevented chunk_meta_checkpoint rotation")
            time.sleep(.02)

        def counters(text, task):
            return tuple(int(re.search(rf'^kytestore_chunkserver_maintenance_{name}_total\{{[^\n]*task="{task}"[^\n]*\}} (\d+)$',
                                       text, re.M)[1]) for name in ("started", "completed"))
        early = node.metrics(after=time.time())
        time.sleep(5.1)
        late = node.metrics(after=time.time())
        started, completed = counters(late, "recovery")
        require(counters(early, "recovery") == (1, 1) and started == completed and completed >= 2,
                "scheduler did not finish the timed-out recheck and revisit the pending IO")
        require(node.info(1)[2] == 2 and
                node.logs[-1].read_text().count("recovery_io_timeout chunk=1 ") == 1,
                "recheck reopened the Chunk or submitted a duplicate inspection")
        cp_early, cp_late = counters(early, "chunk_meta_checkpoint")[1], counters(late, "chunk_meta_checkpoint")[1]
        require(cp_late > cp_early, "chunk_meta_checkpoint stopped while recovery hung")
        for name, depth in (("io_pending", 1), ("io_wait", 0)):
            require(re.search(rf'kytestore_chunkserver_queue_depth\{{[^\n]*queue="{name}"[^\n]*\}} {depth}$', late, re.M),
                    f"unexpected {name} depth while recovery hung")
        node.stop(crash=True)
        node.start([("aio.hang", 1000000, 0, 1, 24, 0)], extra=["--io-depth=1", "--request-timeout-us=150000"],
                   fault_read_offset=footer)
        node.arm()
        node.wait_hit("aio.hang", timeout=9)
        before = time.monotonic()
        code, _ = node.call(3, 2, 0, PAYLOAD)
        wait_ms = (time.monotonic() - before) * 1000
        require(code == 10, "healthy read did not report deadline at IO depth one")
        require(node.info(2)[2] == 0 and node.info(1)[2] == 2, "control RPC or chunk isolation lost at IO depth one")
        node.stop(crash=True)
        node.start()
        deadline = time.monotonic() + 9
        while node.info(1)[2] == 2:
            require(time.monotonic() < deadline, "recheck did not recover after restart")
            time.sleep(.02)
        require(node.info(1)[2] == 1 and node.ok(3, 1, 0, len(target)) == target, "invalid recovered sealed data")
        require(node.ok(3, 2, 0, len(healthy)) == healthy, "incorrect writable witness after restart")
        node.stop()
        self.record("maintenance_isolation", delayed_chunk_meta_checkpoint_us=900000, data_ops_ms=round(data_ms, 2),
                    create_ms=round(create_ms, 2), overlapping_journal_appends=int(appends[1]),
                    recovery_started=started, recovery_completed=completed,
                    chunk_meta_checkpoint_completions_during_hold=cp_late-cp_early, anchored_chunk_journal_sn=cutoff,
                    io_pending=1, io_wait=0, depth_one_read_code=code, depth_one_wait_ms=round(wait_ms, 2),
                    restart_bytes_verified=True)

    def startup_footer_failure(self):
        from append_decision import info
        payload, witness = b"sealed data still readable", b"independent writable chunk"
        for site, hits, delay in (("aio.target_read_error", 1, 0), ("aio.target_read_error", 3, 0),
                                  ("aio.target_read_delay", 1, 850000), ("aio.hang", 1, 0)):
            node = self.node(f"startup-footer-{site}-{hits}")
            node.start()
            node.put(1, payload)
            node.finalize(1, len(payload), 1, 53)
            before = info(node, 1)
            node.put(2, witness)
            node.put(3, witness)
            node.finalize(3, len(witness), 1, 54)
            node.stop()
            footer = node.footer_offset(1)
            depth = 1 if site == "aio.target_read_error" else 2
            node.start([(site, 1000000, 0, hits, 24, delay)],
                       ["--recovery-io-timeout-us=150000", f"--io-depth={depth}", f"--max-open-handles={depth}"], arm_on_start=True,
                       fault_read_offset=footer)
            node.wait_hit(site, hits)
            state = info(node, 1)
            exhausted = hits == 3 or site != "aio.target_read_error"
            if exhausted:
                require(state["axes"] == 5 and state["flags"] & 8 and state["reasons"] & 16 and state["sn"] > before["sn"],
                        f"failed footer not journaled as sealed, read-only and pending recheck: {state}")
                require("chunk_recovery_io_exhausted chunk=1 " in node.logs[-1].read_text(), "no isolation diagnostic")
            else:
                require(state["axes"] == 1 and not state["reasons"] and state["sn"] == before["sn"],
                        f"successful footer retry damaged metadata: {state}")
            require(node.ok(3, 1, 0, len(payload)) == payload, "verified sealed data lost")
            require(info(node, 3)["axes"] == 1 and node.ok(3, 3, 0, len(witness)) == witness, "healthy footer misclassified")
            node.ok(2, 2, len(witness), 1, b"!")
            require(node.ok(3, 2, 0, len(witness)+1) == witness+b"!", "healthy chunk unavailable")
            if delay:
                limit = time.monotonic() + 3
                while "recovery_io_late_completion" not in node.logs[-1].read_text():
                    require(time.monotonic() < limit, "late completion not reaped")
                    time.sleep(.02)
                limit = time.monotonic() + 8
                while info(node, 1)["axes"] != 1:
                    require(time.monotonic() < limit, "maintainer did not verify the footer again")
                    time.sleep(.05)
            node.stop(crash=(site == "aio.hang"))
            node.start()
            require(node.ok(3, 1, 0, len(payload)) == payload and
                    node.ok(3, 2, 0, len(witness)+1) == witness+b"!", "restart byte mismatch")
            node.stop()
            self.record("startup_footer_failure", fault=site, hits=hits, io_depth=depth, handles=depth,
                        marked_readonly=exhausted, healthy_rw=True, sealed_bytes_verified=True,
                        late_callback_reaped=bool(delay), maintainer_verified=bool(delay))

    def recovery_read_isolation(self):
        node = self.node("recovery-read-isolation")
        data = {i: pattern(self.seed, i, PAYLOAD + i) for i in range(1, 6)}
        node.start()
        for i, content in data.items():
            node.ok(1, i, 8 * PAYLOAD, 0)
            node.ok(2, i, 0, len(content), content)
            if i != 2:
                node.seal_ok(i, 800 + i)
        sealed_chunk_journal_sn = node.info(1)[4]
        node.stop(crash=True)
        node.start(rules=[("spdk.read", 1000000, 0, 1, 7, 0)], arm_on_start=True)
        require("io_retries=1 deferred=0" in node.logs[-1].read_text(), "single EIO did not recover at startup")
        require(node.info(1)[4] == sealed_chunk_journal_sn and node.ok(3, 1, 0, len(data[1])) == data[1], "spurious transition")
        node.stop(crash=True)

        # Deliver three faults to each of four known IDs in order. The previous
        # restart exercises the default parallel scan and one transient read error.
        node.start(rules=[("spdk.read", 1000000, 0, 12, 24, 0)], arm_on_start=True, extra=["--io-depth=1"])
        require("io_retries=8 deferred=4" in node.logs[-1].read_text(), "wrong startup retry isolation")
        pending = {}
        for i in range(1, 5):
            _, _, state, _, chunk_journal_sn, flags = node.info(i)
            require(state == 2 and flags & 8, "pending chunk did not stay readonly")
            expected = (17, None) if i == 2 else (0, data[i][:1])
            code, body = node.call(3, i, 0, 1)
            require(code == expected[0] and (code or body == expected[1]), "pending read disagreed with known EOF")
            require(node.call(2, i, node.info(i)[0], 1, b"x")[0] == 20, "pending Chunk accepted an append")
            pending[i] = chunk_journal_sn
        require(node.ok(3, 5, 0, len(data[5])) == data[5], "healthy Chunk unavailable")
        node.ok(5, 3, unique_id=node.unique_id(3))
        deletion_sn = node.info(3)[4]
        require(node.call(1, 3)[0] == 8, "pending logical deletion allowed same-ID Create")
        node.stop(crash=True)

        def check_pending():
            for i in (1, 2, 4):
                info = node.info(i)
                require(info[2] == 2 and info[4] == pending[i] and info[5] & 8, "lost durable recovery target")
        node.start(extra=["--chunk-meta-checkpoint-interval-us=100000"])
        check_pending()  # Journal replay without a base chunk_meta_checkpoint.
        deadline = time.monotonic() + 3
        while node.checkpoint_head()[0] < deletion_sn:
            require(time.monotonic() < deadline, "chunk_meta_checkpoint did not cover pending recovery")
            time.sleep(.02)
        node.stop(crash=True)

        def corrupt_footer(image):
            pages = [pos for pos in range(0, len(image), PAGE) if image[pos+8:pos+21] == b"KYTE-SEALED-1"
                     and struct.unpack_from("<Q", image, pos+40)[0] == 4]
            require(len(pages) == 1, "sealed footer fixture")
            image[pages[0]] ^= 1
        node.mutate(corrupt_footer)
        fallback = self.seed % 2 == 0
        if fallback:
            _, generation = node.checkpoint_head()
            with (node.meta / f"chunk_meta_checkpoint.{generation}").open("r+b", buffering=0) as snapshot:
                snapshot.write(b"X")
                os.fsync(snapshot.fileno())
        node.start(rules=[("spdk.read", 1000000, 0, 1, 7, 0), ("spdk.flush", 1000000, 0, 1, 24, 0)])
        check_pending()  # Anchored chunk_meta_checkpoint, or its previous-generation replay chain.
        node.arm()
        deadline = time.monotonic() + 9
        while node.info(4)[5] & 8:
            require(time.monotonic() < deadline, "background recovery did not reach other chunks")
            time.sleep(.025)
        node.wait_hit("spdk.read")
        node.wait_hit("spdk.flush")
        require(node.info(1)[4] == pending[1] and node.info(1)[5] & 8, "failed recheck published a transition")
        require(node.info(2)[4] == pending[2] and node.info(2)[5] & 8, "failed storage barrier reopened the Chunk")
        require(node.info(4)[2] == 2 and node.ok(3, 4, 0, 1) == data[4][:1], "damaged footer cleared Broken")
        require(re.search(r'^kytestore_chunkserver_recovery_pending_chunks\{[^\n]*\} 2$', node.metrics(after=time.time()), re.M),
                "pending gauge did not distinguish definite damage")
        node.disarm()
        deadline = time.monotonic() + 9
        while node.info(1)[2] == 2 or node.info(2)[2] == 2:
            require(time.monotonic() < deadline, "sealed Chunk did not recover in next pass")
            time.sleep(.025)
        length, _, state, seal_time, repaired_chunk_journal_sn, flags = node.info(1)
        require((length, state, seal_time) == (len(data[1]), 1, 801) and repaired_chunk_journal_sn > pending[1] and not flags & 8,
                "incorrect restoration of Sealed")
        require(node.call(2, 1, length, 1, b"x")[0] == 19, "Sealed became writable")
        node.ok(2, 2, len(data[2]), 1, b"w")
        data[2] += b"w"
        node.wait_reclaimed(3)
        data[3] = b"new incarnation"
        node.put(3, data[3])
        chunk_journal_sns = {i: node.info(i)[4] for i in data}
        node.stop(crash=True)
        node.start()
        for i in (1, 2, 3, 5):
            require(node.ok(3, i, 0, len(data[i])) == data[i], "incorrect bytes after repair and restart")
        require(node.ok(3, 4, 0, 1) == data[4][:1] and all(node.info(i)[4] == chunk_journal_sn for i, chunk_journal_sn in chunk_journal_sns.items()),
                "restart changed a settled repair")
        node.stop()
        self.record("recovery_read_isolation", startup_retries=8, quarantined=4, sealed_restored=1,
                    writable_restored=1, deleted_recreated=1, corrupt_still_broken=1,
                    previous_chunk_meta_checkpoint_fallback=fallback, storage_barrier_timeout_verified=True, final_chunk_journal_sns=chunk_journal_sns)

    def seal_footer_recovery(self):
        node = self.node("seal-footer-recovery")
        node.start()
        sealed = {42: b"", 3: pattern(self.seed, 71, 2 * PAYLOAD + 17), 19: pattern(self.seed, 72, PAYLOAD)}
        for chunk, data in sealed.items():
            node.ok(1, chunk)
            if data:
                node.ok(2, chunk, 0, len(data), data)
        witness = pattern(self.seed, 73, PAYLOAD)
        node.put(7, witness)
        journal = node.meta / "chunk_op_journal"
        before = journal.stat().st_size
        for chunk in sealed:
            node.seal_ok(chunk, 800 + chunk)
        node.stop()
        with journal.open("r+b") as output:
            require(output.seek(0, os.SEEK_END) == before + 2 * len(sealed) * PAGE, "unexpected lifecycle fixture")
            output.truncate(before)
            os.fsync(output.fileno())
        node.start([("aio.flush_submit_error", 1000000, 0, 1, 7, 0)],
                   expected_error="SPDK device flush", arm_on_start=True)
        require(journal.stat().st_size == before and "fault_hit site=aio.flush_submit_error" in node.logs[-1].read_text(),
                "recovery published a Seal without the startup device barrier")
        # Force chunk_meta_checkpoint rotation while publishing several footer-derived Seals.
        seen_chunk_journal_sn = {}
        for attempt in range(2):
            node.start(extra=["--journal-segment-records=2"])
            for chunk, data in sealed.items():
                length, _, state, seal_time, chunk_journal_sn, _ = node.info(chunk)
                require((length, state, seal_time) == (len(data), 1, 800 + chunk), "lost or changed Seal")
                require(node.call(2, chunk, length, 1, b"x")[0] == 19, "sealed chunk accepted an append")
                require(node.ok(3, chunk, 0, length) == data, "incorrect bytes from recovered seal")
                if attempt:
                    require(chunk_journal_sn == seen_chunk_journal_sn[chunk], "second recovery duplicated the Seal record")
                seen_chunk_journal_sn[chunk] = chunk_journal_sn
            node.verify(7, witness, len(witness))
            node.stop()
        self.record("seal_footer_recovery", records_removed=2*len(sealed), seal_chunk_journal_sns=seen_chunk_journal_sn,
                    late_writes_rejected=True, startup_flush_error_fenced=True, verified_restarts=2)

    def normal_service(self):
        node = self.node("normal-service")
        options = ["--spdk-chunk-mib=1", "--journal-segment-records=4", "--chunk-meta-checkpoint-interval-us=100000"]
        node.start(extra=options)
        chunks = range(1, 9)
        writes = 64
        sizes = (31, PAYLOAD, 3 * PAYLOAD + 17, 512)
        started = time.monotonic()
        def write_read(chunk):
            expected = bytearray()
            node.ok(1, chunk)
            with node.connect() as stream:
                for seq in range(writes):
                    data = pattern(self.seed + seq, chunk, sizes[seq % len(sizes)])
                    node.ok(2, chunk, len(expected), len(data), data, stream)
                    require(node.ok(3, chunk, len(expected), len(data), stream=stream) == data, "incorrect normal read")
                    expected.extend(data)
            return bytes(expected)
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(chunks)) as pool:
            expected = dict(zip(chunks, pool.map(write_read, chunks)))
        node.stop()
        node.start(extra=options)
        for chunk, data in expected.items():
            node.verify(chunk, data, len(data))
        node.ok(5, 1, unique_id=node.unique_id(1))
        node.wait_reclaimed(1)
        replacement = pattern(self.seed, 99, PAYLOAD)
        node.put(1, replacement)
        node.stop(crash=True)
        node.start(extra=options)
        expected[1] = replacement
        for chunk, data in expected.items():
            node.verify(chunk, data, len(data))
        node.stop()
        self.record("normal_service", workers=len(chunks), verified_write_read_pairs=writes * len(chunks),
                    recreated_id_verified=True, verified_restarts=2, seconds=time.monotonic() - started)

    def sdk_delete_reconcile(self):
        import ctypes as c
        sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools/bench_tool"))
        from replica_repair import client, verify

        node=self.node("sdk-delete-reconcile")
        node.start([("rpc.send_error",1000000,0,1,7,0)])
        library=self.binary.parent/"libkytestore_client.so"
        node.put(83,b"before")
        uid=node.unique_id(83)
        sn=node.info(83)[4]

        def delete(session):
            lib,handle=session
            lib.kytestore_chunk_delete.argtypes=[c.c_void_p,c.c_uint64,c.c_uint64,c.c_void_p]
            return lib.kytestore_chunk_delete(handle,83,uid,c.create_string_buffer(256))

        with client(library,node.port) as session:
            verify(session,83,b"before")
            node.arm()
            require(delete(session)==0,"SDK could not reconcile a dropped Delete reply")
            node.wait_hit("rpc.send_error")
            node.disarm()
        tomb=node.info(83)
        require(tomb[2]==3 and tomb[4]==sn+1,"Delete was journaled twice")
        node.wait_reclaimed(83)
        with client(library,node.port) as session:
            require(delete(session)==2,"fresh Delete of a reclaimed chunk must return NotFound")
            node.put(83,b"after")
            require(delete(session)==4,"stale Delete must return Conflict after recreation")
            verify(session,83,b"after")
        node.stop()
        self.record("sdk_delete_reconcile", dropped_reply="ok",fresh_absence="not_found",recreated="conflict")

    def inventory_restart(self):
        # An MS may resume an in-flight page after a CS restart. Only the new directory incarnation
        # may enumerate recovered slots, and a scan must leave acknowledged data intact.
        node = self.node("inventory-restart")
        node.start()
        ids = self.rng.sample(range(100, 9999), 6)
        model = {i: pattern(self.seed, i, 4097) for i in ids}
        for i, payload in model.items():
            node.put(i, payload)
        identity = dict(node.uids)
        def fetch(cursor, limit, expected=0):
            with node.connect() as stream:
                stream.sendall(frame((1 << 56) | 8, cursor[0], cursor[1], limit, unique_id=cursor[2]))
                code, body = response(stream)
            require(code == expected, f"inventory returned {code} instead of {expected}")
            if expected:
                return
            require(len(body) >= 24 and (len(body)-24) % 32 == 0, "malformed inventory page")
            return struct.unpack_from("!3Q", body), list(struct.iter_unpack("!4Q", body[24:]))
        old, _ = fetch((0, 0, 0), 2)
        require(old[1] < old[2], "test needs a partial inventory cursor")
        node.stop(crash=True)
        node.start()
        fetch(old, 2, 4)
        cursor, seen = (0, 0, 0), {}
        while True:
            prior = cursor
            cursor, entries = fetch(cursor, self.rng.randint(1, 3))
            require(cursor[0] != old[0] and cursor[1] > prior[1], "stale or nonadvancing cursor")
            for chunk, uid, tag, _ in entries:
                require(chunk not in seen and tag == 0, "duplicate or misattributed unit")
                seen[chunk] = uid
            if cursor[1] == cursor[2]:
                break
        require(seen == identity, "inventory changed the set of acknowledged instances")
        for chunk, payload in model.items():
            require(node.ok(3, chunk, 0, len(payload)) == payload, "inventory or restart changed data")
        node.stop()
        self.record("inventory_restart", live_units=len(seen), stale_cursor="conflict")

    def smoke(self, trials):
        from rtc import run as multi_rtc
        multi_rtc(self)
        # Each cycle visits disk, journal and memory faults in a seeded order.
        sites = [("spdk.write_complete", 2), ("journal.write", 15), ("memory.dma", 2)]
        for i in range(trials):
            if i % len(sites) == 0:
                self.rng.shuffle(sites)
            site, operation = sites[i % len(sites)]
            self.fault_trial(i, site, operation, 1000000)
            self.crash_trial(i)
        self.repair_page_sequences()
        self.inventory_restart()

    def run(self, trials):
        from replica_faults import run as replica_faults
        from rpc_trace import run as slow_rpc
        self.integrity()
        self.missing_journal()
        self.full_journal()
        self.geometry()
        self.allocation_pressure()
        self.resize_failure_and_seal()
        self.concurrent_append()
        self.immutable_prefix()
        self.chunk_headers()
        self.checkpoint_eof_hint()
        self.crash_first_append()
        self.zero_suffix()
        self.append_recovery()
        from append_decision import run as append_decisions
        append_decisions(self)
        self.broken_read_policy()
        self.stale_suffix_sequence()
        self.write_sequence_barrier()
        self.repair_page_sequences()
        self.inventory_restart()
        from rtc import run as multi_rtc
        multi_rtc(self)
        from target_binding import run as target_binding
        target_binding(self)
        self.network_crc()
        scenarios = [("spdk.write", 2), ("spdk.write_complete", 2), ("spdk.read", 3),
                     ("spdk.create", 1), ("spdk.create_header", 1), ("spdk.delete", 5), ("spdk.flush", 15),
                     ("journal.write", 15), ("journal.sync", 15), ("memory.dma", 2),
                     ("memory.budget", 3), ("rpc.receive_error", 2), ("rpc.send_error", 2),
                     ("spdk.poll", 3), ("rpc.send", 3), ("aio.submit_error", 3), ("aio.flush_delay", 15),
                     ("journal.write", 1), ("journal.sync", 1), ("journal.write", 5), ("journal.sync", 5)]
        for i, (site, operation) in enumerate(scenarios):
            self.fault_trial(i, site, operation, 1000000)
        for i, mode in enumerate(("header", "partial", "sent", "acked", "delete", "seal")):
            self.crash_trial(i, mode)
        for i in range(trials):
            site, operation = self.rng.choice(scenarios)
            self.fault_trial(i + len(scenarios), site, operation, self.rng.choice([100000, 350000, 800000]))
            self.crash_trial(i+6)
        self.cpu_pressure()
        self.concurrent_faults()
        self.slow_write_admission()
        self.qps_limit()
        for stage in ("seal", "create"):
            self.flush_stall(stage)
        for queue in ("writer", "io_slot"):
            self.queued_deadline(queue)
        self.queued_read_deadline()
        self.pending_delete_reclaim()
        self.deletion_checkpoint_space()
        for site in ("journal.write", "journal.sync"):
            self.fenced_recreate_delete(site)
        for site in ("aio.submit_error", "spdk.write_complete"):
            self.append_failure_prefix(site)
        for site in ("aio.flush_submit_error", "aio.flush_complete_error"):
            self.flush_error(site)
        self.crash_during_flush()
        self.shutdown_with_late_completion()
        self.adaptive_admission()
        self.hang("read")
        self.hang("append")
        self.seal_footer_recovery()
        self.independent_creates()
        self.concurrent_creates()
        self.recovery_read_isolation()
        self.startup_footer_failure()
        from recovery_receipts import startup, receipts
        startup(self)
        receipts(self)
        self.retention_isolation()
        self.maintenance_isolation()
        for stage in ("before_head", "after_head"):
            self.checkpoint_publication_crash(stage)
        self.normal_service()
        replica_faults(self, trials)
        slow_rpc(self)
        self.sdk_delete_reconcile()


def run(binary, root, image_root, seed, trials, create_scale=None, replica_only=False, scrub_only=False, smoke_only=False):
    global IMAGE_ROOT
    IMAGE_ROOT = image_root
    NODES.clear()
    suite = ReliabilitySuite(binary, root, seed)
    status = "failed"
    error = None
    try:
        if create_scale:
            suite.concurrent_creates(*create_scale)
        elif smoke_only:
            suite.smoke(trials)
        elif scrub_only:
            from replica_faults import maintenance, throttled_automatic_repair
            throttled_automatic_repair(suite)
            maintenance(suite)
        elif replica_only:
            from replica_faults import run as replica_faults
            replica_faults(suite, trials)
        else:
            suite.run(trials)
        status = "availability_gaps" if suite.gaps else "passed"
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        cleanup_errors = []
        for node in NODES:
            if node.process is not None:
                try:
                    node.stop(crash=True)
                except Exception as exc:
                    cleanup_errors.append(str(exc))
        if cleanup_errors:
            status = "failed"
        (root / "results.json").write_text(json.dumps(dict(status=status, seed=seed,
            observations=suite.rows, gaps=suite.gaps, error=error, cleanup_errors=cleanup_errors), indent=2) + "\n")
        if status == "passed":
            for node in NODES:
                if node.image_directory.exists():
                    shutil.rmtree(node.image_directory)
    return int(status != "passed")
