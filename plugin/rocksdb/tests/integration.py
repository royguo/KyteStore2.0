"""Exercise three independent RocksDB clients against one disposable KyteStore database directory."""
import argparse
import os
from pathlib import Path
import selectors
import signal
import subprocess
import tempfile
import time
import uuid


def verify(condition, message):
    if not condition:
        raise RuntimeError(message)


class Client:
    def __init__(self, binary, coordinator, directory, mode, log, *, namespace=(), expect_busy=False):
        self.proc = subprocess.Popen([binary, *namespace, coordinator, directory, mode, str(log)], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, text=True, bufsize=1)
        try:
            initial = self.line()
            if expect_busy:
                verify(initial.startswith("ERR ") and "busy" in initial.lower(), initial)
                verify(self.proc.wait(15) != 0, "competing Primary was accepted")
            else:
                verify(initial == "READY", initial)
        except BaseException:
            self.kill()
            raise

    def line(self):
        with selectors.DefaultSelector() as selector:
            selector.register(self.proc.stdout, selectors.EVENT_READ)
            verify(selector.select(60), "timed out waiting for client")
        result = self.proc.stdout.readline()
        verify(result, f"client exited with {self.proc.poll()}")
        return result.rstrip("\n")

    def request(self, command, expected=None):
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()
        answer = self.line()
        if expected is not None:
            verify(answer == expected, f"{command}: {answer!r}, expected {expected!r}")
        return answer

    def close(self):
        self.request("close", "CLOSED")
        verify(self.proc.wait(15) == 0, "client failed to close")

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait(15)


def run(build, coordinator, logs, tools):
    directory = "test/rocksdb-" + uuid.uuid4().hex
    print(f"Database {directory}", flush=True)
    runtime = os.environ.copy()
    if tools != build:
        runtime.pop("LD_LIBRARY_PATH", None)
    subprocess.run([build / "kyte-rocksdb-secondary-test", coordinator, directory + "/wal-timeout", logs / "wal-timeout"],
                   check=True, timeout=90)
    print("PASS Secondary WAL timeout retry, reader isolation and recovery after Flush", flush=True)
    fixture = logs / "local-table"
    subprocess.run([tools / "db_bench", f"--db={fixture}", "--benchmarks=fillseq,flush", "--num=16",
                    "--compression_type=none"], env=runtime, check=True, timeout=60, stdout=subprocess.DEVNULL)
    file_directory = directory + "/file-contract"
    subprocess.run([build / "kyte-rocksdb-namespace-test", coordinator, file_directory, fixture],
                   check=True, timeout=90)
    published = next(fixture.glob("*.sst")).name
    healthy = subprocess.check_output([tools / "kyte-rocksdb-admin", coordinator, file_directory + "/healthy", "inspect",
                                       "sst_dump"], env=runtime, text=True, timeout=60)
    verify(f"/db/{published} OK" in healthy and "99999999.sst" not in healthy, "verified an unpublished SST")
    damaged = subprocess.run([tools / "kyte-rocksdb-admin", coordinator, file_directory + "/damaged", "inspect", "sst_dump"],
                             env=runtime, capture_output=True, text=True, timeout=60)
    verify(damaged.returncode == 1 and published in damaged.stderr
           and "checksum" in damaged.stderr.lower(), f"missed a damaged SST: {damaged.stdout} {damaged.stderr}")
    print("PASS published SST verification, unpublished compaction exclusion and damaged-block exit status", flush=True)
    print("PASS delayed table open, atomic file replacement and interrupted-retirement replay", flush=True)
    # Reuse this registry entry between runs on the disposable test cluster. Each database directory is unique.
    namespace = ("--namespace-id", "65495", "--namespace-name", "kytestore-rocksdb-integration")
    clients = []
    def start(mode, label, *, scope=namespace, **kwargs):
        name = "/" + directory + "/" if mode == "secondary" else directory
        c = Client(build / "kyte-rocksdb-test", coordinator, name, mode, logs / label, namespace=scope, **kwargs)
        clients.append(c)
        return c

    def admin(*args, scope=namespace, ok=True):
        p = subprocess.run([tools / "kyte-rocksdb-admin", *scope, coordinator, directory, *args], env=runtime, text=True,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
        verify((p.returncode == 0) == ok, f"admin {args}: {p.stdout} {p.stderr}")
        return dict(line.split() for line in p.stdout.splitlines()) if args == ("owners",) else p.stdout

    try:
        a = start("primary", "a")
        b = start("secondary", "b", scope=namespace[:2])
        c = start("secondary", "c")
        start("primary", "competing", expect_busy=True)
        admin("collect", ok=False)
        verify(len(admin("owners")) == 3, "wrong registration count")
        verify(b.request("put bad value").startswith("ERR "), "Secondary accepted a write")
        a.request("put marker wal", "OK ")
        b.request("catchup", "OK ")
        b.request("get marker", "OK wal")
        other = start("primary", "default", scope=())
        other.request("put marker default", "OK ")
        foreign = admin("owners", scope=())["members/primary"]
        admin("release-fenced", "members/primary", foreign, ok=False)
        verify(admin("owners", scope=()) == {"members/primary": foreign}, "wrong namespace released the Primary")
        verify(admin("inspect", "ldb", "get", "marker", scope=()).strip() == "default", "default inspection leaked")
        other.close()
        admin("collect", scope=())
        print("PASS same directory in two namespaces, ID-only Secondary, isolated owners and collection", flush=True)
        print("PASS active WAL visibility and exclusive Primary", flush=True)
        owners = admin("owners")
        verify(admin("inspect", "ldb", "get", "marker").strip() == "wal", "ldb missed an unflushed WAL write")
        verify("marker" in admin("inspect", "ldb", "scan", "1"), "ldb scan missed the live key")
        a.request("put --db=/other literal", "OK ")
        verify(admin("inspect", "ldb", "get", "--db=/other").strip() == "literal", "ldb parsed a key as an option")
        verify(admin("inspect", "ldb", "--hex", "get", "0x6D61726B6572").strip().lower() == "0x77616c",
               "ldb hex lookup did not return the exact value bytes")
        verify(admin("inspect", "ldb", "get", "missing").strip() == "Key not found", "missing key reported as present")
        admin("inspect", "db_bench", "fillseq", ok=False)
        verify(admin("owners") == owners, "inspection changed database ownership")

        a.request("batch marker A", "OK ")
        a.request("flush", "OK ")
        c.request("catchup", "OK ")
        c.request("hold", "OK ")
        old_files = set(a.request("ssts").removeprefix("OK ").strip(",").split(","))
        verify(old_files and "" not in old_files, "missing flushed SST")
        table = sorted(old_files)[0]
        verify(f"/db/{table} OK" in admin("inspect", "sst_dump", table), "explicit SST checksum missing")
        verify(f"/db/{table} OK" in admin("inspect", "sst_dump"), "directory checksum missed a live SST")
        admin("inspect", "sst_dump", "99999999.sst", ok=False)
        bench = admin("inspect", "db_bench", "readseq", "8")
        verify("readseq" in bench and " 8 operations;" in bench, f"remote benchmark did not read eight keys: {bench}")
        for workload in ("readreverse", "readrandom"):
            verify(" 8 operations;" in admin("inspect", "db_bench", workload, "8"), f"{workload} did not execute")
        with subprocess.Popen([tools / "kyte-rocksdb-admin", *namespace, coordinator, directory, "inspect", "db_bench", "readrandom",
                               "99999999"], env=runtime, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              start_new_session=True) as running:
            try:
                deadline = time.monotonic() + 15
                while admin("owners") == owners:
                    verify(time.monotonic() < deadline and running.poll() is None, "benchmark failed to register")
                    time.sleep(0.05)
                running.terminate()
                verify(running.wait(15) == 128 + signal.SIGTERM, "inspection failed to forward cancellation")
            finally:
                if running.poll() is None:
                    os.killpg(running.pid, signal.SIGKILL)
        verify(admin("owners") == owners, "SST inspection or benchmark leaked a Secondary")
        print("PASS online ldb WAL read, bounded scan, SST checksums and read-only db_bench with an active Primary", flush=True)
        for value in "BCD":
            a.request(f"batch marker {value}", "OK ")
            a.request("flush", "OK ")
        a.request("compact", "OK ")
        new_files = set(a.request("ssts").removeprefix("OK ").strip(",").split(","))
        verify(old_files - new_files, "compaction did not retire the original SST")
        c.request("catchup", "OK ")
        c.request("get marker", "OK D")
        c.request("held data/159", "OK 8192-A")
        print("PASS retired SST, held iterator and independently advancing Secondary", flush=True)

        a.request("put committed durable", "OK ")
        old_id = admin("owners")["members/primary"]
        a.kill()
        start("primary", "blocked", expect_busy=True)
        admin("release-fenced", "members/primary", "00000000000000010000000000000001", ok=False)
        admin("release-fenced", "members/primary", old_id)
        recovered = start("primary", "recovered")
        recovered.request("get committed", "OK durable")
        admin("release-fenced", "members/primary", old_id, ok=False)
        recovered.request("put later resumed", "OK ")
        b.request("catchup", "OK ")
        b.request("get later", "OK resumed")
        recovered.close()
        b.close()
        members = admin("owners")
        verify(len(members) == 1, members)
        c.kill()
        admin("collect", ok=False)
        name, identity = next(iter(members.items()))
        admin("release-fenced", name, identity)
        admin("collect")
        admin("collect")
        verify(not admin("owners"), "leaked ownership")
        fresh = start("secondary", "fresh")
        fresh.request("get later", "OK resumed")
        fresh.close()
        print("PASS crash recovery, stale ownership rejection and quiescent reclamation", flush=True)
    finally:
        for c in clients:
            if c.proc.poll() is None:
                try:
                    c.close()
                except Exception:
                    c.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--coordinator", required=True, help="test cluster Coordinator RPC seeds")
    parser.add_argument("--tools-dir", type=Path, help="operator binaries from an extracted distribution")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rocksdb-integration-") as tmp:
        run(args.build_dir.resolve(), args.coordinator, Path(tmp), (args.tools_dir or args.build_dir).resolve())
