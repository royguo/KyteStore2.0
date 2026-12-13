"""Verify the archive layout, version metadata and a consumer of the installed distribution."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile


def verify_tools(prefix, work, runtime):
    def run(tool, *args):
        result = subprocess.run([prefix / "bin" / tool, *args], cwd=work, env=runtime,
                                capture_output=True, text=True, timeout=60)
        if result.returncode:
            raise RuntimeError(f"{tool} {args}: {result.stdout}\n{result.stderr}")
        return result.stdout

    db = work / "local rocksdb"
    location = f"--db={db}"
    bench = run("db_bench", location, "--benchmarks=fillseq,flush,readrandom",
                "--num=32", "--reads=32", "--compression_type=none")
    if "fillseq" not in bench or "readrandom" not in bench or "ops/sec" not in bench:
        raise RuntimeError(f"The packaged db_bench did not execute both workloads: {bench}")
    run("ldb", location, "put", "inspection-key", "inspection-value")
    if run("ldb", location, "get", "inspection-key").strip() != "inspection-value":
        raise RuntimeError("The packaged ldb did not read back the written value")
    table = next(db.glob("*.sst"))
    if "The file is ok" not in run("sst_dump", f"--file={table}", "--command=verify"):
        raise RuntimeError("The packaged sst_dump did not verify a real SST")
    for tool, args in (("ldb", ["put", "key", "value"]), ("ldb", ["scan", "0"]), ("ldb", ["--hex", "get", "0xZ"]),
                       ("sst_dump", ["../000001.sst"]), ("db_bench", ["fillseq"])):
        result = subprocess.run([prefix / "bin/kyte-rocksdb-admin", "unused", "unused", "inspect", tool, *args],
                                cwd=work, env=runtime, capture_output=True, timeout=10)
        if result.returncode != 2:
            raise RuntimeError(f"Unexpected online arguments accepted: {tool} {args}")


def verify(archive, build_dir, coordinator):
    executables = ("/bin/kyte-rocksdb-admin", "/bin/kyte-rocksdb-example", "/bin/db_bench",
                   "/bin/ldb", "/bin/sst_dump", "/examples/run.sh")
    with tarfile.open(archive, "r:gz") as bundle:
        for member in bundle:
            if member.isdir() or (member.isfile() and member.name.endswith(executables)):
                required = 0o055
            elif member.isfile():
                required = 0o044
            else:
                continue
            if member.mode & required != required:
                raise RuntimeError(f"Private distribution member {member.name} (mode {member.mode:o})")

    with tempfile.TemporaryDirectory(dir=archive.parent) as tmp:
        prefix = Path(tmp) / "installed distribution"
        build = Path(tmp) / "consumer"
        subprocess.run(["tar", "-xzf", archive, "--same-permissions", "-C", tmp], check=True)
        (Path(tmp) / archive.name.removesuffix(".tar.gz")).rename(prefix)
        docs = prefix / "share/kytestore-rocksdb"
        plugin = json.loads((docs / "manifest.json").read_text())
        sdk = json.loads((docs / "sdk-manifest.json").read_text())
        expected = f"kytestore-rocksdb-plugin-{plugin['version']}-{plugin['architecture']}-{sdk['cxx_runtime']}.tar.gz"
        if archive.name != expected:
            raise RuntimeError(f"Expected archive {expected}, got {archive.name}")
        if not plugin.get("rocksdb_version") or plugin["kytestore_sdk_version"] != sdk["version"]:
            raise RuntimeError("Missing RocksDB version or inconsistent KyteStore SDK version in package metadata")
        if not plugin.get("db_bench_gflags_version") or not (prefix / "share/licenses/gflags/COPYING.txt").is_file():
            raise RuntimeError("Missing version or license for the bundled gflags dependency")
        subprocess.run(["cmake", "-S", docs / "examples", "-B", build,
                        "-G", "Ninja", f"-DCMAKE_PREFIX_PATH={prefix}"], check=True)
        subprocess.run(["cmake", "--build", build], check=True)
        runtime = os.environ.copy()
        runtime.pop("LD_LIBRARY_PATH", None)
        verify_tools(prefix, Path(tmp), runtime)
        for binary in (prefix / "bin/kyte-rocksdb-admin", prefix / "bin/kyte-rocksdb-example",
                       prefix / "share/kytestore-rocksdb/examples/run.sh", build / "read_write"):
            result = subprocess.run([binary], env=runtime, capture_output=True, text=True)
            if result.returncode != 2 or "Usage:" not in result.stderr:
                raise RuntimeError(f"{binary.name} did not reach its command interface: {result.stderr}")
        if coordinator:
            subprocess.run([sys.executable, Path(__file__).with_name("integration.py"), "--build-dir", build_dir,
                            "--tools-dir", prefix / "bin", "--coordinator", coordinator], check=True)
    print("PASS archive, metadata, permissions, installed CMake consumer, db_bench workloads, ldb read/write and SST checksum")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--build-dir", type=Path)
    parser.add_argument("--coordinator", help="test cluster Coordinator RPC seeds")
    args = parser.parse_args()
    if args.coordinator and not args.build_dir:
        parser.error("--coordinator requires --build-dir for the test clients")
    verify(args.archive.resolve(), args.build_dir, args.coordinator)
