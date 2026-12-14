"""Build and validate the exact software under test before allocating any machines."""

import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def sha256(path):
    with path.open("rb") as f:
        digest = hashlib.sha256()
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
        return digest.hexdigest()


def revision(ref):
    return subprocess.check_output(["git", "-C", ROOT, "rev-parse", "--verify", "--end-of-options",
                                    ref + "^{commit}"], text=True).strip()


def local_release(commit, output=None):
    output = output or ROOT / "output"
    folder = output / "release/server"
    manifest = folder / "manifest.json"
    if manifest.is_file():
        info = json.loads(manifest.read_text())
        if info.get("git_commit") == commit and info.get("working_tree_changes_sha256") is None:
            packages = list(folder.glob("*.tar.gz"))
            if len(packages) == 1:
                return packages[0]
    # The original release packager used the clean commit prefix in the archive name.
    packages = sorted(output.glob(f"kytestore-{commit[:12]}-linux-x86_64-*.tar.gz"))
    return packages[0] if len(packages) == 1 else None


def inspect_bundle(path, sha, lib, *, fdb=False, rdma=False):
    with tarfile.open(path, "r:gz") as tar:
        entries = tar.getmembers()
        manifests = [m for m in entries if m.isfile() and len(PurePosixPath(m.name).parts) == 2
                     and m.name.endswith("/manifest.json")]
        if len(manifests) != 1:
            raise ValueError("expected one release manifest")
        manifest = json.load(tar.extractfile(manifests[0]))
        if (manifest["git_commit"] != sha or manifest["working_tree_changes_sha256"] is not None or
                manifest["architecture"] != "x86_64" or manifest.get("package", "server") != "server"):
            raise ValueError("bundle must be a clean x86_64 server build of the planned commit")
        prefix = PurePosixPath(manifests[0].name).parts[0]
        files = {}
        for entry in entries:
            p = PurePosixPath(entry.name)
            if p.is_absolute() or ".." in p.parts or not p.parts or p.parts[0] != prefix:
                raise ValueError("invalid release archive path")
            if entry.issym():
                dest = PurePosixPath(entry.linkname)
                if dest.is_absolute() or ".." in dest.parts:
                    raise ValueError("release symlink escapes its directory")
            elif not entry.isfile() and not entry.isdir():
                raise ValueError("unsupported release archive entry")
            if entry.isfile():
                files[str(p.relative_to(prefix))] = entry
        if not all(f"bin/kytestore_{s}" in files for s in ("coordinator", "metaserver", "chunkserver")):
            raise ValueError("server binaries missing in bundle")
        if not any(x in files for x in ("tools/admin_tool", "bin/admin_tool")):
            raise ValueError("admin_tool missing in bundle")
        if fdb and not any(x in files for x in ("tools/blob_tool", "bin/blob_tool")):
            raise ValueError("blob_tool missing in FDB benchmark bundle")
        required = (["libfdb_c.so"] if fdb else []) + (["librdmacm.so", "libibverbs.so"] if rdma else [])
        for soname in required:
            if not any(name.startswith(("lib/" + soname, "libs/" + soname)) for name in files):
                raise ValueError(f"missing {soname} in the selected server archive")
        sdk_names = ("libs/libkytestore_sdk.so", "lib/libkytestore_sdk.so")
        libs = [entry for name, entry in files.items() if name.startswith(sdk_names)]
        if len(libs) != 1:
            raise ValueError("expected one Blob SDK shared library in the release")
        with lib.open("wb") as out:
            shutil.copyfileobj(tar.extractfile(libs[0]), out)
        return manifest.get("cxx_runtime", "libcxx")


def build_command(args, cwd=None, env=None):
    # A deadline or interruption must also stop the compiler processes spawned by the build script.
    process = subprocess.Popen(args, cwd=cwd, env=env, start_new_session=True)
    try:
        if process.wait():
            raise subprocess.CalledProcessError(process.returncode, args)
    except BaseException:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        raise


# Pinned Linux x86_64 standalone releases. Verify binary contents before any paid allocation.
FDB_VERSION = "7.4.8"
FDB_TOOLS = {"fdbserver": "ab61eba47af65c960ccf1aa0f317af1790bf1c601cbd3d6659237bdce8c69120",
             "fdbcli": "420e20b63c9137aa7df715c3751570b793fbac44383fb98a4bbd0604d48fee69"}


def fdb_tool(name, directory):
    root = os.environ.get("KYTE_FDB_ROOT")
    source = os.environ.get("KYTE_FDB_SERVER" if name == "fdbserver" else "KYTE_FDB_CLI")
    if not source and root and (Path(root) / "bin" / name).is_file():
        source = Path(root) / "bin" / name
    if not source:
        source = shutil.which(name)
    if not source:
        source = directory / name
        url = f"https://github.com/apple/foundationdb/releases/download/{FDB_VERSION}/{name}.x86_64"
        build_command(["curl", "-fsSL", "--retry", "2", "--max-time", "180", "-o", source, url])
        if sha256(source) != FDB_TOOLS[name]:
            raise ValueError(f"{name} checksum mismatch")
        source.chmod(0o755)
    version = subprocess.check_output([source, "--version"], text=True, timeout=15)
    if not re.search(r"\bv" + re.escape(FDB_VERSION) + r"\b", version):
        raise ValueError(f"expected {name} {FDB_VERSION}, got {version.splitlines()[0]}")
    return Path(source).resolve()


def cluster_payload(out, rdma):
    # The isolated guests need no public downloads or installed FDB service.
    with tempfile.TemporaryDirectory(prefix="kyte-fdb-tools-") as tmp:
        with tarfile.open(out / "cluster.tar.gz", "w:gz", compresslevel=1) as tar:
            for name in FDB_TOOLS:
                tar.add(fdb_tool(name, Path(tmp)), arcname=name)
            for name in ["topology.py", "cluster_guest.py"] + (["dev/rdma_guest.py", "dev/fio_network.py"] if rdma else []):
                tar.add(HERE / name, arcname=Path(name).name)


def prepare(plan, out, bundle=None):
    """Build and verify everything before paid allocation. The workload always uses the packaged server's SDK."""
    fdb = plan["layout"].get("metastore") == "fdb"
    rdma = plan["layout"].get("transport") == "rdma"
    with tempfile.TemporaryDirectory(prefix="kyte-lab-build-") as scratch, contextlib.ExitStack() as cleanup:
        work = Path(scratch)
        src = work / "source"
        subprocess.run(["git", "-C", ROOT, "worktree", "add", "--quiet", "--detach", src, plan["commit"]], check=True)
        cleanup.callback(subprocess.run, ["git", "-C", ROOT, "worktree", "remove", "--force", src], check=True)
        if bundle is None and not rdma:
            bundle = local_release(plan["commit"])
        if bundle is None:
            build_command([src / "build.sh", "--output", work / "output", "--build-dir", work / "build",
                           *(["--rdma"] if rdma else [])],
                          cwd=src, env=dict(os.environ, KYTE_SKIP_TESTS="1"))
            bundle = local_release(plan["commit"], work / "output")
            if bundle is None:
                raise ValueError("expected exactly one clean server release archive for the planned commit")
        server = out / "server.tar.gz"
        if bundle.resolve() != server.resolve():
            shutil.copyfile(bundle, server)
        runtime = inspect_bundle(server, plan["commit"], work / "libkytestore_sdk.so", fdb=fdb, rdma=rdma)
        if runtime not in ("libcxx", "libstdcxx"):
            raise ValueError("unknown release C++ runtime")
        compiler = os.environ.get("CXX") or shutil.which("clang++-16") or "clang++"
        build_command([compiler, "-std=c++20", "-stdlib=" + ("libc++" if runtime == "libcxx" else "libstdc++"),
                       "-pthread", "-O2", "-I", src / "include", ROOT / "tools/bench_tool/mini_cluster_bench.cc",
                       "-L", work, "-Wl,--allow-shlib-undefined", "-lkytestore_sdk", "-o", out / "mini_cluster_bench"])
    shutil.copyfile(HERE / "observe.py", out / "observe.py")
    files = ["server.tar.gz", "mini_cluster_bench", "observe.py"]
    if fdb:
        cluster_payload(out, rdma)
        files.append("cluster.tar.gz")
    return {name: sha256(out / name) for name in files}
