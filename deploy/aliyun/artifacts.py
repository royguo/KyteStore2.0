"""Build and validate the exact software under test before allocating any machines."""

import contextlib
import hashlib
import json
import os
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


def inspect_bundle(path, sha, lib):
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


def prepare(plan, out, bundle=None):
    """Build and verify everything before paid allocation. The workload always uses the packaged server's SDK."""
    with tempfile.TemporaryDirectory(prefix="kyte-lab-build-") as scratch, contextlib.ExitStack() as cleanup:
        work = Path(scratch)
        src = work / "source"
        subprocess.run(["git", "-C", ROOT, "worktree", "add", "--quiet", "--detach", src, plan["commit"]], check=True)
        cleanup.callback(subprocess.run, ["git", "-C", ROOT, "worktree", "remove", "--force", src], check=True)
        if bundle is None:
            bundle = local_release(plan["commit"])
        if bundle is None:
            build_command([src / "build.sh", "--output", work / "output", "--build-dir", work / "build"],
                          cwd=src, env=dict(os.environ, KYTE_SKIP_TESTS="1"))
            bundle = local_release(plan["commit"], work / "output")
            if bundle is None:
                raise ValueError("expected exactly one clean server release archive for the planned commit")
        server = out / "server.tar.gz"
        if bundle.resolve() != server.resolve():
            shutil.copyfile(bundle, server)
        runtime = inspect_bundle(server, plan["commit"], work / "libkytestore_sdk.so")
        if runtime not in ("libcxx", "libstdcxx"):
            raise ValueError("unknown release C++ runtime")
        compiler = os.environ.get("CXX") or shutil.which("clang++-16") or "clang++"
        build_command([compiler, "-std=c++20", "-stdlib=" + ("libc++" if runtime == "libcxx" else "libstdc++"),
                       "-pthread", "-O2", "-I", src / "include", ROOT / "tools/bench_tool/mini_cluster_bench.cc",
                       "-L", work, "-Wl,--allow-shlib-undefined", "-lkytestore_sdk", "-o", out / "mini_cluster_bench"])
    shutil.copyfile(HERE / "observe.py", out / "observe.py")
    return {name: sha256(out / name) for name in ("server.tar.gz", "mini_cluster_bench", "observe.py")}
