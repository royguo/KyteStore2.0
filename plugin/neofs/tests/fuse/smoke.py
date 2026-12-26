"""Exercise the Linux mount on the cluster runner's disposable namespace."""
from contextlib import contextmanager
from pathlib import Path
import json
import os
import re
import subprocess
import sys
import time


@contextmanager
def mounted(*args, **kwargs):
    with mounted_process(*args, **kwargs) as (directory, _):
        yield directory


@contextmanager
def mounted_process(binary, address, work, env, phase, name, immutable=False, allow_other=False, *, crash=False,
                    cache_extents=None, profile_dispatch=False, metadata_ttl_ms=None):
    directory = work / name
    directory.mkdir(exist_ok=True)
    target = f"~/{name}" if phase == "write" else str(directory)
    args = [binary, f"--coordinator={address}", "--cpus=2", "--memory-mib=256", f"--mount-target={target}"]
    if metadata_ttl_ms is not None:
        args.append(f"--metadata-ttl-ms={metadata_ttl_ms}")
    if profile_dispatch:
        args.append("--profile-dispatch=true")
    if cache_extents is not None:
        args.append(f"--cache-extents={cache_extents}")
    if allow_other:
        args.append("--allow-other=true")
    if immutable:
        args.append("--immutable-dataset=true")
    with (work / f"mount-{phase}.log").open("w") as output:
        proc = subprocess.Popen(args, stdout=output, stderr=output, env={**env, "HOME": str(work)})
        try:
            deadline = time.monotonic() + 30
            while not os.path.ismount(directory):
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("NeoFS mount failed. Check /dev/fuse and fusermount3 permissions.")
                time.sleep(.05)
            yield directory, proc.pid
            if crash:
                # Keep the test's file description open while the FUSE
                # process disappears. No FLUSH or RELEASE can reach NM.
                proc.kill()
                proc.wait(timeout=10)
                subprocess.run(["fusermount3", "-uz", directory], check=True, timeout=15)
                return
            subprocess.run(["fusermount3", "-u", directory], check=True, timeout=15)
            if proc.wait(timeout=15) != 0:
                raise RuntimeError("mount process failed during shutdown")
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            if os.path.ismount(directory):
                subprocess.run(["fusermount3", "-uz", directory], check=True, timeout=15)


def check_fio(binary, address, directory, env):
    # Exercise the packaged benchmark against a real mount. Each pair of
    # jobs shares a file and verifies the other job's writes after reopen.
    for bs, rw, passes in ((4096, "randread", 2), (65536, "randwrite", 1)):
        args = [Path(binary).with_name("neofs_fio"), f"--coordinator={address}", "--cpus=2",
                "--memory-mib=256", "--engine=all", f"--mount-target={directory}", "--jobs=4",
                "--files=2", "--file-mib=1", "--operations=8", f"--bs={bs}", f"--rw={rw}",
                f"--passes={passes}"]
        proc = subprocess.run(args, env=env, stdout=subprocess.PIPE, text=True, check=True, timeout=120)
        rows = [json.loads(line) for line in proc.stdout.splitlines() if line.startswith('{"engine":')]
        expected = [(engine, n, 16) for engine in ("sdk", "fuse", "mmap") for n in range(1, passes + 1)]
        if [(r["engine"], r["pass"], r["ops"]) for r in rows] != expected:
            raise RuntimeError(f"Unexpected benchmark output {rows}")


def check_mount(binary, probe, address, work, env):
    from checkpoint import check_generations, check_unlinked_writer
    from page_cache import check_local, check_remote
    from mapped_write import check_mapped_writes
    from metadata_races import check_parallel_directory
    from locking import check_concurrent_append, check_locks
    from attributes import check_attributes, check_namespace_metadata, verify_attributes
    from sparse import check_sparse
    from writers import check_writers

    def check(phase, target):
        subprocess.run([probe, phase, target], check=True, timeout=90, env=env)

    check("seed", address)
    for phase in ("write", "remount", "immutable"):
        with mounted(binary, address, work, env, phase, "mnt", phase == "immutable",
                     profile_dispatch=phase == "remount") as directory:
            check(phase, directory)
            if phase == "write":
                check_local(directory)
                with mounted(binary, address, work, env, "other", "other") as peer:
                    check_generations(directory, peer)
                    check_unlinked_writer(directory, peer)
                    check_parallel_directory(directory, peer)
                    check_writers(directory, peer)
                    check_remote(directory, peer, lambda path: check("rewrite", path))
                    check_attributes(directory, peer)
                    check_namespace_metadata(directory, peer)
                    check_locks(directory, peer)
                    check_concurrent_append(directory, peer)
                    check_mapped_writes(directory, peer)
                    check_sparse(directory, peer)
                check_fio(binary, address, directory, env)
            if phase == "remount":
                verify_attributes(directory)
        log = (work / f"mount-{phase}.log").read_text(errors="replace")
        if phase == "remount":
            assert re.search(r"NeoFS dispatch phase=receive calls=[1-9]", log)
            assert re.search(r"NeoFS dispatch op=read jobs=[1-9]", log)
            assert re.search(r"NeoFS dispatch op=open jobs=[1-9]", log)
            submitted = int(re.search(r"metadata_submitted=(\d+)", log)[1])
            assert sum(map(int, re.findall(r"NeoFS dispatch op=\w+ jobs=\d+ replies=(\d+)", log))) == submitted
            for ready, ordered in re.findall(r"ready_ns=(\d+) ordered_min_ns=(\d+)", log):
                assert int(ordered) <= int(ready)
            print("TEST dispatch timings account for remount metadata and reads PASS", flush=True)
        else:
            assert "NeoFS dispatch " not in log
    check("verify", address)
    # An ordinary Shared writer may outlive the last write by hours.
    # Retire the append stream without revoking the open description.
    with mounted(binary, address, work, env, "idle", "idle") as directory:
        path = directory / "idle-shared"
        with path.open("ab", buffering=0) as fd:
            assert fd.write(b"a" * 4096) == 4096
            time.sleep(7)  # Idle checks are scheduled every three seconds.
            assert fd.write(b"b" * 4096) == 4096
        assert path.read_bytes() == b"a" * 4096 + b"b" * 4096
        path.unlink()
    log = (work / "mount-idle.log").read_text(errors="replace")
    assert re.search(r"\bidle_closes=[1-9]\d*\b", log), "idle shared writer retained the Blob"
    print("TEST idle shared stream closes and the same fd resumes append PASS", flush=True)


def check_training(binary, address, work, env):
    # The training subprocess exits before unmount so that every worker,
    # mmap and duplicated descriptor has released its kernel references.
    script = Path(__file__).with_name("training.py")
    with mounted(binary, address, work, env, "producer", "producer") as left:
        with mounted(binary, address, work, env, "consumer", "consumer") as right:
            subprocess.run([sys.executable, script, left, right], env=env, check=True, timeout=360)
