"""Exercise the real Linux mount on the cluster runner's disposable namespace."""
import os
import subprocess
import time


def check_mount(binary, probe, address, work, env):
    directory = work / "mnt"
    directory.mkdir()

    def check(phase, target):
        subprocess.run([probe, phase, target], check=True, timeout=90, env=env)

    check("seed", address)
    for phase in ("write", "remount"):
        with (work / f"mount-{phase}.log").open("w") as output:
            target = "~/mnt" if phase == "write" else str(directory)
            args = [binary, f"--coordinator={address}", "--cpus=2", "--memory-mib=256", f"--mount-target={target}"]
            proc = subprocess.Popen(args, stdout=output, stderr=output, env={**env, "HOME": str(work)})
            try:
                deadline = time.monotonic() + 30
                while not os.path.ismount(directory):
                    if proc.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError("NeoFS mount failed. Check /dev/fuse and fusermount3 permissions.")
                    time.sleep(.05)
                check(phase, directory)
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
    check("verify", address)
