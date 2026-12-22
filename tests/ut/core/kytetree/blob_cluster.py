"""Crash an SDK writer after WAL acknowledgement and reacquire from a different process."""
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "chaos"))
from cluster_chaos import Cluster
from postgres_fixture import private_database


def run(binary, build):
    with tempfile.TemporaryDirectory(prefix="tree-blob-") as directory, private_database() as env:
        root = Path(directory)
        cluster = Cluster(build, env, root, root, disk_count=3, image_mib=512, second_metaserver=False,
                          disk_options=["--rtc-workers=1", "--partition-count=1", "--memory-limit-mib=1024"])
        try:
            cluster.bootstrap()
            for mode, expected in (("crash", 42), ("recover", 0)):
                child = subprocess.run([binary, cluster.address, mode], env=env, timeout=45)
                if child.returncode != expected:
                    raise RuntimeError(f"{mode} exited with {child.returncode}, expected {expected}")
                cluster.check_live()
        finally:
            cluster.close()


if __name__ == "__main__":
    run(Path(sys.argv[1]), Path(sys.argv[2]))
