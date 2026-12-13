"""Exercise Java and JNI against real Coordinator, MS and CS processes in a private PostgreSQL database."""
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "chaos"))
from cluster_chaos import Cluster
from postgres_fixture import private_database


def run(build, command):
    with tempfile.TemporaryDirectory(prefix="java-cluster-") as directory, private_database() as env:
        work = Path(directory)
        cluster = Cluster(build, env, work, work, disk_count=4, second_metaserver=False)
        try:
            cluster.bootstrap()
            subprocess.run([*command, cluster.address, "--standalone"], env=env, check=True, timeout=60)
        except Exception:
            for log in sorted(work.glob("*.log")):
                print(log.name, log.read_text(errors="replace")[-2000:], file=sys.stderr)
            raise
        finally:
            cluster.close()


if __name__ == "__main__":
    run(Path(sys.argv[1]), sys.argv[2:])
