"""Exercise the SDK lifecycle and reopen each image through the other Blobstore driver."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from aio_image import SDK_CONTRACT_RATES

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "tools/bench_tool"))
from chunk_io_engines import ENGINES, make_target, service


def main(server, client, scratch):
    mounts = {"spdk-aio": "spdk-uring", "spdk-uring": "spdk-aio", "photon-uring": "photon-uring"}
    for engine in ENGINES:
        # The exercise and recovery share an image only within this engine pair.
        with tempfile.TemporaryDirectory(dir=os.environ.get("KYTE_TEST_DATA") or scratch, prefix="engine-contract-") as tmp:
            root = Path(tmp)
            target = make_target(root, engine, 1024)
            for mode, mounted in (("exercise", engine), ("verify", mounts[engine])):
                initial = mode == "exercise"
                with service(server, mounted, target, initial, root / f"{engine}-{mode}.log",
                             abrupt=initial, owner="auto", helpers=(), extra_args=SDK_CONTRACT_RATES) as (_, port, _):
                    if initial:
                        subprocess.run([client, "--case", "client_c", port], timeout=30, check=True)
                    subprocess.run([client, "--case", "sdk", mode, port], timeout=45, check=True)
                    assert (target.parent / "meta" / "chunk_op_journal").is_file()
                    assert not (target / "chunk_op_journal").exists()
                    if mounted == "photon-uring":
                        assert any((target / "chunks").glob("*.chunk"))
                    else:
                        assert (target / "device.img").is_file()
            print(f"{engine} -> {mounts[engine]}: SDK lifecycle and post-SIGKILL readback passed", flush=True)


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
