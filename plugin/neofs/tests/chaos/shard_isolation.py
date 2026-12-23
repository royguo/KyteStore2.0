"""One NM, four preferred shards. Verify real MS row conflicts, shared loss and cold recovery."""
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
import time

from chaos_checks import check_inspection

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import neofs_doctor


def exercise_isolation(args, stack, work, env, cluster, budget, stop):
    output = stack.enter_context(args.report.open("x")) if args.report else sys.stdout
    build = args.build.resolve()
    start = time.monotonic()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    endpoint = f"127.0.0.1:{port}"
    common = ["--coordinator=" + cluster.address, *budget]
    geometry = ["--shards=4", f"--segment-bytes={args.segment_bytes}", f"--segments={args.segments}"]
    client = [build / "neofs_isolation_client", cluster.address]

    def event(name, **kwargs):
        print(json.dumps(dict(event=name, seconds=round(time.monotonic() - start, 3), **kwargs)), file=output, flush=True)

    def launch(label, argv):
        with (work / f"{label}.log").open("w") as log:
            proc = subprocess.Popen(argv, cwd=work, env=env, stdout=log, stderr=log)
        stack.callback(stop, proc)
        return proc

    def wait(label, condition, *procs, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if any(p.poll() is not None for p in procs):
                raise RuntimeError(f"early exit while waiting for {label}: {[p.poll() for p in procs]}")
            if condition():
                return
            time.sleep(0.05)
        raise RuntimeError(f"timed out waiting for {label}")

    def probe(mode):
        subprocess.run([*client, mode], cwd=work, env=env, timeout=45, check=True, stdout=subprocess.DEVNULL)

    def health(ids):
        code, row = neofs_doctor.check([endpoint])
        if (code != int(bool(ids)) or row["missing"] != ids or row["overlapping"] or
                row["nodes"][endpoint]["isolated"] != ids or ("space" in row) == bool(ids)):
            return False
        values, _ = neofs_doctor.scrape(endpoint, 3)
        return (values.get("space_complete") == (None if 0 in ids else int(not ids)) and
                values["assigned_shards"] == 4 - len(ids) and values["nm_isolated_shards"] == len(ids))

    def mount(label, binary, missing=None):
        p = launch(label, [build / binary, *common, *geometry, "--shard=0,1,2,3", "--lease-ms=3000",
                           "--verify-on-open=on", f"--cache-pages={args.cache_pages}", "--space-report-ms=1000",
                           f"--metrics-port={port}", "--takeover=off", f"--deltas={args.deltas}"])
        log = work / f"{label}.log"
        missing = missing or []
        count = 4 - len(missing)
        wait("ready shards", lambda: log.read_text(errors="replace").count("NeoFS ready namespace=") >= count, p)
        wait("expected space report", lambda: health(missing), p)
        rows = re.findall(r"NeoFS ready namespace=\d+ shard=(\d+)/4 peer=(\d+).*? fence=(\d+)",
                          log.read_text(errors="replace"))
        if len(rows) != count or len({r[1] for r in rows}) != 1 or {int(r[0]) for r in rows} != set(range(4)) - set(missing):
            raise RuntimeError(f"unexpected grants {rows}")
        event("ready", peer=rows[0][1], grants=rows)
        return p, rows[0][1], {int(i): int(fence) for i, _, fence in rows}

    def progress():
        path = work / "progress"
        return int(path.read_text()) if path.exists() else 0

    def inject(key):
        tmp = work / "next"
        tmp.write_text(key)
        tmp.replace(work / "isolate.request")

    subprocess.run([build / "neofs_metaserver", "mkfs", *common, *geometry],
                   env=env, check=True, timeout=45, stdout=subprocess.DEVNULL)
    nm, peer, fences = mount("owner", "neofs_isolation_nm")
    probe("0")
    traffic = launch("traffic", [*client, "traffic"])
    wait("healthy traffic", lambda: progress() > 1, nm, traffic)
    log = work / "owner.log"
    for shard, missing in [(1, [1]), (0, [0, 1])]:
        before = progress()
        rows = len(fences) - len(missing) + 1
        key = f"neofs.shard.{shard}"
        inject(key)
        proof = f"NeoFS chaos MS conflict resource={key} rows={rows} renewed={rows - 1}"
        wait(proof, lambda: proof in log.read_text(errors="replace"), nm, traffic)
        wait("isolated shard reporting", lambda: health(missing), nm, traffic)
        probe(str(sum(1 << i for i in missing)))
        # Beyond one full grant lifetime, neither a topology refresh nor
        # an ordinary maintenance cycle may readmit this registration.
        until = time.monotonic() + 3.2
        floor = progress()
        wait("sustained IO", lambda: time.monotonic() > until and progress() > floor, nm, traffic)
        text = log.read_text(errors="replace")
        if (not health(missing) or text.count("NeoFS ready namespace=") != 4 or
                text.count("NeoFS shard isolated namespace=") != len(missing)):
            raise RuntimeError("unexpected remount or stale health report")
        cluster.check_live()
        event("isolated", shard=shard, missing=missing, renewed=rows - 1,
              rounds=progress() - before, after_probe=progress() - floor)
    (work / "stop").touch()
    if traffic.wait(15):
        raise RuntimeError("sibling IO failed")
    inject("batch")
    code = nm.wait(20)
    text = log.read_text(errors="replace")
    if code != 1 or "batch timeout rows=2" not in text or "NeoFS ownership lost" not in text:
        raise RuntimeError(f"shared failure failed to stop owner, exit {code}")
    event("shared_loss", exit=code, acknowledged=2 * progress())
    # Neither test writes invalid data. The first changes one receipt
    # after the real sync. The second fails one read of a valid head.
    wal, wal_peer, wal_fences = mount("wal", "neofs_isolation_nm")
    (work / "wrong-end").touch()
    probe("wal")
    wait("WAL isolation", lambda: health([1]), wal)
    probe("2")
    text = (work / "wal.log").read_text(errors="replace")
    if "chaos WAL receipt shard=1" not in text or "reason=journal" not in text:
        raise RuntimeError("WAL failure not attributed to the correct shard")
    stop(wal)
    event("wal_outcome_unknown", isolated=1)
    (work / "fail-replay").touch()
    damaged, damaged_peer, partial = mount("replay", "neofs_isolation_nm", [1])
    probe("2")
    text = (work / "replay.log").read_text(errors="replace")
    if "chaos checkpoint CRC shard=1" not in text or "reason=replay" not in text or not health([1]):
        raise RuntimeError("checkpoint failure was not isolated")
    stop(damaged)
    event("replay_error", isolated=1)
    recovered, new_peer, fresh = mount("reopened", "neofs_metaserver")
    if (wal.returncode or damaged.returncode or len({peer, wal_peer, damaged_peer, new_peer}) != 4 or
            any(not fence < wal_fences[i] < fresh[i] for i, fence in fences.items()) or
            any(not wal_fences[i] < fence < fresh[i] for i, fence in partial.items())):
        raise RuntimeError("unsafe registration or fence reuse")
    probe("cold")
    stop(recovered)
    if recovered.returncode:
        raise RuntimeError(f"restarted NM failed to drain, exit {recovered.returncode}")
    check = subprocess.run([build / "neofs_fsck", *common], capture_output=True, text=True, timeout=180, env=env)
    row = json.loads(check.stdout.strip().splitlines()[-1])
    event("fsck", code=check.returncode, **row)
    check_inspection(check.returncode, row, False, shards=4)
    if row["files"] != 5 + 2 * progress() or row["extents"] < 4 + progress() or not row["data_blobs"]:
        raise RuntimeError("file or extent count differs from the verified namespace")
    cluster.check_live()
    event("complete", verified=row["files"])
