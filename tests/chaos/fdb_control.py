"""Exercise public SDK calls and control-service failover on an owned loopback FDB cluster."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "tools/bench_tool"), str(ROOT / "tests/ut/integration")]
from metastore_ms_compare import PrivateFdbProcess, fdb_server
from run_coordinator import (Report, TEST_CLUSTER_ID, call, competing, delayed_heartbeat, disk_policy_contract, expect,
                            identity, running, same_attempt_and_fencing, siblings)


def await_ms(coordinator, count):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        if len(expect(coordinator, ["DISCOVER", "", 0, 64])[7]) == count:
            return
        time.sleep(0.05)
    raise AssertionError("Coordinator did not discover every live MetaServer")


def exercise(args, native, members, log):
    cfg = {"KYTE_FDB_CLUSTER_FILE": native["KYTE_BENCH_FDB_CLUSTER_FILE"]}
    rng = random.Random(args.seed)
    with patch.dict(os.environ, cfg), ExitStack() as stack:
        os.environ.pop("KYTE_METASTORE_BACKEND", None)

        def command(*argv, ok=True):
            r = subprocess.run(argv, stdout=subprocess.PIPE, stderr=log, text=True, timeout=15)
            assert (r.returncode == 0) == ok, (argv, r.returncode, r.stdout)
            return r.stdout.strip()

        command(args.coordinator, "schema", "check", f"--cluster-id={TEST_CLUSTER_ID}", ok=False)
        command(args.coordinator, "schema", "apply", f"--cluster-id={TEST_CLUSTER_ID}")
        admin = Path(stack.enter_context(tempfile.TemporaryDirectory())) / "token"
        token = identity()
        admin.write_text(token)
        arguments = ["serve", "--port=0", f"--cluster-id={TEST_CLUSTER_ID}", f"--disk-admin-token-file={admin}"]
        a = stack.enter_context(running(args.coordinator, arguments=arguments))
        b = stack.enter_context(running(args.coordinator, arguments=arguments))
        expect(a, ["LIST", "", 1], 33, cluster_id=TEST_CLUSTER_ID + 1)
        disk_policy_contract(a, b, token)
        same_attempt_and_fencing(a, b)
        delayed_heartbeat(b, a)
        competing(a, b)
        siblings(a, b)
        pinned = Report(identity(), identity(), 31119, identity(), period=60)
        session = expect(a, pinned.fields())[1]
        seeds = f"--coordinator-endpoints=127.0.0.1:{a},127.0.0.1:{b}"
        command(args.ms, "schema", "check", seeds, ok=False)
        command(args.ms, "schema", "apply", seeds)

        def start_ms():
            child = subprocess.Popen([args.ms, "serve", seeds, "--port=0", "--heartbeat-interval-seconds=1"],
                                     stdout=log, stderr=log)
            def stop():
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=12)
            stack.callback(stop)
            return child

        peers = [start_ms(), start_ms()]
        await_ms(a, 2)
        def blob(verb, *options, ok=True):
            return command(args.tool, verb, "--coordinator", f"127.0.0.1:{rng.choice([a, b])}", *options, ok=ok)
        names = {}
        for i in range(args.rounds):
            name = f"control/verify-{i:04d}"
            stored = blob("create", "--name", name, "--capacity", "1048576", "--copies", "1")
            assert stored and stored not in names.values() and blob("lookup", "--name", name) == stored
            names[name] = stored

        victim_db = rng.choice(members)
        if len(members) == 1:
            victim_db.child.send_signal(signal.SIGSTOP)
            try:
                try:
                    result = call(a, ["RESOLVE", pinned.node, pinned.disk])
                except (EOFError, TimeoutError):
                    # The bounded RPC can expire before the database returns its timeout.
                    pass
                else:
                    assert result[0] in (8, 11, 17, 20, 25), result
            finally:
                victim_db.child.send_signal(signal.SIGCONT)
        else:
            # Hold one real coordinator/storage process offline. The surviving two must recover a
            # previously acknowledged registration and commit a new Blob before its peer returns.
            victim_db.child.kill()
            victim_db.child.wait(timeout=10)
            deadline = time.monotonic() + 45
            while True:
                try:
                    reply = call(b, pinned.fields())
                    if reply[0] == 0:
                        assert reply[1] == session
                        break
                except (EOFError, TimeoutError):
                    pass
                assert time.monotonic() < deadline, "quorum did not recover with a single FDB process offline"
                time.sleep(0.1)
            # A replayed disk report can succeed while MS is still waiting for its next
            # successful store probe. Require live MS RPCs within the original recovery
            # deadline. The Create below is still issued exactly once with FDB offline.
            while True:
                assert time.monotonic() < deadline, "MS did not become ready on the surviving quorum"
                probe = subprocess.run([args.admin, "health", "--coordinator", f"127.0.0.1:{b}"],
                                       stdout=subprocess.PIPE, stderr=log, text=True, timeout=10)
                if probe.returncode == 0 and f"responsive_ms={len(peers)} " in probe.stdout:
                    break
                time.sleep(0.1)
            name = "control/created-on-quorum"
            names[name] = blob("create", "--name", name, "--capacity", "1048576", "--copies", "1")
            assert blob("lookup", "--name", name) == names[name]
        victim_db.restart()
        deadline = time.monotonic() + 20
        while True:
            try:
                recovered = call(b, pinned.fields())
                if recovered[0] == 0:
                    assert recovered[1] == session
                    break
            except (EOFError, TimeoutError):
                pass
            assert time.monotonic() < deadline, "catalog did not recover the persisted membership session"
            time.sleep(0.1)
        victim = peers.pop(rng.randrange(len(peers)))
        victim.kill()
        victim.wait(timeout=5)
        await_ms(b, 1)
        peers.append(start_ms())
        await_ms(a, 2)
        with ThreadPoolExecutor(max_workers=4) as pool:
            assert list(pool.map(lambda name: blob("lookup", "--name", name), names)) == list(names.values())
        for i, (name, stored) in enumerate(names.items()):
            if i % 2 == 0:
                blob("delete", "--id", stored)
                blob("lookup", "--name", name, ok=False)
                assert blob("create", "--name", name, "--capacity", "1048576", "--copies", "1") != stored
        with running(args.coordinator) as restarted:
            assert expect(restarted, pinned.fields())[1] == session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("server", "cli", "coordinator", "ms", "tool"):
        parser.add_argument(key, type=Path)
    parser.add_argument("--admin", type=Path, help="admin_tool installed next to blob_tool by default")
    parser.add_argument("--seed", type=int, default=7237)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--members", type=int, choices=(1, 3), default=1)
    args = parser.parse_args()
    args.admin = args.admin or args.tool.with_name("admin_tool")
    members = [PrivateFdbProcess() for _ in range(args.members)]
    with fdb_server(Path.cwd(), args.server, args.cli, processes=members) as (native, _), tempfile.TemporaryFile(mode="w+") as log:
        try:
            exercise(args, native, members, log)
        except Exception:
            log.seek(0)
            print(log.read()[-5000:], file=sys.stderr)
            raise
    print(f"PASS fdb_control seed={args.seed} catalog_rounds={args.rounds} fdb_members={args.members}")


if __name__ == "__main__":
    main()
