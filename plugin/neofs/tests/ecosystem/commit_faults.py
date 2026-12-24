"""Deterministic table publication cuts on the runner's private cluster only."""

import json
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import time

PLUGIN = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(PLUGIN / "tests/chaos"), str(PLUGIN / "tools")]
from chaos_checks import OUTAGE_SECONDS, check_inspection
from neofs_doctor import scrape

JOINT = {"spark-iceberg": "SparkIcebergCase", "flink-paimon": "FlinkPaimonCase"}
SHARDS = range(4)


def verify_grant(prior, current):
    if min(*prior, *current) <= 0 or prior[0] == current[0] or current[1] <= prior[1]:
        raise RuntimeError(f"grant did not advance: {prior} -> {current}")


def publication(marker, suite, cut):
    # Files are local control messages from this JVM, never instructions for
    # selecting a PID. Limit the cut to this table's public metadata file.
    fields = marker.read_text().splitlines()
    if len(fields) != 3 or not fields[0].isdigit():
        raise RuntimeError("invalid publication marker")
    inode, src, dst = fields
    parent = rf"neofs://[^/]+/{suite}/{cut}/"
    name = ("db/events/metadata/v3.metadata.json" if suite == "spark-iceberg"
            else "warehouse/db.db/events/snapshot/snapshot-2")
    shard = int(inode) & 0xffff
    if (not 0 < int(inode) < 1 << 64 or shard not in SHARDS or not re.fullmatch(parent + re.escape(name), dst)
            or src == dst or src.rpartition("/")[0] != dst.rpartition("/")[0]):
        raise RuntimeError(f"unexpected publication location: {fields}")
    return int(inode), shard, dst


class Publications:
    """Only signal child processes launched by this test. Confirm ownership from both NMs."""

    def __init__(self, stack, server, base, env, logs, stop):
        self.stack, self.server, self.base, self.env = stack, server, base, env
        self.logs, self.stop = logs, stop
        self.nodes, self.paths, self.endpoints = {}, {}, {}
        self.generation = 0
        self.events = []
        for index in range(2):
            self.mount(index)
        self.wait_owners()

    def mount(self, index):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        self.endpoints[index] = f"127.0.0.1:{port}"
        self.generation += 1
        self.paths[index] = self.logs / f"nm-{index}-{self.generation}.log"
        with self.paths[index].open("w") as output:
            proc = subprocess.Popen([self.server, *self.base, "--nm-count=2", f"--nm-id={index}",
                                     "--lease-ms=3000", "--takeover=on", "--verify-on-open=on",
                                     "--space-report-ms=1000", "--trace-every=1", f"--metrics-port={port}"],
                                    env=self.env, stdout=output, stderr=output)
        self.stack.callback(self.stop, proc)
        self.nodes[index] = proc

    def healthy(self):
        for i, node in self.nodes.items():
            if node.poll() is not None:
                raise RuntimeError(f"unexpected NM exit, see {self.paths[i]}")

    def wait_owners(self):
        deadline = time.monotonic() + 55
        expected = {s: s % 2 if len(self.nodes) == 2 else next(iter(self.nodes)) for s in SHARDS}
        while time.monotonic() < deadline:
            self.healthy()
            owners = {}
            try:
                for i in self.nodes:
                    _, ranges = scrape(self.endpoints[i], 2)
                    for lo, hi in ranges:
                        for shard in range(lo, hi + 1):
                            if shard in owners:
                                raise RuntimeError(f"overlapping owners for shard {shard}")
                            owners[shard] = i
            except OSError:
                # The new process may not have bound its metrics port yet.
                owners.clear()
            if owners == expected:
                return owners
            time.sleep(.15)
        raise RuntimeError(f"incomplete NM ownership {owners}, expected {expected}")

    def grant(self, index, shard, role):
        matches = re.findall(rf"NeoFS ready namespace=1 shard={shard}/4 peer=(\d+).*? role={role} fence=(\d+)",
                             self.paths[index].read_text(errors="replace"))
        if not matches:
            raise RuntimeError(f"missing {role} grant for shard {shard} on NM {index}")
        return tuple(map(int, matches[-1]))

    def record(self, output, **event):
        self.events.append(event)
        print("FAULT " + json.dumps(event, sort_keys=True), file=output, flush=True)
        (self.logs / "faults.json").write_text(json.dumps(self.events, indent=2) + "\n")

    def transfer(self, victim, shard, prior, suite, cut, output):
        if victim in self.nodes:
            node = self.nodes.pop(victim)
            kill_child(node)
            role = "takeover"
        else:
            self.mount(victim)
            role = "preferred"
        owner = self.wait_owners()[shard]
        grant = self.grant(owner, shard, role)
        verify_grant(prior, grant)
        self.record(output, suite=suite, cut=cut, shard=shard, role=role, owner=owner, peer=grant[0],
                    fence=grant[1], previous_fence=prior[1])
        return grant

    def cold_restart(self, suite, output):
        prior = {s: self.grant(i, s, "preferred") for s, i in self.wait_owners().items()}
        for node in self.nodes.values():
            kill_child(node)
        self.nodes.clear()
        # CO still reserves both preferred registrations until the dead peers'
        # tickets expire. No forced lease break and no graceful NM flush.
        time.sleep(OUTAGE_SECONDS)
        for i in range(2):
            self.mount(i)
        for s, i in self.wait_owners().items():
            current = self.grant(i, s, "preferred")
            verify_grant(prior[s], current)
            self.record(output, suite=suite, cut="cold", shard=s, owner=i, peer=current[0],
                        previous_fence=prior[s][1], fence=current[1])

    def check_storage(self):
        for proc in self.nodes.values():
            self.stop(proc)
            if proc.returncode:
                raise RuntimeError("NM did not drain")
        with (self.logs / "fsck.log").open("w") as diagnostic:
            run = subprocess.run([self.server.with_name("neofs_fsck"), *self.base], env=self.env, text=True,
                                 timeout=180, stdout=subprocess.PIPE, stderr=diagnostic)
        if not run.stdout.strip():
            raise RuntimeError("missing neofs_fsck output")
        row = json.loads(run.stdout.splitlines()[-1])
        (self.logs / "fsck.json").write_text(json.dumps(row, indent=2) + "\n")
        check_inspection(run.returncode, row, False, shards=len(SHARDS))
        return row


def kill_child(proc):
    proc.kill()
    if proc.wait(timeout=10) != -signal.SIGKILL:
        raise RuntimeError("child exited outside the selected fault window")


def exercise(pair, suite, java, work, env, output, timeout, configure):
    try:
        exercise_cuts(pair, suite, java, work, env, output, timeout, configure)
    finally:
        # Restore both NMs before the next suite even when verification failed on
        # the substitute. A subsequent test must start with preferred placement.
        if len(pair.nodes) == 1:
            pair.mount(1 - next(iter(pair.nodes)))
            pair.wait_owners()


def exercise_cuts(pair, suite, java, work, env, output, timeout, configure):
    def run(mode, cut):
        configure(mode == "start")
        subprocess.run([*java, mode, cut], stdout=output, stderr=output, cwd=work, env=env,
                       check=True, timeout=timeout)

    for cut in ("before", "after", "live"):
        # Use a fresh warehouse for each cut. A killed JVM cannot run its shutdown hooks.
        configure(True)
        marker = work / (cut + ".cut")
        with subprocess.Popen([*java, "start", cut], stdout=output, stderr=output, cwd=work, env=env) as writer:
            try:
                deadline = time.monotonic() + timeout
                while not marker.is_file():
                    if writer.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError(f"{suite} missed {cut} publication barrier, exit={writer.poll()}")
                    time.sleep(.05)
                inode, shard, dst = publication(marker, suite, cut)
                victim = pair.wait_owners()[shard]
                prior = pair.grant(victim, shard, "preferred")
                if cut != "live":
                    kill_child(writer)
                pair.record(output, suite=suite, cut=cut, inode=inode, shard=shard, owner=victim,
                            peer=prior[0], fence=prior[1], target=dst,
                            phase="published" if cut == "after" else "unpublished",
                            writer="paused" if cut == "live" else "killed")
                if cut != "before":
                    substitute = pair.transfer(victim, shard, prior, suite, cut, output)
                if cut == "live":
                    (work / "live.resume").touch()
                    if writer.wait(timeout=max(.1, deadline - time.monotonic())):
                        raise RuntimeError(f"writer failed across {suite} takeover")
            finally:
                if writer.poll() is None:
                    kill_child(writer)
        if cut != "live":
            run("recover", cut)
        if cut != "before":
            pair.transfer(victim, shard, substitute, suite, cut, output)
    # A successful rename with a lost response must also be safe when the
    # framework itself handles the exception, without a process restart.
    run("start", "lost")
    marker = work / "lost.cut"
    if not marker.is_file():
        raise RuntimeError(f"{suite} missed lost-reply fault")
    inode, shard, dst = publication(marker, suite, "lost")
    pair.record(output, suite=suite, cut="lost", inode=inode, shard=shard, target=dst,
                phase="published", writer="reply_lost")
    # The final validation shares no framework session, SDK or JVM with the writers.
    pair.cold_restart(suite, output)
    run("verify", "all")
