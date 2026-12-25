"""Verify cached reopens across NM failure, takeover, failback and cold start."""

import json
from pathlib import Path
import re
import subprocess
import sys
import time

from chaos_checks import OUTAGE_SECONDS

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "fuse"))
from page_cache import check_failover
from smoke import mounted


def exercise_mounts(binary, address, work, env, transition):
    with mounted(binary, address, work, env, "left", "left") as left:
        with mounted(binary, address, work, env, "right", "right") as right:
            check_failover(left, right, transition)
    counters = re.search(r"cache_reuse=(\d+) cache_cold=(\d+)", (work / "mount-right.log").read_text())
    assert counters and min(map(int, counters.groups())) > 0, "test must exercise retention and invalidation"
    print("TEST reader", counters.group(), flush=True)


def exercise_fuse(args, stack, work, env, cluster, budget, stop):
    build = args.build.resolve()
    base = [build / "neofs_metaserver", "--coordinator=" + cluster.address, *budget]
    output = stack.enter_context(args.report.open("x")) if args.report else sys.stdout
    subprocess.run([base[0], "mkfs", *base[1:], "--shards=2"], env=env, check=True, timeout=45,
                   stdout=subprocess.DEVNULL)
    nodes, logs, fences = {}, {}, {}

    def start(slot, turn):
        logs[slot] = work / f"coherence-{slot}-{turn}.log"
        command = [*base, f"--nm-id={slot}", "--nm-count=2", "--lease-ms=4000", "--verify-on-open=on",
                   f"--cache-pages={args.cache_pages}"]
        with logs[slot].open("w") as log:
            nodes[slot] = subprocess.Popen(command, env=env, stdout=log, stderr=log)
        stack.callback(stop, nodes[slot])

    def wait(slot, shard, role):
        deadline = time.monotonic() + 55
        pattern = rf"NeoFS ready .*shard={shard}/2 .*role={role} fence=(\d+)"
        while time.monotonic() < deadline:
            assert nodes[slot].poll() is None, logs[slot]
            matches = re.findall(pattern, logs[slot].read_text(errors="replace"))
            if matches and int(matches[-1]) > fences.get(shard, 0):
                fences[shard] = int(matches[-1])
                return
            time.sleep(0.1)
        raise AssertionError(f"NM {slot} did not take shard {shard} as {role}")

    def crash(slot):
        process = nodes.pop(slot)
        assert process.poll() is None
        process.kill()
        process.wait(timeout=10)

    def transition(phase):
        if phase in ("warm", "restart"):
            if phase == "restart":
                # Both NMs were killed without unregistering. Their CO
                # positions must expire before reusing their preferred slots.
                time.sleep(OUTAGE_SECONDS)
            for slot in range(2):
                start(slot, phase)
                wait(slot, slot, "preferred")
        elif phase == "takeover":
            crash(0)
            wait(1, 0, "takeover")
        elif phase == "return":
            start(0, phase)
            wait(0, 0, "preferred")
        elif phase == "offline":
            crash(1)
            crash(0)
        else:
            raise AssertionError(phase)
        cluster.check_live()
        print(json.dumps(dict(event=phase, fences=fences)), file=output, flush=True)

    transition("warm")
    exercise_mounts(build / "neofs_mount", cluster.address, work, env, transition)
    for node in nodes.values():
        stop(node)
    check = subprocess.run([build / "neofs_fsck", *base[1:]], env=env, capture_output=True,
                           text=True, timeout=90, check=True)
    result = json.loads(check.stdout.strip().splitlines()[-1])
    assert result["result"] == "clean" and result["checked"] == 2, result
    print(json.dumps(dict(event="verified", fsck=result)), file=output, flush=True)
