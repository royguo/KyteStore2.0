"""Verify an interior UNMAP on three replicas, then audit and reread after a cold restart."""
import re
import signal
import select
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import urlopen

from chaos_checks import OUTAGE_SECONDS


def disks(cluster):
    sample = {}
    for disk in cluster.disks:
        port = re.search(r"dashboard_ready .*?port=(\d+)", cluster.log_path(disk).read_text())[1]
        try:
            with urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as response:
                lines = response.read().decode().splitlines()
        except HTTPError as error:
            if error.code != 503:
                raise
            error.close()
            return None
        names = ("reclaim_unmapped_bytes_total", "trim_guards_total", "trim_active_guards", "disk_free_bytes",
                 "trim_blocked_read_ranges_total", "trim_guard_seconds_total")
        metrics = {line.split("{", 1)[0]: float(line.split()[1]) for line in lines
                   if line.startswith(tuple("kytestore_chunkserver_" + n + "{" for n in names))}
        if len(metrics) != len(names):
            return None
        sample[disk] = {name: int(metrics["kytestore_chunkserver_" + name]) for name in names}
        sample[disk]["trim_guard_us"] = round(metrics["kytestore_chunkserver_trim_guard_seconds_total"] * 1e6)
        del sample[disk]["trim_guard_seconds_total"]
    return sample


def counters(port):
    with urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as response:
        lines = response.read().decode().splitlines()
    prefix = "kytestore_neofs_"
    return {line[len(prefix):].split("{", 1)[0]: int(line.rsplit(" ", 1)[1]) for line in lines
            if line.startswith(prefix) and ',op="' not in line}


def exercise_discard(args, env, cluster, owners, start, event, diagnostics, inspect, metrics_ports):
    kept = 4096 * (4096 + 24)

    def accounting(point):
        # In this test alone each NM has one shard. Sum process counters
        # once and take the filesystem gauges only from the owner of zero.
        deadline = time.monotonic() + 16
        while time.monotonic() < deadline:
            samples = [counters(metrics_ports[i]) for i in (0, 1)]
            fs = samples[0]
            names = ("nm_gc_grant_skips_total", "nm_gc_discard_calls_total", "nm_gc_discard_committed_bytes_total",
                     "nm_gc_discard_requested_bytes_total", "nm_gc_discard_errors_total", "nm_gc_discard_ranges_total",
                     "nm_gc_discard_wait_ms_total", "nm_gc_discard_us_total", "nm_gc_sweep_calls_total",
                     "nm_gc_sweep_entries_total", "nm_gc_sweep_lists_total", "nm_gc_sweep_us_total",
                     "local_gc_backlog_bytes", "nm_gc_completed_bytes_total")
            totals = {n: sum(r[n] for r in samples) for n in names}
            held = point == "grant"
            backlog = kept if held else 0
            age = max(r["local_gc_backlog_age_ms"] for r in samples)
            if (fs.get("space_complete") and fs["user_bytes"] == 16 << 20 and
                    fs["data_bytes"] == kept + backlog and fs["live_data_bytes"] == kept and
                    fs["gc_backlog_bytes"] == fs["obsolete_data_bytes"] == totals["local_gc_backlog_bytes"] == backlog and
                    not fs["pending_gc_bytes"] and (not held or (age and totals["nm_gc_grant_skips_total"]))):
                expected = int(point == "unmapped")
                assert totals["nm_gc_discard_calls_total"] == totals["nm_gc_discard_ranges_total"] == expected, totals
                assert totals["nm_gc_discard_committed_bytes_total"] == expected * kept, totals
                assert totals["nm_gc_completed_bytes_total"] == expected * kept, totals
                assert totals["nm_gc_discard_requested_bytes_total"] == expected * kept, totals
                assert not totals["nm_gc_discard_errors_total"] and bool(age) == held, totals
                assert totals["nm_gc_sweep_lists_total"] >= totals["nm_gc_sweep_calls_total"] >= 2, totals
                assert totals["nm_gc_sweep_entries_total"] and totals["nm_gc_sweep_us_total"], totals
                event("gc-accounting", point=point, oldest_ms=age, physical_bytes=fs["physical_bytes"], **totals)
                return
            time.sleep(0.2)
        raise RuntimeError(f"missing GC sample at {point}: {totals}")


    def client(mode):
        return [args.build.resolve() / "neofs_stream_soak", cluster.address, "discard-" + mode, "1",
                "limited" if args.limited else "normal"]

    def run(mode):
        subprocess.run(client(mode), check=True, env=env, timeout=120)
        diagnostics()
        event("discard-" + mode)

    def wait(before=None):
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            cluster.check_live()
            sample = disks(cluster)
            if sample:
                if before is None:
                    return sample
                # Each 16 MiB half has 4096 records of 4120 bytes. With a 4082-byte
                # page payload, only physical clusters [17, 32) lie fully inside.
                delta = {d: row["reclaim_unmapped_bytes_total"] - before[d]["reclaim_unmapped_bytes_total"]
                         for d, row in sample.items()}
                if (sorted(delta.values()) == [0, 15 << 20, 15 << 20, 15 << 20]
                        and all(not row["trim_active_guards"] and
                                (not delta[d] or row["trim_guards_total"] > before[d]["trim_guards_total"])
                                for d, row in sample.items())):
                    event("discard-unmap", before=before, after=sample, reclaimed=delta)
                    return delta
            time.sleep(0.25)
        raise RuntimeError(f"incomplete CS reclamation: before={before}, after={sample}")

    # Crash with the grant outstanding. A clean SDK exit sends ReleaseData
    # immediately and GC is then correct to skip the protected phase.
    with subprocess.Popen(client("seed"), env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as producer:
        try:
            if not select.select([producer.stdout], [], [], 120)[0] or producer.stdout.readline().strip() != b"seeded":
                raise RuntimeError("producer did not verify its committed image")
        finally:
            producer.kill()
        if producer.wait(timeout=10) != -signal.SIGKILL:
            raise RuntimeError(f"producer exited before the crash: {producer.returncode}")
    diagnostics()
    event("discard-producer-crash")
    time.sleep(2)  # Let the next CS metrics window observe the seeded allocations.
    before = wait()
    with subprocess.Popen(client("watch"), env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as reader:
        try:
            if not select.select([reader.stdout], [], [], 30)[0] or reader.stdout.readline().strip() != b"watching":
                raise RuntimeError("second SDK did not open its read handle")
            with subprocess.Popen(client("cut"), env=env) as cut:
                try:
                    accounting("grant")
                    if cut.wait(timeout=120):
                        raise RuntimeError(f"truncate failed: {cut.returncode}")
                finally:
                    if cut.poll() is None:
                        cut.kill()
            diagnostics()
            event("discard-cut")
            reclaimed = wait(before)
            accounting("unmapped")
            out, _ = reader.communicate(b"\n", timeout=15)
            match = re.fullmatch(rb"verified (\d+)", out.strip())
            if reader.returncode or not match or int(match[1]) < 2:
                raise RuntimeError(f"live-range check failed: {reader.returncode} {out[-120:]}")
            event("boundary-reads", verified=int(match[1]))
        except Exception:
            time.sleep(2)
            event("discard-failure", snapshot=disks(cluster))
            raise
        finally:
            if reader.poll() is None:
                reader.kill()
                reader.wait(timeout=10)
    for owner in owners.values():
        owner.kill()
        owner.wait(timeout=5)
    # Force a CS to reopen its thin volume after the completed trim.
    disk = next(d for d, n in reclaimed.items() if n)
    cluster.crash(disk)
    cluster.start(disk)
    cluster.ready(disk)
    time.sleep(OUTAGE_SECONDS)
    inspect("after_discard")
    for shard in (0, 1):
        start(shard)
    run("verify")
    accounting("cold")
