"""Observe the value returned by independent KiteCache SDK processes across real ownership changes."""
import os
import signal
import time


def pause(process):
    process.send_signal(signal.SIGSTOP)
    # Signal delivery alone can precede the kernel's group stop, especially under CPU contention.
    event = os.waitid(os.P_PID, process.pid, os.WSTOPPED | os.WEXITED | os.WNOWAIT)
    assert event.si_code == os.CLD_STOPPED and event.si_status == signal.SIGSTOP, event


def exercise_data_plane(start, cluster, new_namespace):
    primary_ns = new_namespace()

    def client(ns=primary_ns, **kwargs):
        c = start(ns=ns, shards=1, buckets=1, **kwargs)
        hello = c.line()
        assert hello[0] == "open", hello
        c.descriptor = hello[1:3]
        return c

    def eventually(c, command, want):
        deadline = time.monotonic() + 12
        while True:
            result = c.ask(command)
            if result == want:
                return
            # Only transient ownership failures are retryable. Never retry a wrong value or a miss.
            assert result[1] in (4, 8, 11) and time.monotonic() < deadline, (command, result, want)
            time.sleep(0.04)

    ok = ("status", 0)
    # Ordered foreground counters: InspectLease, PRead, Append, Sync, ChangeLease and topology List.
    local = ("io", 0, 0, 0, 0, 0, 0)
    control = ("io", 0, 0, 1, 1, 1, 0)

    def reads_only(counts, minimum=0):
        assert counts[2] >= minimum and counts[:2] == local[:2] and counts[3:] == local[3:], counts

    def flush_files(c, appends, syncs):
        # The foreground publishes just the directory. Native writers execute on RocksDB threads.
        before = c.ask("transfers")
        assert c.ask("flush") == ok and c.ask("io") == control
        after = c.ask("transfers")
        assert (after[2] - before[2], after[3] - before[3]) == (appends, syncs), (before, after)

    io_ns = new_namespace()
    probe = client(ns=io_ns)
    assert probe.ask("exist warm") == ("exist", 0, 0)
    assert probe.ask("io") == local
    for command, expected in (("put a 1", ok), ("put b 2", ok), ("get a", ("get", 0, 1)),
                              ("get absent", ("get", 2, 0)), ("exist a", ("exist", 0, 1)),
                              ("touch a 60000", ok), ("del b", ok)):
        assert probe.ask(command) == expected
        counts = probe.ask("io")
        assert counts == local, (command, counts)
    # Keep deletion density below the early compaction trigger for precise transfer counts.
    for i in range(8):
        assert probe.ask(f"put inline-{i} 42") == ok
    flush_files(probe, 3, 3)
    assert probe.ask("flush") == ok and probe.ask("io") == local
    assert probe.ask("bulk-put big") == ("bulk", 0, 1)
    flush_files(probe, 4, 4)
    deadline = time.monotonic() + 6
    while (files := probe.ask("files")) != ("files", 4, 1, 1):
        assert files[:3] == ("files", 4, 1) and files[3] > 1 and time.monotonic() < deadline, files
        time.sleep(0.02)
    assert probe.ask("get a") == ("get", 0, 1)
    flush_files(probe, 2, 2)
    probe.close()
    probe = client(ns=io_ns, threshold=0, memtable=1 << 20, memory=8 << 20)
    assert probe.ask("transfers")[1] < 128 << 10  # Recovery reads metadata, never downloads the value.
    assert probe.ask("bulk-get big") == ("bulk", 0, 1)
    reads_only(probe.ask("io"), 1)
    assert probe.ask("bulk-get big") == ("bulk", 0, 1) and probe.ask("io") == local
    probe.close()
    print("PASS foreground API I/O counts, direct Blob files, policy-only output and lazy cold recovery", flush=True)

    # A 3 MiB value produces four fragments including the BlobDB header and footer. The AW tail must
    # regain its native size on restore. Only the two SSTs, one value file and directory need a Sync.
    parts = dict(ns=new_namespace(), cap=4 << 20, layout="aw")
    size = (3 << 20) + 7
    multi = client(**parts)
    assert multi.ask(f"bulk-put large {size}") == ("bulk", 0, 1)
    flush_files(multi, 7, 4)
    multi.close()
    multi = client(**parts)
    assert multi.ask("transfers")[1] < 128 << 10
    assert multi.ask(f"bulk-get large {size}") == ("bulk", 0, 1)
    reads_only(multi.ask("io"), 4)
    assert multi.ask(f"bulk-get large {size}") == ("bulk", 0, 1) and multi.ask("io") == local
    multi.close()
    print("PASS multi-fragment aligned EC value round trip and exact transfer counts", flush=True)

    for layout, copies in (("replica", 0), ("replica", 1), ("replica", 2), ("replica", 3), ("aw", 0), ("uaw", 0)):
        ns = new_namespace()
        protection = dict(layout=layout, copies=copies)
        c = client(ns=ns, **protection)
        assert c.ask("bulk-put big") == ("bulk", 0, 1)
        assert c.ask("put x 22") == ok and c.ask("flush") == ok
        assert c.ask("files") == ("files", 2, 1, 1)
        c.close()
        mismatch = start(ns=ns, shards=1, buckets=1, copies=2 if copies != 2 else 1)
        assert mismatch.line() == ("error", 4)
        mismatch.close()
        c = client(ns=ns, **protection)
        assert c.ask("bulk-get big") == ("bulk", 0, 1) and c.ask("get x") == ("get", 0, 22)
        assert c.ask("files") == ("files", 2, 1, 1)
        c.close()
        c = client(ns=ns, mode="clean", **protection)
        assert c.ask("files") == ("files", 0, 0, 1) and c.ask("exist big") == ("exist", 0, 0)
        c.close()
    print("PASS replica and EC file protection, conflict detection, restoration and BlobDB file cleanup", flush=True)

    for fault, code in (("busy-twice", 8), ("lost-append", 11), ("lost-second-append", 11), ("busy", 0)):
        busy_ns = new_namespace()
        busy = client(ns=busy_ns, cap=4 << 20)
        large = fault == "lost-second-append"
        if large:
            assert busy.ask(f"bulk-put buffered {size}") == ("bulk", 0, 1)
        else:
            assert busy.ask("put buffered 1") == ok
        empty_head = busy.ask("head")
        before = busy.ask("transfers")
        assert busy.ask("fault " + fault) == ("armed", 1)
        result = busy.ask("flush")
        assert result == ("status", code), (fault, result)
        if code:
            assert busy.ask("io")[5] == 0  # No foreground publication of a partial file.
        else:
            after = busy.ask("transfers")
            assert (after[2] - before[2], after[3] - before[3]) == (4, 3)
        command = f"bulk-get buffered {size}" if large else "get buffered"
        expected = ("bulk", 0, 1) if large else ("get", 0, 1)
        assert busy.ask(command) == expected and busy.ask("flush") == ok
        assert busy.ask("head")[3:] != empty_head[3:]
        busy.close()
        busy = client(ns=busy_ns, cap=4 << 20)
        assert busy.ask(command) == expected and busy.ask("files") == ("files", 2, int(large), 1)
        busy.close()
    print("PASS ambiguous first and later appends never duplicate data, recovery rebuilds failed outputs", flush=True)

    barrier_ns = new_namespace()
    barrier = client(ns=barrier_ns)
    assert barrier.ask("put version 1") == ok
    assert barrier.ask("block-flush") == ("blocked",)
    # The remote Sync cannot return until the test releases it. A publisher holding the KV lock times out.
    assert barrier.ask("put version 2") == ok and barrier.ask("get version") == ("get", 0, 2)
    assert barrier.ask("io") == local
    # The user total follows local writes. No uncommitted output belongs to the storage estimate.
    assert barrier.ask("usage 0") == ("usage", 0, 8, 0, 0)
    assert barrier.ask("io") == local
    assert barrier.ask("touch version 60000") == ok and barrier.ask("put discard 8") == ok
    assert barrier.ask("del discard") == ok and barrier.ask("exist discard") == ("exist", 0, 0)
    assert barrier.ask("resume-flush") == ok
    first_head = barrier.ask("head")[3:]
    assert barrier.ask("flush") == ok and barrier.ask("head")[3:] != first_head
    barrier.close()
    barrier = client(ns=barrier_ns)
    assert barrier.ask("get version") == ("get", 0, 2) and barrier.ask("get discard") == ("get", 2, 0)
    barrier.close()
    print("PASS blocked remote Sync leaves foreground reads and writes live and preserves the next barrier", flush=True)

    # A single transient renewal failure must preserve the same grant and its unflushed writes.
    renew_ns = new_namespace()
    active = client(ns=renew_ns)
    assert active.ask("put keep 41") == ok
    token = active.ask("head")[2]
    assert active.ask("fault fail-renew") == ("armed", 1)
    time.sleep(0.8)  # Longer than the 600 ms grant, so at least one subsequent renewal has to succeed.
    assert active.ask("head")[2] == token and active.ask("get keep") == ("get", 0, 41)
    conflict = start(ns=renew_ns, shards=1, buckets=1)
    assert conflict.line() == ("error", 4)
    active.close()
    reopened = client(ns=renew_ns)
    assert reopened.ask("head")[2] > token
    eventually(reopened, "get keep", ("get", 0, 41))
    reads_only(reopened.ask("io"))
    reopened.close()
    print("PASS transient renewal retry retains the fence and overlapping writer fails fast", flush=True)

    # Resume a stale publisher after its successor has switched the head. The previous grant can
    # finish private uploads but must neither switch the directory nor collect the successor's files.
    fence_ns = new_namespace()
    stale = client(ns=fence_ns)
    assert stale.ask("put k 1") == stale.ask("flush") == stale.ask("put k 2") == ok
    assert stale.ask("block-flush") == ("blocked",)
    pause(stale.p)
    try:
        time.sleep(0.75)
        replacement = client(ns=fence_ns)
        eventually(replacement, "get k", ("get", 0, 1))
        assert replacement.ask("put k 3") == replacement.ask("flush") == ok
        confirmed = replacement.ask("head")[3:]
    finally:
        stale.p.send_signal(signal.SIGCONT)
    assert stale.ask("resume-flush")[1] != 0
    assert stale.ask("get k")[1] in (4, 8, 11)
    stale.close()
    assert replacement.ask("head")[3:] == confirmed
    replacement.close()
    latest = client(ns=fence_ns)
    assert latest.ask("get k") == ("get", 0, 3)
    latest.close()
    print("PASS replacement during a blocked upload fences the old publisher and preserves the newer files", flush=True)

    writer = client()
    assert writer.ask("put keep 81") == writer.ask("put k 11") == writer.ask("flush") == ok
    reader = client(role="follower")
    eventually(reader, "get k", ("get", 0, 11))
    reads_only(reader.ask("io"))
    assert reader.ask("exist k") == ("exist", 0, 1)
    assert reader.ask("io") == local
    coordinator = cluster.live["coordinator"]
    pause(coordinator)
    try:
        assert reader.ask("get k") == ("get", 0, 11)
        assert reader.ask("exist k") == ("exist", 0, 1)
        assert writer.ask("get k") == ("get", 0, 11)
    finally:
        coordinator.send_signal(signal.SIGCONT)
    print("PASS local writer and follower reads complete with Coordinator paused", flush=True)
    assert reader.ask("put k 99") == ("status", 29)
    writer.crash()
    owner = client()
    eventually(owner, "get k", ("get", 0, 11))
    assert owner.ask("get keep") == ("get", 0, 81)
    assert owner.ask("put k 22") == ok
    assert reader.ask("get k") == ("get", 0, 11)
    owner.crash()
    owner = client()
    # The acknowledged overwrite lived only in the previous writer's MemTable.
    eventually(owner, "get k", ("get", 0, 11))
    assert owner.ask("get keep") == ("get", 0, 81)
    assert owner.ask("put k 22") == owner.ask("flush") == ok
    owner.crash()
    owner = client()
    eventually(owner, "get k", ("get", 0, 22))
    assert owner.ask("del k") == ok
    assert reader.ask("exist k") == ("exist", 0, 1)
    owner.crash()  # An unflushed delete can also be lost.
    owner = client()
    eventually(owner, "get k", ("get", 0, 22))
    assert owner.ask("put k 33") == owner.ask("put keep 82") == owner.ask("flush") == ok
    assert owner.ask("del k") == owner.ask("flush") == ok
    owner.close()
    owner = client()
    assert owner.ask("get k") == ("get", 2, 0) and owner.ask("get keep") == ("get", 0, 82)
    print("PASS best effort restores older values after unflushed overwrites and deletes, flushed deletes survive",
          flush=True)

    assert owner.ask("put k 44") == owner.ask("flush") == ok
    pause(owner.p)
    try:
        time.sleep(0.75)
        replacement = client()
        eventually(replacement, "get k", ("get", 0, 44))
        assert replacement.ask("put k 55") == replacement.ask("del keep") == replacement.ask("flush") == ok
    finally:
        owner.p.send_signal(signal.SIGCONT)
    stale = owner.ask("get k")
    assert stale[1] in (4, 8, 11), stale
    assert owner.ask("flush")[1] in (4, 8, 11)
    from eviction_chaos import wait_for
    wait_for(reader, "get k", lambda v: v == ("get", 0, 55))
    assert reader.ask("get keep") == ("get", 2, 0)
    owner.close()
    replacement.crash()
    another = client()
    eventually(another, "get k", ("get", 0, 55))
    assert another.ask("get keep") == ("get", 2, 0)
    print("PASS paused former owner cannot return stale hits or replace the successor's directory", flush=True)

    assert another.ask("put ttl 7") == another.ask("put swap 8") == another.ask("flush") == ok
    assert another.ask("touch ttl 50000") == another.ask("put swap 9 50000") == ok
    assert another.ask("flush") == ok
    wait_for(reader, "get swap", lambda v: v == ("get", 0, 9))
    assert another.ask("put saved 10 50000") == another.ask("touch saved 0") == ok
    assert another.ask("put short 11 1") == ok
    time.sleep(0.01)
    assert reader.ask("get short") == ("get", 2, 0) and reader.ask("exist short") == ("exist", 0, 0)
    assert another.ask("touch short 50000") == ("status", 2)
    flushed = another.ask("flush")
    assert flushed == ok, flushed
    another.close()
    reader.close()
    reopened = client()
    assert reopened.ask("get ttl") == ("get", 0, 7) and reopened.ask("get k") == ("get", 0, 55)
    assert reopened.ask("get swap") == ("get", 0, 9) and reopened.ask("get saved") == ("get", 0, 10)
    assert reopened.ask("get short") == ("get", 2, 0)
    assert reopened.ask("put k 66") == reopened.ask("put brief 33 100") == ok
    reopened.close()  # No explicit flush.
    time.sleep(0.12)
    final = client()
    assert final.ask("get k") == ("get", 0, 66) and final.ask("get brief") == ("get", 2, 0)
    timings = final.ask("timing")
    print(f"100 single-client 1 KiB operations per direction, microseconds: "
          f"Put p50/p99={timings[1:3]}, Get p50/p99={timings[3:5]}, full Flush={timings[5]}", flush=True)
    print("PASS live TTL reuse, expiration across downtime, Touch and flush on close", flush=True)
    descriptor = final.descriptor
    for role, code in (("follower", 1), ("writer", 4)):
        contender = start(ns=primary_ns, role=role, mode="clean", shards=1, buckets=1)
        assert contender.line() == ("error", code)
        contender.close()
    assert final.ask("get k") == ("get", 0, 66)
    final.close()
    other_ns = new_namespace()
    isolated = client(ns=other_ns)
    assert isolated.ask("put k 67") == isolated.ask("flush") == ok
    isolated.close()
    cleaned = client(mode="clean")
    assert cleaned.descriptor == descriptor and cleaned.ask("sst-ids") == ("sst",)
    cleaned.crash()  # Even without a first KV call, Initialize already replaced the remote directory.
    fresh = client()
    eventually(fresh, "get k", ("get", 2, 0))
    assert fresh.ask("put k 68") == fresh.ask("flush") == ok
    fresh.close()
    fresh = client(mode="clean")
    assert fresh.ask("get k") == ("get", 2, 0)
    assert fresh.ask("put k 69") == ok
    assert fresh.ask("fault lost") == ("armed", 1) and fresh.ask("flush") == ("status", 12)
    # A lost publication response revokes the grant even when MS committed the head.
    assert fresh.ask("get k") == ("get", 4, 0)
    assert fresh.ask("counters")[1] == 1
    fresh.close()
    broken = start(ns=primary_ns, mode="fail-restore", shards=1, buckets=1)
    assert broken.line() == ("error", 11)
    broken.close()
    fresh = client()
    published = fresh.ask("head")[3:]
    assert fresh.ask("head")[3:] == published and fresh.ask("get k") == ("get", 0, 69)
    assert fresh.ask("put k 70") == ok
    assert fresh.ask("fault full") == ("armed", 1) and fresh.ask("flush") == ("status", 25)
    assert fresh.ask("io")[5] == 0 and fresh.ask("get k") == ("get", 0, 70)
    assert fresh.ask("flush") == ok
    fresh.close()
    fresh = client()
    assert fresh.ask("get k") == ("get", 0, 70)
    fresh.close()
    print("PASS temporary download and upload failures retain the last publication and allow retry", flush=True)
    isolated = client(ns=other_ns)
    assert isolated.ask("get k") == ("get", 0, 67)
    isolated.close()
    print("PASS clean start is exclusive, immediate, scoped to a namespace and applied once per open", flush=True)

    automatic_ns = new_namespace()
    automatic = client(ns=automatic_ns, cap=4 << 20, memtable=1 << 20)
    assert automatic.ask("fault block") == ("armed", 1)
    assert automatic.ask("bulk-put hot 1200000") == ("bulk", 0, 1)
    assert automatic.ask("put trigger 1") == ok  # Rotate the oversized MemTable on the following write.
    assert automatic.ask("wait-sync") == ("blocked",)
    assert automatic.ask("put concurrent 12") == ok
    assert automatic.ask("get concurrent") == ("get", 0, 12)
    assert automatic.ask("resume-sync") == ("resumed",)
    deadline = time.monotonic() + 15
    while not automatic.ask("head")[4]:
        assert time.monotonic() < deadline, "native flush did not publish its files"
        time.sleep(0.02)
    automatic.crash()
    warm = client(ns=automatic_ns, cap=4 << 20)
    eventually(warm, "exist hot", ("exist", 0, 1))
    warm.close()
    print("PASS native MemTable flush publishes files without an explicit Flush or Close", flush=True)

    for mode, exit_code, recovered in (("before", 74, ("get", 0, 71)), ("after", 75, ("get", 0, 72))):
        publish_ns = new_namespace()
        c = client(ns=publish_ns)
        assert c.ask("put k 71") == c.ask("flush") == c.ask("put k 72") == ok
        assert c.ask("fault " + mode) == ("armed", 1)
        c.p.stdin.write("flush\n")
        c.p.stdin.flush()
        assert c.p.wait(timeout=12) == exit_code
        time.sleep(0.75)
        survivor = client(ns=publish_ns)
        eventually(survivor, "get k", recovered)
        assert len(survivor.ask("sst-ids")[1:]) == (4 if mode == "after" else 2)
        survivor.close()
    uncertain_ns = new_namespace()
    c = client(ns=uncertain_ns)
    assert c.ask("put k 91") == c.ask("flush") == c.ask("del k") == ok
    assert c.ask("fault lost") == ("armed", 1) and c.ask("flush") == ("status", 12)
    assert c.ask("get k") == ("get", 4, 0)
    c.close()
    c = client(ns=uncertain_ns)
    eventually(c, "get k", ("get", 2, 0))
    assert c.ask("bulk-put big") == ("bulk", 0, 1)
    assert c.ask("fault slow") == ("armed", 1) and c.ask("flush") == ok
    c.crash()
    replacement = client(ns=uncertain_ns)
    eventually(replacement, "bulk-get big", ("bulk", 0, 1))
    assert replacement.ask("get k") == ("get", 2, 0)
    replacement.close()
    print("PASS crash at both sides of head publication, lost reply, multi-fragment SST and renewal during slow IO",
          flush=True)

    ranked_ns = new_namespace()
    ranked = client(ns=ranked_ns, cap=8)
    assert ranked.ask("put a 11") == ranked.ask("put b 22") == ranked.ask("flush") == ok
    before = ranked.ask("head")[3:]
    original = set(ranked.ask("sst-ids")[1:])
    assert len(original) == 2
    eventually(ranked, "get a", ("get", 0, 11))  # Only the policy CF changes.
    assert ranked.ask("flush") == ok and ranked.ask("head")[3:] != before
    updated = set(ranked.ask("sst-ids")[1:])
    assert original < updated and len(updated - original) == 1
    ranked.crash()
    ranked = client(ns=ranked_ns, cap=8)
    eventually(ranked, "exist b", ("exist", 0, 1))  # Exist must not change the restored order.
    assert ranked.ask("put c 33") == ok
    assert ranked.ask("get b") == ("get", 2, 0) and ranked.ask("get a") == ("get", 0, 11)
    ranked.close()
    print("PASS policy-only flush uploads just one new SST and preserves the writer's LRU promotion", flush=True)

    tiny_ns = new_namespace()
    tiny = client(ns=tiny_ns, cap=8)
    assert tiny.ask("put a 11") == tiny.ask("put b 22") == tiny.ask("flush") == ok
    assert tiny.ask("put a 12345678") == ("status", 25)
    assert tiny.ask("touch absent 10") == ("status", 2) and tiny.ask("del absent") == ok
    tiny.crash()
    tiny = client(ns=tiny_ns, cap=8)
    eventually(tiny, "get a", ("get", 0, 11))
    assert tiny.ask("put c 33") == ok and tiny.ask("get b") == ("get", 2, 0)
    flushed = tiny.ask("flush")
    assert flushed == ok, (flushed, tiny.ask("local"), tiny.ask("io"), tiny.ask("counters"), tiny.ask("eviction"))
    tiny.crash()
    tiny = client(ns=tiny_ns, cap=8)
    eventually(tiny, "get b", ("get", 2, 0))
    tiny.close()
    print("PASS eviction persists after a successful flush", flush=True)

    for file in ("directory", "table", "blob"):
        damaged_ns = new_namespace()
        damaged = client(ns=damaged_ns)
        if file == "blob":
            assert damaged.ask("bulk-put big") == ("bulk", 0, 1)
        assert damaged.ask("put k 51") == damaged.ask("flush") == ok
        assert damaged.ask("damage-" + file) == ok
        damaged.crash()
        if file == "blob":
            # The replacement directory append succeeds but its receipt times out. The failed
            # opener checks that the old head is still authoritative before a fresh open retries.
            failed = start(ns=damaged_ns, shards=1, buckets=1, mode="timeout-replacement")
            assert failed.line() == ("error", 11)
            assert failed.p.wait(timeout=8) == 0
        recovered = client(ns=damaged_ns)
        eventually(recovered, "get k", ("get", 2, 0))
        assert recovered.ask("sst-ids") == ("sst",)
        recovered.close()
    print("PASS replacement timeout leaves the old directory authoritative and a fresh opener repairs it", flush=True)
    recovered = client(ns=damaged_ns)
    assert recovered.ask("put k 53") == ok
    ms = cluster.live["ms"]
    pause(ms)
    try:
        assert recovered.ask("get k") == ("get", 0, 53)
        assert recovered.ask("put new 77") == ok
        assert recovered.ask("touch new 60000") == ok and recovered.ask("exist new") == ("exist", 0, 1)
        assert recovered.ask("del new") == ok and recovered.ask("get new") == ("get", 2, 0)
        # The probe lease lasts 600 ms. A blocked renewal cannot keep the old grant alive.
        time.sleep(0.75)
        assert recovered.ask("get k")[1] in (4, 8, 11)
        assert recovered.ask("put late 1")[1] in (4, 8, 11)
        assert recovered.ask("io") == local
    finally:
        ms.send_signal(signal.SIGCONT)
    assert recovered.ask("get k") == ("get", 4, 0)
    assert recovered.ask("counters")[1] == 1
    recovered.close()
    recovered = client(ns=damaged_ns)
    eventually(recovered, "get k", ("get", 2, 0))
    assert recovered.ask("put after 54") == ok and recovered.ask("flush") == ok
    recovered.close()
    restored = client(ns=damaged_ns)
    assert restored.ask("get after") == ("get", 0, 54)
    eventually(restored, "get k", ("get", 2, 0))
    assert restored.ask("put k 54") == restored.ask("flush") == ok
    restored.close()
    print("PASS damaged native files recover cold, MS isolation preserves the local window then requires fresh recovery", flush=True)
