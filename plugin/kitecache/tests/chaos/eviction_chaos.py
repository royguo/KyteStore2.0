"""Drive eviction and native compaction against actual shard leases and remote files."""
import signal
import time

from bucket_chaos import pause
from shard_chaos import key_for, state


def wait_for(client, command, predicate):
    deadline = time.monotonic() + 15
    while True:
        value = client.ask(command)
        if predicate(value):
            return value
        assert time.monotonic() < deadline, (command, value)
        time.sleep(0.03)


def exercise_eviction(start, new_namespace):
    ok = ("status", 0)
    idle = ("eviction", 0, 0, 0, 0, 0, 0, 0)
    # Interval, buckets per round, keys per batch, high and low percentages, native L0 trigger, delete flush interval.
    slow = (60000, 1, 1, 95, 90, 8, 30000)

    def member(ns, cap, settings, shards=1, buckets=1, **kwargs):
        client = start(ns=ns, cap=cap, shards=shards, buckets=buckets, eviction=settings, **kwargs)
        reply = client.line()
        assert reply[0] == "open", reply
        return client

    # Capacity pressure must wake the sleeping worker. The admission decision preserves the hot key.
    ns = new_namespace()
    owner = member(ns, 8, slow)
    assert owner.ask("put a 11") == owner.ask("put b 22") == ok
    assert owner.ask("get a") == ("get", 0, 11)
    assert owner.ask("put a 123456789") == ("status", 25)
    assert owner.ask("eviction") == idle
    assert owner.ask("put c 33") == ok
    assert owner.ask("io") == ("io", 0, 0, 0, 0, 0, 0)
    assert owner.ask("eviction") == ("eviction", 0, 0, 0, 1, 1, 0, 0)
    assert owner.ask("exist b") == ("exist", 0, 0) and owner.ask("get a") == ("get", 0, 11)
    owner.close()
    print("PASS hard capacity wakes one sleeping worker, rejects oversized items and preserves the MRU", flush=True)

    # No further Put, Flush, or Close is needed for the expired object to disappear from remote storage.
    ns = new_namespace()
    owner = member(ns, 1 << 20, (75, 1, 4, 95, 90, 8, 0), threshold=1)
    assert owner.ask("put dead 741 1400") == ok and owner.ask("flush") == ok
    assert owner.ask("files") == ("files", 2, 1, 1)
    before = owner.ask("head")
    # Fail the native deletion flush. Idle owners must resume it without a fresh user mutation.
    assert owner.ask("fault full") == ("armed", 1)
    result = wait_for(owner, "eviction", lambda v: v[3] == 1 and v[6] >= 2)
    assert result[4:6] == (0, 0) and not result[7], result
    wait_for(owner, "head", lambda v: v[1] == 0 and v[3:] != before[3:])
    wait_for(owner, "files", lambda v: v == ("files", 0, 0, 1))
    owner.crash()
    replacement = member(ns, 1 << 20, slow, threshold=1)
    state(replacement, 0, (0,))
    assert replacement.ask("get dead") == ("get", 2, 0)
    replacement.close()
    print("PASS idle TTL cleanup retries failed publication and releases remote SST and BlobDB files",
          flush=True)

    # The engine can compact pure deletion tables without an eviction round, below the L0 trigger.
    ns = new_namespace()
    owner = member(ns, 1 << 20, slow, threshold=1)
    assert owner.ask("put lone 412") == owner.ask("flush") == ok
    assert owner.ask("del lone") == owner.ask("flush") == ok
    stats = wait_for(owner, "eviction", lambda v: v[6] >= 2)
    assert stats[1:6] == (0, 0, 0, 0, 0) and not stats[7]
    owner.close()
    successor = member(ns, 1 << 20, (100, 1, 1, 95, 90, 100, 0), threshold=1)
    state(successor, 0, (0,))
    assert successor.ask("get lone") == ("get", 2, 0)
    wait_for(successor, "files", lambda v: v == ("files", 0, 0, 1))
    successor.close()
    print("PASS native compaction reclaims the last deleted value while the eviction worker sleeps", flush=True)

    # Trigger on the exact high watermark. One key per visit requires hysteresis across two rounds.
    ns = new_namespace()
    owner = member(ns, 15, (300, 1, 1, 80, 40, 8, 1500))
    for key in "abcd":
        assert owner.ask(f"put {key} 11") == ok
    assert owner.ask("get a") == ("get", 0, 11)
    result = wait_for(owner, "eviction", lambda v: v[4] == 2)
    assert result[2] >= 2 and result[3:6] == (0, 2, 0) and not result[7], result
    for key in "abcd":
        assert owner.ask(f"exist {key}") == ("exist", 0, int(key in "ad"))
    # The second removal must flush after cooldown and survive a crash without an explicit Flush.
    result = wait_for(owner, "eviction", lambda v: v[6] >= 2)
    assert result[3:6] == (0, 2, 0) and not result[7], result
    wait_for(owner, "files", lambda v: v == ("files", 2, 0, 1))
    owner.crash()
    owner = member(ns, 15, slow)
    state(owner, 0, (0,))
    for key in "abcd":
        assert owner.ask(f"exist {key}") == ("exist", 0, int(key in "ad"))
    owner.close()
    print("PASS bounded LRU passes reach the low watermark, honor cooldown and recover with new settings", flush=True)

    # Three policy SSTs, one data SST. Even after explicit Flush has acknowledged every user revision,
    # a physical rewrite needs its own publication. Pause its remote Sync while reads continue.
    ns = new_namespace()
    owner = member(ns, 1 << 20, slow)
    assert owner.ask("put a 11") == owner.ask("put b 22") == owner.ask("flush") == ok
    original = set(owner.ask("sst-ids")[1:])
    assert len(original) == 2
    for key in "ab":
        assert owner.ask(f"get {key}")[1] == 0 and owner.ask("flush") == ok
    assert len(owner.ask("sst-ids")) == 5
    before = owner.ask("head")[3:]
    owner.close()
    # Lowering the threshold on reopen starts a native job. Block the output after Append and
    # before Sync. Recovery GC must protect this new Blob even though the old head is still visible.
    owner = member(ns, 1 << 20, (60000, 1, 8, 95, 90, 3, 30000), mode="block-native")
    assert owner.ask("wait-sync") == ("blocked",)
    assert owner.ask("get b") == ("get", 0, 22) and owner.ask("head")[3:] == before
    assert len(owner.ask("sst-ids")) == 6
    # Fail that exact output. RocksDB must regenerate it even if the owner stays idle.
    assert owner.ask("fault full") == ("armed", 1)
    assert owner.ask("resume-sync") == ("resumed",)
    wait_for(owner, "head", lambda v: v[3:] != before)
    compacted = wait_for(owner, "sst-ids", lambda v: len(v) == 3)
    assert len(original.intersection(compacted[1:])) == 1, (original, compacted)
    assert owner.ask("transfers")[3] >= 3  # Failed merge, successful retry and new directory.
    assert owner.ask("eviction") == ("eviction", 0, 0, 0, 0, 0, 1, 0)
    owner.crash()
    restored = member(ns, 1 << 20, slow)
    state(restored, 0, (0,))
    assert restored.ask("get a") == ("get", 0, 11) and restored.ask("get b") == ("get", 0, 22)
    restored.close()
    print("PASS policy-only compaction keeps the data SST and retries a failed remote Sync while idle", flush=True)

    # Suspend the old process inside an automatic merge until its grant expires. Even a late
    # successful Sync cannot authorize the old writer to replace or collect its successor's files.
    ns = new_namespace()
    owner = member(ns, 1 << 20, slow)
    for version in range(3):
        assert owner.ask(f"put k {version}") == owner.ask("flush") == ok
    owner.close()
    stale = member(ns, 1 << 20, (60000, 1, 1, 95, 90, 3, 30000), mode="block-native")
    assert stale.ask("wait-sync") == ("blocked",)
    pause(stale.p)
    try:
        time.sleep(0.75)
        owner = member(ns, 1 << 20, slow)
        state(owner, 0, (0,))
        assert owner.ask("get k") == ("get", 0, 2)
        assert owner.ask("put k 99") == owner.ask("flush") == ok
        confirmed = owner.ask("head")[3:]
    finally:
        stale.p.send_signal(signal.SIGCONT)
    assert stale.ask("resume-sync") == ("resumed",)
    assert stale.ask("get k")[1] in (4, 8, 11)
    stale.close()
    assert owner.ask("head")[3:] == confirmed
    owner.close()
    restored = member(ns, 1 << 20, slow)
    assert restored.ask("get k") == ("get", 0, 99)
    restored.close()
    print("PASS an explicit replacement fences an automatic compaction blocked in remote Sync", flush=True)

    # Force three overlapping, multi-fragment SSTs with different versions of one inline value.
    # Reopen with a cold block cache. Only native compaction can read the inputs before the first Get.
    ns = new_namespace()
    size = (1 << 20) + 17
    owner = member(ns, 16 << 20, slow, threshold=0)
    for version in range(3):
        assert owner.ask(f"bulk-put value {size + version}") == ("bulk", 0, 1)
        assert owner.ask(f"put seq {version}") == owner.ask("flush") == ok
    inputs = set(owner.ask("sst-ids")[1:])
    assert len(inputs) == 6
    owner.close()
    owner = member(ns, 16 << 20, (60000, 1, 1, 95, 90, 3, 30000), threshold=0)
    state(owner, 0, (0,))
    stats = wait_for(owner, "eviction", lambda v: v[6] >= 2)
    assert stats[1:6] == (0, 0, 0, 0, 0) and not stats[7], stats
    wait_for(owner, "files", lambda v: v == ("files", 2, 0, 1))
    assert inputs.isdisjoint(owner.ask("sst-ids")[1:])
    assert owner.ask("transfers")[1] >= 3 * size
    owner.crash()
    restored = member(ns, 16 << 20, slow, threshold=0)
    state(restored, 0, (0,))
    assert restored.ask("transfers")[1] < 128 << 10
    assert restored.ask(f"bulk-get value {size + 2}") == ("bulk", 0, 1)
    assert restored.ask("get seq") == ("get", 0, 2)
    restored.close()
    print("PASS cold native compaction streams remote SSTs and recovers the newest value after a crash", flush=True)

    # Rotate over all buckets. The pressure on bucket 0 must never select a victim in bucket 1.
    ns = new_namespace()
    fast = (100, 1, 8, 80, 45, 8, 0)
    owner = member(ns, 34, fast, buckets=2)
    reader = member(ns, 34, fast, buckets=2, role="follower")
    for key in ("item-0", "item-1", "item-3"):
        assert owner.ask(f"put {key} 1") == ok
    assert key_for(0, 2) == "item-1"
    result = wait_for(owner, "eviction", lambda v: v[4] == 1)
    assert result[2] <= result[1] and not result[7]
    assert owner.ask("exist item-1") == ("exist", 0, 0)
    assert owner.ask("exist item-0") == ("exist", 0, 1) and owner.ask("exist item-3") == ("exist", 0, 1)
    assert reader.ask("eviction") == idle
    owner.close()
    replacement = member(ns, 34, fast, buckets=2)
    state(replacement, 0, (0, 1))
    wait_for(replacement, "eviction", lambda v: v[2] >= 2)
    assert reader.ask("eviction") == idle
    replacement.close()
    reader.close()
    print("PASS per-bucket isolation, round-robin maintenance and inactive readers across restart", flush=True)

    # Fence the shard while pressure writes are queued. A different writer remains operational.
    ns = new_namespace()
    left = member(ns, 16, slow, 2, 2, ids=[0])
    right = member(ns, 16, slow, 2, 2, ids=[1])
    state(left, 0, (0,))
    state(right, 1, (1,))
    assert left.ask("pressure-start") == ("started",)
    wait_for(left, "eviction", lambda v: v[5] >= 100)
    assert left.ask("fault revoke-zero") == ("armed", 1)
    wait_for(left, "local", lambda v: v == ("local", 0, 0))
    assert left.ask("pressure-stop")[1] > 0
    assert left.ask("put item-1 7") == ("status", 4)
    # A stopped SDK cannot act as a client of the healthy writer either.
    before = left.ask("peer-calls")
    assert left.ask("put item-0 99") == ("status", 4)
    assert left.ask("get item-0") == ("get", 4, 0)
    assert left.ask("peer-calls") == before
    assert right.ask("put item-0 9") == ok
    left.close()
    left = member(ns, 16, slow, 2, 2, ids=[0])
    state(left, 0, (0,))
    assert left.ask("put item-3 9") == ok and left.ask("get item-3") == ("get", 0, 9)
    right.close()
    left.close()
    print("PASS concurrent pressured writes stop on lease loss and restart without stale jobs", flush=True)
