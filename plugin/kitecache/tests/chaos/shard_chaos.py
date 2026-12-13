"""Exercise the public KiteCache contract across independently renewing shard writers."""
import time



def key_for(bucket, count):
    # The public FNV-1a mapping must be reproducible by a router outside the SDK.
    for i in range(100000):
        key = f"item-{i}"
        h = 14695981039346656037
        for byte in key.encode():
            h = ((h ^ byte) * 1099511628211) & ((1 << 64) - 1)
        if h % count == bucket:
            return key
    raise AssertionError((bucket, count))


def state(client, shard, ids):
    """Initialize returns only after the complete fixed serving set is installed."""
    seen = client.ask("local")
    assert seen[:2] == ("local", shard) and seen[2] and seen[3:] == ids, (seen, shard, ids)
    return seen[2]


def read(client, key, expected):
    deadline = time.monotonic() + 10
    while True:
        result = client.ask(f"get {key}")
        if result == ("get", 0, expected):
            return
        assert result[1] in (4, 8, 11) and time.monotonic() < deadline, (key, result, expected)
        time.sleep(0.03)


def exercise_shards(start, new_namespace):
    from eviction_chaos import wait_for
    ok = ("status", 0)
    local = ("io", 0, 0, 0, 0, 0, 0)

    def member(ns, shards=2, buckets=8, ids=None):
        c = start(ns=ns, cap=16 << 20, shards=shards, buckets=buckets, ids=ids)
        reply = c.line()
        assert reply[0] == "open", reply
        c.sdk_id = reply[3]
        return c

    large = new_namespace()
    interrupted = start(ns=large, cap=16 << 20, shards=1, buckets=1025, mode="lose-second")
    assert interrupted.line() == ("error", 12)
    interrupted.close()
    wide = member(large, 1, 1025)
    token = state(wide, 0, tuple(range(1025)))
    before = wide.ask("counters")
    assert before[1] == 1 and before[3:] == (2, 0), before
    t0 = time.monotonic()
    for i in (0, 1023, 1024):
        key = key_for(i, 1025)
        assert wide.ask(f"put {key} 91") == ok and wide.ask("io") == local
        assert wide.ask(f"get {key}") == ("get", 0, 91) and wide.ask("io") == local
    time.sleep(0.85)
    after = wide.ask("counters")
    assert after[1] == 1 and after[3:] == (2, 0), after
    assert 1 <= after[2] - before[2] <= 1 + int((time.monotonic() - t0) / 0.2), (before, after)
    assert state(wide, 0, tuple(range(1025))) == token
    wide.close()
    print("PASS second batch reply loss, 1025 buckets on one lease and one renewal stream", flush=True)

    # The second MS acquire fails after the first succeeded. No leaked RS membership or first fence.
    ns = new_namespace()
    partial = start(ns=ns, shards=2, buckets=8, cap=16 << 20, ids=[1, 0], mode="busy-second")
    assert partial.line() == ("error", 8)
    partial.close()
    owner = member(ns, ids=[0, 1])
    state(owner, 0, tuple(range(8)))
    assert owner.ask("roles") == ("roles", 2, 0, 1, 2, 0, 1)
    keys = [key_for(i, 8) for i in (0, 1)]
    for key in keys:
        assert owner.ask(f"put {key} 41") == ok
    assert owner.ask("flush") == ok
    assert owner.ask("fault revoke-zero") == ("armed", 1)
    wait_for(owner, "roles", lambda r: r == ("roles", 2, 0, 1, 1, 1))
    for version in range(42, 50):
        assert owner.ask(f"put {keys[0]} 77") == ("status", 4)
        assert owner.ask(f"put {keys[1]} {version}") == ok
        assert owner.ask(f"get {keys[1]}") == ("get", 0, version)
        time.sleep(0.1)
    assert owner.ask("counters")[1] == 2  # No reacquisition while RS membership is still live.
    assert owner.ask("flush") == ("status", 4)
    owner.close()
    replacement = member(ns, ids=[0, 1])
    read(replacement, keys[0], 41)
    read(replacement, keys[1], 49)
    replacement.close()
    print("PASS partial startup rollback, independent shard fencing, healthy publication and explicit restart", flush=True)

    # Concurrent partial overlaps must not reserve the loser's non-overlapping shard.
    ns = new_namespace()
    contestants = [start(ns=ns, shards=3, buckets=8, ids=roles, cap=16 << 20) for roles in ([0, 1], [1, 2])]
    replies = [child.line() for child in contestants]
    assert replies.count(("error", 4)) == 1 and sum(r[0] == "open" for r in replies) == 1, replies
    vacancy = 2 if replies[0][0] == "open" else 0
    alone = member(ns, shards=3, ids=[vacancy])
    state(alone, vacancy, tuple(range(vacancy, 8, 3)))
    for child in [*contestants, alone]:
        child.close()
    print("PASS competing multi-shard writers, atomic rejection without any reservation", flush=True)
