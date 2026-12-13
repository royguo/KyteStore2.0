"""Exercise fixed assignments, batch renewal and terminal writer failure."""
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


def restart(start, ns, ids):
    """Only the application retries startup while Coordinator membership and MS leases expire independently."""
    deadline = time.monotonic() + 5
    while True:
        child = start(ns=ns, cap=16 << 20, shards=2, buckets=8, ids=ids)
        reply = child.line()
        if reply[0] == "open":
            return child
        child.close()
        assert reply in (("error", 4), ("error", 8)) and time.monotonic() < deadline, reply
        time.sleep(0.05)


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

    # The second MS acquire fails after the first succeeded. No leaked Coordinator membership or first fence.
    ns = new_namespace()
    partial = start(ns=ns, shards=2, buckets=8, cap=16 << 20, ids=[1, 0], mode="busy-second")
    assert partial.line() == ("error", 8)
    partial.close()
    def check_grants(child, active):
        count = child.metrics(f'namespace_id="{ns}",sdk_id="{child.sdk_id}",shard_id="0"')
        assert count("shard_count") == count("assigned_shards") == 2
        assert count("bucket_count") == 8 and count("shard_assignment", ',shard_ids="0-1"') == 2
        assert count("active_writer") == active and count("owned_buckets") == 8 * active

    owner = member(ns, ids=[0, 1])
    check_grants(owner, True)
    state(owner, 0, tuple(range(8)))
    assert owner.ask("roles") == ("roles", 2, 0, 1, 2, 0, 1)
    keys = [key_for(i, 8) for i in (0, 1)]
    for key in keys:
        assert owner.ask(f"put {key} 41") == ok
    assert owner.ask("flush") == ok
    # A covering reader can observe this writer disappear without closing it or restarting Coordinator.
    reader = start(ns=ns, cap=16 << 20, shards=2, buckets=8, ids=[1], role="follower")
    assert reader.line()[0] == "open"
    read(reader, keys[1], 41)
    wait_for(reader, "owner 0", lambda r: r == ("owner", 0, owner.sdk_id))
    assert owner.ask("fault revoke-zero") == ("armed", 1)
    wait_for(owner, "roles", lambda r: r == ("roles", 2, 0, 1, 0))
    check_grants(owner, False)
    counters = owner.ask("counters")
    assert counters[1] == 2 and counters[2] > 0
    for key in keys:
        assert owner.ask(f"put {key} 77") == ("status", 4)
        assert owner.ask(f"get {key}") == ("get", 4, 0)
    assert owner.ask("flush") == ("status", 4)
    wait_for(reader, "owner 0", lambda r: r[1] == 11)
    read(reader, keys[1], 41)
    assert reader.ask(f"get {keys[0]}")[1] == 11
    assert owner.ask("counters") == counters
    # The second MS grant was renewed just before the rejection, so it can outlive Coordinator.
    replacement = restart(start, ns, [0, 1])
    assert owner.p.poll() is None
    assert replacement.ask(f"put {keys[1]} 49") == replacement.ask("flush") == ok
    # A follower can serve the previous publication until its next background refresh.
    wait_for(reader, f"get {keys[1]}", lambda r: r == ("get", 0, 49))
    read(reader, keys[0], 41)
    owner.close()
    assert replacement.ask(f"put {keys[0]} 50") == replacement.ask("flush") == ok
    replacement.close()
    reader.close()
    print("PASS one rejected MS fence stops all writer shards, Coordinator expires and the reader follows a new writer",
          flush=True)

    # Lose a successful renewal response until the old admission window has already closed.
    ns = new_namespace()
    old = member(ns, ids=[0, 1])
    assert old.ask("fault block-renewal") == ("armed", 1)
    assert old.ask("wait-sync") == ("blocked",)
    wait_for(old, "roles", lambda r: r == ("roles", 2, 0, 1, 0))
    assert old.ask("resume-sync") == ("resumed",)
    replacement = restart(start, ns, [0, 1])
    assert old.ask("put late 88") == ("status", 4)
    assert replacement.ask("put late 99") == ok
    old.close()
    replacement.close()
    print("PASS late successful batch response cannot revive a stopped writer", flush=True)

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
