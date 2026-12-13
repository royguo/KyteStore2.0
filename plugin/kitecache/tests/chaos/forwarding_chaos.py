"""Exercise the installed KiteCache API across real TCP peers, including delayed and lost replies."""
from concurrent.futures import ThreadPoolExecutor
import signal
import time

from bucket_chaos import pause
from eviction_chaos import wait_for
from follower_chaos import MISS, visible
from shard_chaos import key_for, read, state


def exercise_multi_shard(start, new_namespace):
    """One registration may hold several shards, but overlapping writers cannot open."""
    ns = new_namespace()
    ok = ("status", 0)
    cached = ("io", 0, 0, 0, 0, 0, 0)
    x, y, z = [key_for(i, 6) for i in range(3)]

    def join(ids, role="writer"):
        client = start(ns=ns, role=role, ids=ids, mode="manual", shards=3, buckets=6, cap=24 << 20)
        reply = client.line()
        assert reply[0] == "open", reply
        client.sdk_id = reply[3]
        return client

    def owner(client, bucket, expected):
        wait_for(client, f"owner {bucket}", lambda v: v == ("owner", 0, expected.sdk_id))

    for role in ("writer", "follower"):
        for bad in ([], [0, 0], [0, 3]):
            invalid = start(ns=ns, role=role, ids=bad, shards=3, buckets=6, cap=24 << 20)
            assert invalid.line() == ("error", 1)
            invalid.close()

    a = join([2, 0])
    state(a, 0, (0, 2, 3, 5))
    assert a.ask("roles") == ("roles", 2, 0, 2, 2, 0, 2)
    assert a.ask("counters")[1:4:2] == (2, 2)
    collision = start(ns=ns, ids=[1, 0], shards=3, buckets=6, cap=24 << 20)
    assert collision.line() == ("error", 4)
    collision.close()
    b = join([1])
    state(b, 1, (1, 4))
    assert b.ask("roles") == ("roles", 1, 1, 1, 1)
    for client in (a, b):
        for index, expected in enumerate((a, b, a)):
            owner(client, index, expected)
    assert b.ask("snapshot")[1] == 2
    # Once both peers have observed the route, the first forwarded operation must work.
    assert a.ask(f"get {y}") == MISS
    for src, key, version in ((b, x, 10), (a, y, 20), (b, z, 30)):
        assert src.ask(f"put {key} {version}") == ok and src.ask("io") == cached
        read(a if src == b else b, key, version)
    assert a.ask("flush") == b.ask("flush") == ok
    follower = join([2, 0], "follower")
    assert follower.ask("roles") == ("roles", 2, 0, 2, 0)
    # No Get has asked the follower to open a view. Four subscribed buckets are already being tracked.
    wait_for(follower, "follower", lambda v: v[1] == 4)
    assert follower.ask(f"get {x}") == ("get", 0, 10)
    assert follower.ask(f"get {z}") == ("get", 0, 30)
    assert follower.ask("subscriptions") == ("subscriptions", 0, 2)
    read(follower, y, 20)
    before = follower.ask("peer-calls")[1]
    assert follower.ask(f"exist {y}") == ("exist", 0, 1)
    assert follower.ask(f"put {z} 31") == ("status", 29)
    assert follower.ask("counters")[1:] == (0, 0, 0, 0)
    assert follower.ask("peer-calls") == ("calls", before + 1)
    assert follower.ask("io") == cached

    # Two different versions distinguish a writer hit from an immutable published view.
    sibling = join([1], "follower")
    visible(sibling, y, ("get", 0, 20))
    assert sibling.ask("subscriptions") == ("subscriptions", 1)
    assert b.ask(f"put {y} 21") == ok
    for origin in (follower, a):
        wait_for(origin, f"get {y}", lambda seen: seen == ("get", 0, 20))
        count = origin.ask("peer-calls")[1]
        replies = [origin.ask(f"get {y}") for _ in range(8)]
        assert replies == [("get", 0, 21), ("get", 0, 20)] * 4, replies
        assert origin.ask("peer-calls") == ("calls", count + 8)
        assert origin.ask(f"get {key_for(4, 6)}") == MISS
        assert origin.ask(f"exist {key_for(4, 6)}") == ("exist", 0, 0)
        assert origin.ask("io") == cached
    assert sibling.ask("peer-calls") == ("calls", 0)
    assert a.ask("fault bad-age") == ("armed", 1)
    assert a.ask(f"put {y} 99") == ("status", 26)
    assert b.ask(f"get {y}") == ("get", 0, 21)
    assert a.ask(f"put {y} 22") == ok and b.ask(f"get {y}") == ("get", 0, 22)
    assert sibling.ask(f"get {y}") == ("get", 0, 20)
    print("PASS single-hop balanced reads from writer and reader origins, no second hop, invalid age rejected", flush=True)

    # With no writer, out-of-scope reads may still reach a subscribed reader.
    b.crash()
    wait_for(a, "owner 1", lambda v: v[1] == 11)
    wait_for(a, f"get {y}", lambda v: v == ("get", 0, 20))
    assert a.ask(f"put {y} 23") == ("status", 11)
    state(a, 0, (0, 2, 3, 5))
    assert follower.ask("subscriptions") == ("subscriptions", 0, 2)
    sibling.close()
    wait_for(follower, f"get {y}", lambda r: r == ("get", 11, 0))
    time.sleep(0.5)
    before = follower.ask("peer-calls")
    assert follower.ask(f"exist {y}") == ("exist", 11, 0)
    assert follower.ask("peer-calls") == before
    replacement = join([1])
    state(replacement, 1, (1, 4))
    owner(follower, 1, replacement)
    assert follower.ask(f"get {y}") == ("get", 0, 20)
    for client in (a, follower, replacement):
        client.close()
    print("PASS writerless reads, no implicit subscriptions, empty routes and explicit replacement", flush=True)


def exercise_forwarding(start, new_namespace, cluster):
    exercise_multi_shard(start, new_namespace)
    ok = ("status", 0)
    cached = ("io", 0, 0, 0, 0, 0, 0)
    quiet = (60000, 1, 1, 95, 90, 8, 30000)

    def member(ns, shards=3, buckets=6, capacity=24 << 20, **kwargs):
        client = start(ns=ns, shards=shards, buckets=buckets, cap=capacity, eviction=quiet, **kwargs)
        reply = client.line()
        assert reply[0] == "open", reply
        return client

    def calls(client):
        return client.ask("peer-calls")[1]

    ns = new_namespace()
    a, b, c = [member(ns, ids=[i]) for i in range(3)]
    # Membership can change while each new process opens. Wait for the final shard geometry.
    state(a, 0, (0, 3))
    state(b, 1, (1, 4))
    state(c, 2, (2, 5))
    x, y, z = [key_for(i, 6) for i in range(3)]
    for local, remote, key in ((a, b, x), (b, c, y), (c, a, z)):
        assert local.ask(f"put {key} 31") == ok
        read(remote, key, 31)
        assert remote.ask("io") == cached
    before = [calls(client) for client in (a, b, c)]
    # A single peer hop in either direction, even when two writers serve each other concurrently.
    with ThreadPoolExecutor(2) as pool:
        tasks = [pool.submit(src.ask, f"put {key} 32") for src, key in ((a, y), (b, x))]
        assert [task.result() for task in tasks] == [ok, ok]
    assert a.ask("io") == b.ask("io") == cached
    assert a.ask(f"get {x}") == b.ask(f"get {y}") == ("get", 0, 32)
    assert [calls(client) for client in (a, b, c)] == [before[0] + 1, before[1] + 1, before[2]]
    assert c.ask(f"get {x}") == ("get", 0, 32)
    assert c.ask(f"exist {x}") == ("exist", 0, 1)
    assert b.ask(f"touch {x} 75") == ok
    time.sleep(0.11)
    assert c.ask(f"exist {x}") == ("exist", 0, 0)
    assert b.ask(f"get {x}") == ("get", 2, 0)
    assert c.ask(f"touch {x} 10") == ("status", 2)
    assert b.ask(f"put {x} 44 75") == ok
    time.sleep(0.11)
    assert a.ask(f"get {x}") == ("get", 2, 0)
    assert b.ask(f"put {x} 45 60000") == c.ask(f"touch {x} 0") == ok
    assert b.ask(f"del {x}") == c.ask(f"del {x}") == ok
    assert a.ask(f"exist {x}") == ("exist", 0, 0)
    print("PASS bidirectional single-hop writer KV, third writer visibility, TTL, misses and idempotent delete",
          flush=True)

    # Cached foreground routing and ownership checks work in the valid lease window.
    coordinator, ms = cluster.live["coordinator"], cluster.live["ms"]
    pause(coordinator)
    try:
        pause(ms)
        try:
            assert b.ask(f"put {x} 48") == ok
            assert c.ask(f"get {x}") == ("get", 0, 48)
        finally:
            ms.send_signal(signal.SIGCONT)
    finally:
        coordinator.send_signal(signal.SIGCONT)
    reader = member(ns, role="follower", ids=[1])
    read(reader, x, 48)
    for command in (f"put {x} 86", f"del {x}", f"touch {x} 500"):
        assert reader.ask(command) == ("status", 29)
    assert reader.ask("fault reader-delete") == ("armed", 1)
    assert reader.ask(f"get {x}") == ("get", 4, 0)
    assert a.ask(f"get {x}") == ("get", 0, 48)
    reader.close()
    time.sleep(0.5)
    print("PASS hot writer traffic with Coordinator and MS paused and owner rejection of a reader mutation", flush=True)

    # Both bytes after the key NUL and zero-length values must survive forwarding.
    count = calls(a)
    binary = a.ask("binary foo")
    assert binary[0] == "binary" and binary[1] % 3 != 0 and calls(a) == count + 5, binary
    boundary = (1 << 20) - len(x) - 30
    assert b.ask(f"bulk-put {x} {boundary}") == ("bulk", 0, 1)
    assert c.ask(f"bulk-get {x} {boundary}") == ("bulk", 0, 1)
    count = calls(b)
    assert b.ask(f"bulk-put {x} {boundary + 1}") == ("bulk", 30, 0)
    assert calls(b) == count
    assert a.ask(f"bulk-get {x} {boundary}") == ("bulk", 0, 1)
    assert a.ask(f"bulk-put {x} {(1 << 20) + 1}") == ("bulk", 0, 1)
    assert b.ask(f"get {x}") == ("get", 30, 0)
    assert b.ask(f"put {x} 51") == ok
    print("PASS binary keys, empty values, exact frame limit, oversized requests and replies", flush=True)

    for command, response in ((f"put {x} 52", ("status", 12)), (f"get {x}", ("get", 11, 0)),
                              (f"exist {x}", ("exist", 11, 0)), (f"touch {x} 60000", ("status", 12)),
                              (f"del {x}", ("status", 12))):
        count = calls(c)
        assert c.ask("fault lost-peer") == ("armed", 1)
        assert c.ask(command) == response, command
        assert calls(c) == count + 1
        expected = ("get", 2, 0) if command.startswith("del ") else ("get", 0, 52)
        assert a.ask(f"get {x}") == expected
    print("PASS lost write replies stay ambiguous without replay and interrupted reads preserve outputs", flush=True)

    # Stall the real TCP response after the owner has applied the write. The sender must not
    # confuse a timeout with a pre-admission refusal, even if the committed value is visible.
    count = calls(b)
    assert a.ask("fault block-peer-reply") == ("armed", 1)
    with ThreadPoolExecutor(1) as pool:
        reply = pool.submit(b.ask, f"put {x} 60")
        try:
            assert a.ask("wait-sync") == ("blocked",)
            assert a.ask(f"get {x}") == ("get", 0, 60)
            assert reply.result(timeout=4) == ("status", 12)
        finally:
            assert a.ask("resume-sync") == ("resumed",)
    assert calls(b) == count + 1
    read(b, x, 60)
    print("PASS real peer timeout after an applied Put, no replay and successful reconnect", flush=True)

    # A request queued for an old SDK ID must not be replayed against its replacement.
    assert b.ask(f"put {y} 72") == b.ask("flush") == ok
    before = calls(a)
    assert a.ask(f"block-put {y} 73") == ("blocked",)
    b.crash()
    wait_for(a, "owner 1", lambda v: v[1] == 11)
    state(a, 0, (0, 3))
    state(c, 2, (2, 5))
    assert c.ask(f"put {x} 72") == ok
    replacement = member(ns, ids=[1])
    wait_for(a, "owner 1", lambda v: v[1] == 0)
    assert a.ask("resume-put")[1] in (4, 8, 11, 12)
    assert calls(a) == before + 1
    read(replacement, y, 72)
    read(c, y, 72)
    for client in (a, replacement, c):
        client.close()
    print("PASS delayed packet targets the old SDK only, no replay or reassignment on writer death", flush=True)

    ns = new_namespace()
    small = dict(shards=2, buckets=2, capacity=16)
    left, right = [member(ns, ids=[i], **small) for i in range(2)]
    state(left, 0, (0,))
    state(right, 1, (1,))
    # FNV-1a hashes a,c,e to bucket zero. Only the owner may evict or change its charge.
    assert left.ask("put a 123") == ok
    read(right, "a", 123)
    wait_for(left, f"exist {key_for(1, 2)}", lambda v: v == ("exist", 0, 0))
    assert right.ask("put c 456") == ok
    assert right.ask("get a") == ("get", 0, 123)
    assert right.ask("put e 789") == ok
    assert right.ask("put a 12345678") == ("status", 25)
    assert left.ask("exist c") == ("exist", 0, 0)
    assert left.ask("get a") == ("get", 0, 123)
    assert left.ask("usage 0")[2] == right.ask("usage 0")[2] == 8
    assert left.ask("eviction")[4:6] == (1, 1) and right.ask("eviction")[4:6] == (0, 0)
    left.close()
    right.close()
    print("PASS peer Get promotes LRU, pressure eviction and quota accounting run only at the owner", flush=True)

    ns = new_namespace()
    wide = dict(shards=2, buckets=2, mode="wide-peer")
    left, right = [member(ns, ids=[i], **wide) for i in range(2)]
    state(left, 0, (0,))
    state(right, 1, (1,))
    assert left.ask("put a 61") == ok
    read(right, "a", 61)
    wait_for(left, f"exist {key_for(1, 2)}", lambda v: v == ("exist", 0, 0))
    assert right.ask("bulk-put a 1200000") == ("bulk", 0, 1)
    assert right.ask("bulk-get a 1200000") == ("bulk", 0, 1)
    print("PASS configurable 2 MiB peer frame allows larger remote Put and Get", flush=True)

    # The same SDK IDs and hash geometry exist simultaneously in two independent directories.
    other = new_namespace()
    first, second = [member(other, ids=[i], **wide) for i in range(2)]
    state(first, 0, (0,))
    state(second, 1, (1,))
    assert first.ask("put a 11") == ok
    read(second, "a", 11)
    wait_for(first, f"exist {key_for(1, 2)}", lambda v: v == ("exist", 0, 0))
    assert second.ask("put a 12") == ok
    assert right.ask("bulk-get a 1200000") == ("bulk", 0, 1)
    assert right.ask("del a") == ok
    assert left.ask("get a") == ("get", 2, 0)
    assert second.ask("get a") == ("get", 0, 12)
    for client in (left, right, first, second):
        client.close()
    print("PASS overlapping SDK IDs and identical keys stay isolated across two live namespaces", flush=True)
