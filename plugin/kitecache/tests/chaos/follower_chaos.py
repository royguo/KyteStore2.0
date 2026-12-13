"""Test background published reads, writer publication and bounded staleness on real storage."""
from http.client import HTTPConnection
import signal
import time

from bucket_chaos import pause
from eviction_chaos import wait_for
from shard_chaos import key_for, read, state


OK = ("status", 0)
MISS = ("get", 2, 0)


def member(start, ns, role, mode="manual", buckets=1, cap=1 << 20):
    # Keep eviction asleep except when a Put exceeds the hard cap. Compact two overlapping L0s.
    trigger = 2 if mode == "timed" else 8
    client = start(ns=ns, role=role, mode=mode, shards=1, buckets=buckets, cap=cap,
                   eviction=(60000, 1, 1, 95, 90, trigger, 30000))
    opened = client.line()
    assert opened[0] == "open" and opened[3] > 0, opened
    client.sdk_id = opened[3]
    client.labels = f'namespace_id="{ns}",sdk_id="{opened[3]}",shard_id="{opened[4]}"'
    if role == "writer":
        state(client, 0, tuple(range(buckets)))
    else:
        assert client.ask("local") == ("local", opened[4], 0)
    return client


def visible(client, key, expected, previous=None):
    """A refresh may take time. Reject any version outside this publication transition."""
    def check(result):
        assert result in (expected, previous, ("get", 8, 0), ("get", 11, 0)), (key, result, expected)
        return result == expected

    wait_for(client, f"get {key}", check)


def scrape(client, role):
    name, port = client.ask("metrics")
    assert name == "metrics" and port
    conn = HTTPConnection("127.0.0.1", port, timeout=4)
    try:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        assert response.status == 200, response.status
        assert response.headers.get_content_type() == "application/openmetrics-text"
        assert response.headers.get_param("version") == "1.0.0"
        text = response.read().decode()
    finally:
        conn.close()
    prefix = "kytestore_kitecache_"
    assert text.endswith("# EOF\n") and f"# TYPE {prefix}request_duration_seconds histogram\n" in text
    samples = {}
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        series, value = line.rsplit(" ", 1)
        assert series.startswith(prefix) and series not in samples, line
        samples[series] = value

    def count(metric, extra=""):
        return int(samples[f"{prefix}{metric}{{{client.labels}{extra}}}"])

    assert count("active_writer") == count("owned_buckets") == int(role == "writer")
    assert count("follower") == count("follower_views") == int(role == "follower")
    assert count("read_only") == int(role != "writer")
    assert count("forwarded_total") == client.ask("peer-calls")[1]
    op = ',op="put"' if role == "writer" else ',op="get"'
    results = [count("requests_total", op + f',result="{result}"') for result in ("ok", "miss", "error")]
    assert results[0] > 0 and sum(results) == count("request_duration_seconds_count", op)
    assert sum(results) == count("request_duration_seconds_bucket", op + ',le="+Inf"')
    if role == "follower":
        assert results[1] > 0 and count("follower_refreshes_total", ',result="changed"') >= 2
        assert count("follower_fallbacks_total") == 0


def exercise_publication(start, ns):
    # A read-only instance cannot create a missing descriptor.
    missing = start(ns=ns, role="follower", shards=1, buckets=1)
    assert missing.line() == ("error", 2)
    missing.close()
    writer = member(start, ns, "writer")
    follower = member(start, ns, "follower")
    second = member(start, ns, "follower")
    visible(second, "k", MISS)
    wait_for(follower, "follower", lambda stats: stats[1] == 1)
    assert follower.ask("get k") == MISS and follower.ask("exist k") == ("exist", 0, 0)
    assert follower.ask("io")[1] == 0
    for reader in (follower, second):
        for command in ("put k 99", "touch k 900", "del k", "flush"):
            assert reader.ask(command) == ("status", 29), command

    assert writer.ask("put k 11") == OK
    # Wait for a real head check while the writer still holds only a MemTable.
    checks = follower.ask("follower")[4]
    wait_for(follower, "follower", lambda s: s[4] > checks)
    assert follower.ask("get k") == MISS
    assert writer.ask("flush") == OK
    visible(follower, "k", ("get", 0, 11), MISS)
    assert follower.ask("exist k") == ("exist", 0, 1)
    assert writer.ask("put k 22") == writer.ask("put private 88") == OK
    visible(second, "k", ("get", 0, 11), MISS)
    assert second.ask("peer-calls")[1] == 0

    # Force a directory Stat failure on the first open. A confirmed miss must never
    # trigger the same fallback, even when the owner can serve the unflushed key.
    fallback = member(start, ns, "follower", mode="fallback")
    wait_for(fallback, "owner 0", lambda v: v == ("owner", 0, writer.sdk_id))
    # Warm both directions of the membership check while the failed open awaits its next scheduled retry.
    # The follower may see the owner before the owner can authenticate this new SDK.
    wait_for(fallback, "usage 0", lambda row: row[:2] == ("usage", 0))
    attempts = fallback.ask("peer-calls")[1]
    wait_for(fallback, "follower", lambda stats: stats[5] == 1 and not stats[1])
    result = fallback.ask("get k")
    assert result == ("get", 0, 22), (result, fallback.ask("follower"))
    wait_for(fallback, "follower", lambda v: v[1] == 1)
    assert fallback.ask("get k") == ("get", 0, 11) and fallback.ask("get private") == MISS
    assert fallback.ask("peer-calls") == ("calls", attempts + 1) and fallback.ask("follower")[5:] == (1, 1)
    fallback.close()
    assert follower.ask("get k") == ("get", 0, 11)
    assert follower.ask("exist private") == ("exist", 0, 0)
    scrape(writer, "writer")
    scrape(second, "follower")
    scrape(follower, "follower")
    second.close()

    # No eviction pass or later Flush can hide a failure to evaluate TTL on the pinned view.
    before = time.monotonic()
    assert writer.ask("put expiring 77 2000") == writer.ask("flush") == OK
    visible(follower, "k", ("get", 0, 22), ("get", 0, 11))
    assert follower.ask("get expiring") == ("get", 0, 77)
    assert follower.ask("exist expiring") == ("exist", 0, 1)
    head = writer.ask("head")
    visible(follower, "expiring", MISS, ("get", 0, 77))
    assert time.monotonic() - before >= 1.99 and writer.ask("head") == head
    assert follower.ask("exist expiring") == ("exist", 0, 0)
    assert writer.ask("del k") == OK and follower.ask("get k") == ("get", 0, 22)
    assert writer.ask("flush") == OK
    visible(follower, "k", MISS, ("get", 0, 22))
    assert follower.ask("exist k") == ("exist", 0, 0)
    assert follower.ask("peer-calls") == ("calls", 0)
    follower.close()
    writer.close()
    print("PASS manual publication, parallel followers and opt-in fallback, read-only TTL, deletion and OpenMetrics", flush=True)


def exercise_secondary(start, ns):
    # Stay below the L0 trigger. Each explicit flush adds exactly one Data SST and one Policy SST.
    writer = member(start, ns, "writer")
    for i in range(4):
        assert writer.ask(f"put k{i} {i + 10}") == writer.ask("flush") == OK
    reader = member(start, ns, "follower")
    visible(reader, "k0", ("get", 0, 10))
    before = reader.ask("reader-io")
    assert writer.ask("put k4 14") == writer.ask("flush") == OK
    visible(reader, "k4", ("get", 0, 14), MISS)
    # The sole Stat belongs to the new directory. Open only that directory and the added Data SST.
    after = reader.ask("reader-io")
    assert tuple(b - a for a, b in zip(before[1:], after[1:])) == (0, 1, 2), (before, after)
    for i in range(5):
        assert reader.ask(f"get k{i}") == ("get", 0, i + 10)
    assert reader.ask("reader-io") == after

    # Secondary verifies the new BlobDB file during catch-up. Neither Exist nor the first cold Get
    # should open another handle or perform name/length lookups on the application thread.
    assert writer.ask("sample-put big 19 65536") == ("sample", 0, 19, 1)
    assert writer.ask("flush") == OK
    wait_for(reader, "exist big", lambda v: v == ("exist", 0, 1))
    bound = reader.ask("reader-io")
    assert tuple(b - a for a, b in zip(after[1:], bound[1:])) == (0, 1, 3), (after, bound)
    assert reader.ask("sample-get big 65536") == ("sample", 0, 19, 1)
    assert reader.ask("reader-io") == bound
    assert reader.ask("follower")[5:] == (0, 0)

    # Keep the same reader across a writer restart, then deliberately reuse native file numbers.
    writer.close()
    writer = member(start, ns, "writer")
    assert writer.ask("del k0") == writer.ask("put k4 77") == writer.ask("flush") == OK
    visible(reader, "k4", ("get", 0, 77), ("get", 0, 14))
    assert reader.ask("get k0") == MISS
    assert reader.ask("sample-get big 65536") == ("sample", 0, 19, 1)
    writer.close()
    writer = member(start, ns, "writer", mode="clean")
    visible(reader, "k4", MISS, ("get", 0, 77))
    assert writer.ask("put k4 88") == writer.ask("flush") == OK
    visible(reader, "k4", ("get", 0, 88), MISS)
    assert reader.ask("get k1") == reader.ask("get big") == MISS
    assert reader.ask("peer-calls") == ("calls", 0)
    reader.close()
    writer.close()
    print("PASS secondary incremental open, BlobDB handle reuse, writer restart and clean start", flush=True)


def exercise_lru(start, ns):
    writer = member(start, ns, "writer", cap=8)
    assert writer.ask("put a 11") == writer.ask("put b 22") == writer.ask("flush") == OK
    follower = member(start, ns, "follower", cap=8)
    visible(follower, "a", ("get", 0, 11))
    assert writer.ask("put c 33") == OK
    assert writer.ask("eviction")[4:6] == (1, 1)
    assert writer.ask("exist a") == ("exist", 0, 0) and writer.ask("exist b") == ("exist", 0, 1)
    assert follower.ask("peer-calls") == ("calls", 0)
    follower.close()
    writer.close()
    print("PASS follower hits leave the writer's LRU order unchanged", flush=True)


def exercise_refresh(start, ns, cluster):
    # Publish all nine buckets on the writer timer, without an explicit Flush.
    buckets = 9
    keys = [key_for(i, buckets) for i in range(buckets)]
    writer = member(start, ns, "writer", "timed", buckets)
    follower = member(start, ns, "follower", buckets=buckets)
    for i, key in enumerate(keys):
        assert writer.ask(f"put {key} {i + 10}") == OK
    for i, key in enumerate(keys):
        visible(follower, key, ("get", 0, i + 10), MISS)
    assert follower.ask("follower")[1] == buckets
    visible(follower, keys[0], ("get", 0, 10))
    inputs = set(writer.ask("sst-ids")[1:])
    assert len(inputs) == 2
    # Hold a stale SDK across native compaction and actual reclamation of both input SSTs.
    pause(follower.p)
    try:
        assert writer.ask(f"put {keys[0]} 91") == OK
        wait_for(writer, "sst-ids", lambda s: len(s) == 3 and inputs.isdisjoint(s[1:]))
        wait_for(writer, "files", lambda s: s == ("files", 2, 0, 1))
    finally:
        follower.p.send_signal(signal.SIGCONT)
    visible(follower, keys[0], ("get", 0, 91), ("get", 0, 10))
    assert writer.ask(f"del {keys[1]}") == OK
    visible(follower, keys[1], MISS, ("get", 0, 11))
    assert follower.ask("peer-calls") == ("calls", 0)
    follower.close()
    writer.close()
    print("PASS timed publication and follower refresh across compacted input GC", flush=True)

    # Start with no live writer. Pause MS after a fresh confirmation and a warm block read.
    follower = member(start, ns, "follower", buckets=buckets)
    query = f"get {keys[0]}"
    hit = ("get", 0, 91)
    visible(follower, keys[0], hit)
    checks = follower.ask("follower")[4]
    wait_for(follower, "follower", lambda s: s[4] > checks and s[2] < 500)
    ms = cluster.live["ms"]
    pause(ms)
    try:
        assert follower.ask(query) == hit
        wait_for(follower, "follower", lambda s: s[2] >= 3000)
        # Neither call can perform a head lookup, even if the background check is still blocked in MS.
        assert follower.ask(query) == ("get", 11, 0)
        assert follower.ask("io")[1] == 0
        assert follower.ask(f"exist {keys[0]}") == ("exist", 11, 0)
        assert follower.ask("io")[1] == 0
        wait_for(follower, "follower", lambda s: s[5] > 0)
    finally:
        ms.send_signal(signal.SIGCONT)
    visible(follower, keys[0], hit)
    assert follower.ask("follower")[5] > 0 and follower.ask("peer-calls") == ("calls", 0)
    assert follower.ask(f"get {keys[1]}") == MISS
    assert follower.ask(f"get {keys[2]}") == ("get", 0, 12)
    assert follower.ask(f"get {keys[8]}") == ("get", 0, 18)
    assert follower.ask("follower")[1] == buckets
    assert follower.ask("peer-calls") == ("calls", 0)
    follower.close()
    print("PASS writerless cold open, bounded reads during MS outage and confirmation after recovery", flush=True)


def exercise_reader_limit(start, ns):
    # Every bucket counts at startup, including empty ones. A rejected reader consumes no SDK ID.
    settings = dict(ns=ns, shards=2, buckets=16, mode="training")
    assert start(**settings, role="follower", max_open_buckets=8).line() == ("error", 1)
    writer = start(**settings)
    opened = writer.line()
    assert opened[0] == "open" and opened[3] == 1
    assert start(**settings, role="follower", max_open_buckets=15).line() == ("error", 1)
    partial = start(**settings, ids=[1], role="follower", max_open_buckets=8)
    opened = partial.line()
    assert opened[0] == "open" and opened[3] == 2
    wait_for(partial, "follower", lambda v: v[1] == 8)
    assert partial.ask("head-io")[2] >= 8
    partial.close()
    keys = [key_for(bucket, 16) for bucket in range(16)]
    for i, key in enumerate(keys):
        assert writer.ask(f"put {key} {i + 10}") == OK
    assert writer.ask("flush") == OK
    writer.close()

    # Every published bucket opens before the first Get. No demand misses, retries or writer fallback.
    assert start(**settings, role="follower", max_open_buckets=8).line() == ("error", 1)
    reader = start(**settings, role="follower", max_open_buckets=16)
    assert reader.line()[0] == "open"
    wait_for(reader, "follower", lambda v: v[1] == 16)
    for turn in range(8):
        if turn:
            first = reader.ask("head-io")[1]
            wait_for(reader, "head-io", lambda row: row[1] > first)
        for i, key in enumerate(keys):
            assert reader.ask(f"get {key}") == ("get", 0, i + 10)
            assert reader.ask(f"exist {key}") == ("exist", 0, 1)
    stats = reader.ask("follower")
    assert stats[1] == stats[3] == 16 and stats[5:] == (0, 0), stats
    assert reader.ask("peer-calls") == ("calls", 0)
    reader.close()
    print("PASS reader bucket limit before registration, partial subscription and 128 writerless reads", flush=True)


def exercise_followers(start, new_namespace, cluster):
    exercise_reader_limit(start, new_namespace())
    exercise_publication(start, new_namespace())
    exercise_secondary(start, new_namespace())
    exercise_lru(start, new_namespace())
    exercise_refresh(start, new_namespace(), cluster)
    ns = new_namespace()
    writer = member(start, ns, "writer", buckets=8)
    reader = member(start, ns, "follower", buckets=8)
    wait_for(reader, "follower", lambda v: v[1] == 8)
    first = reader.ask("head-io")
    last = wait_for(reader, "head-io", lambda v: v[1] >= first[1] + 4)
    assert last[2] - first[2] == 8 * (last[1] - first[1])
    key = key_for(1, 8)
    assert writer.ask(f"put {key} 42") == writer.ask("flush") == OK
    visible(reader, key, ("get", 0, 42), MISS)
    assert reader.ask(f"get {key}") == ("get", 0, 42)
    for _ in range(128):
        assert reader.ask(f"get {key}") == ("get", 0, 42)
        assert reader.ask("io") == ("io", 0, 0, 0, 0, 0, 0)
    print(f"PASS unchanged follower batches={last[1]-first[1]} inspected_slots={last[2]-first[2]} warm_hits=128", flush=True)
    reader.close()
    writer.close()
