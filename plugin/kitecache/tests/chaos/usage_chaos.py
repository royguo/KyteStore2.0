"""Check admission and independent engine, bucket and namespace measurements on real remote files."""
import time

from eviction_chaos import wait_for
from shard_chaos import key_for, state


def exercise_usage(start, new_namespace):
    ok = ("status", 0)
    quiet = (60000, 1, 1, 95, 90, 8, 30000)

    def member(ns, cap, shards=1, buckets=1, **kwargs):
        client = start(ns=ns, cap=cap, shards=shards, buckets=buckets, eviction=quiet, **kwargs)
        reply = client.line()
        assert reply[0] == "open", reply
        return client

    # A fully occupied, highly compressible record still consumes its entire original size.
    n = 128 << 10
    for threshold in (0, 16384):
        ns = new_namespace()
        client = member(ns, n + 1, threshold=threshold)
        baseline = client.ask("ns-usage")
        assert baseline[:2] == ("ns-usage", 0) and 0 < baseline[2] < baseline[3], baseline
        assert client.ask("put k " + "x" * n) == ok
        assert client.ask("usage 0") == ("usage", 0, n + 1, 0, 0)
        assert client.ask("put k " + "x" * (n + 1)) == ("status", 25)
        assert client.ask("flush") == ok
        snapshot = client.ask("usage 0")
        assert snapshot[:3] == ("usage", 0, n + 1) and 0 < snapshot[3] < n // 2, snapshot
        assert snapshot[4] >= snapshot[3], snapshot
        assert client.ask("ns-usage") == ("ns-usage", 0, baseline[2] + snapshot[3], baseline[3] + snapshot[4])
        client.crash()
        client = member(ns, n + 1, threshold=threshold)
        state(client, 0, (0,))
        assert client.ask("usage 0") == snapshot
        assert client.ask("put k 77") == ok
        assert client.ask("usage 0") == ("usage", 0, 3, *snapshot[3:])
        assert client.ask("touch k 10") == ok
        time.sleep(0.03)
        assert client.ask("usage 0") == ("usage", 0, 0, *snapshot[3:])
        assert client.ask("put k 88") == client.ask("del k") == ok
        assert client.ask("usage 0")[2] == 0
        client.close()
    print("PASS Snappy inline and separated data, exact admission, expired bytes and published storage after crash",
          flush=True)

    # Physical use may exceed the configured user limit even with only one small record.
    for layout, copies in (("replica", 2), ("aw", 0), ("uaw", 0)):
        ns = new_namespace()
        client = member(ns, 3, layout=layout, copies=copies)
        base = client.ask("ns-usage")
        assert client.ask("put a 11") == client.ask("flush") == ok
        usage = client.ask("usage 0")
        assert usage[:3] == ("usage", 0, 3) and usage[4] > usage[3] > 3, (layout, usage)
        assert client.ask("ns-usage") == ("ns-usage", 0, base[2] + usage[3], base[3] + usage[4])
        assert client.ask("get a") == ("get", 0, 11)
        client.close()
    print("PASS replicated and EC space across the namespace and bucket, independent of the user quota", flush=True)

    # An uneven split gives one remainder byte to bucket zero. Both writers can query both IDs.
    ns = new_namespace()
    left = member(ns, 15, 2, 2, ids=[0])
    right = member(ns, 15, 2, 2, ids=[1])
    state(left, 0, (0,))
    state(right, 1, (1,))
    assert left.ask(f"put {key_for(0, 2)} 99") == ok
    assert right.ask(f"put {key_for(1, 2)} 99") == ("status", 25)
    assert right.ask(f"put {key_for(1, 2)} 9") == ok
    for owner, peer, bucket, size in ((left, right, 0, 8), (right, left, 1, 7)):
        assert owner.ask("flush") == ok
        usage = owner.ask(f"usage {bucket}")
        assert usage[:3] == ("usage", 0, size) and usage[3] > size, usage
        wait_for(peer, f"usage {bucket}", lambda v: v == usage)
    left.close()
    wait_for(right, "usage 0", lambda v: v[1] == 11)
    left = member(ns, 15, 2, 2, ids=[0])
    wait_for(right, "usage 0", lambda v: v[:3] == ("usage", 0, 8))
    assert right.ask("usage 1")[2] == 7
    left.close()
    right.close()
    print("PASS exact remainder allocation, cross-writer usage queries and recovery on fixed writer restart", flush=True)


def exercise_large_files(start, new_namespace):
    # The small-chunk fault fixture cannot sustain a full production buffer. Keep the CS admission
    # limits enabled here to exercise independent replica rejections during consecutive 1 MiB Appends.
    size = 16 << 20
    keys = [f"k{i}" for i in range(10)]
    cap = sum(len(key) + size for key in keys)
    for threshold, copies in ((0, 0), (16384, 0), (0, 3), (16384, 3)):
        opts = dict(ns=new_namespace(), cap=cap, shards=1, buckets=1, threshold=threshold, copies=copies,
                    eviction=(60000, 1, 1, 95, 90, 8, 30000))
        owner = start(**opts)
        assert owner.line()[0] == "open"
        for key in keys:
            reply = owner.ask(f"bulk-put {key} {size}")
            assert reply == ("bulk", 0, 1), (threshold, key, reply)
        # Cross the default 128 MiB buffer before asking for a manual barrier.
        auto = wait_for(owner, "usage 0", lambda v: v[:3] == ("usage", 0, cap) and v[3] > 0)
        flushed = owner.ask("flush")
        assert flushed == ("status", 0), flushed
        published = owner.ask("usage 0")
        assert published[:3] == ("usage", 0, cap) and published[3] >= auto[3], (auto, published)
        assert published[3] > 159 << 20 and published[4] >= (copies or 1) * published[3], published
        if not copies:
            assert published[4] < 2 * published[3], published
        owner.close()
        # Verify a writerless secondary against both 16 MiB inline values and BlobDB references.
        reader = start(**opts, role="follower")
        assert reader.line()[0] == "open"
        wait_for(reader, "follower", lambda v: v[1] == 1)
        assert reader.ask(f"bulk-get k0 {size}") == ("bulk", 0, 1)
        owner = start(**opts)
        assert owner.line()[0] == "open"
        state(owner, 0, (0,))
        assert owner.ask("usage 0") == published
        for key in ("k0", "k4", "k8", "k9"):
            reply = owner.ask(f"bulk-get {key} {size}")
            assert reply == ("bulk", 0, 1), (threshold, key, reply)
        assert owner.ask("del k0") == owner.ask("flush") == ("status", 0)
        wait_for(reader, "exist k0", lambda v: v == ("exist", 0, 0))
        assert reader.ask(f"bulk-get k9 {size}") == ("bulk", 0, 1)
        assert reader.ask("peer-calls") == ("calls", 0)
        reader.close()
        owner.close()
        print(f"PASS 160 MiB automatic flush, cold reopen and secondary refresh copies={copies or 1} "
              f"threshold={threshold} bytes={published[2:]}", flush=True)
