"""Exercise orphan collection with live leases, actual Blob objects and interrupted RocksDB transfers."""
import signal
import time

from bucket_chaos import pause
from eviction_chaos import wait_for
from shard_chaos import key_for, state


def exercise_house_cleaner(start, new_namespace):
    ok = ("status", 0)
    empty = ("files", 0, 0, 0)

    def member(ns, buckets=1, mode="house-cleaner", **kwargs):
        client = start(ns=ns, mode=mode, shards=1, buckets=buckets, **kwargs)
        hello = client.line()
        assert hello[0] == "open", hello
        client.fence = state(client, 0, tuple(range(buckets)))
        return client

    def collect_late(client):
        # Create an orphan independently of the native engine. A retired-file notification or a
        # subsequent Put must never be necessary for progress, even after the first delayed sweep.
        before = client.ask("cleaner")
        orphan = client.ask("orphan")[1]
        stats = wait_for(client, "cleaner", lambda value: value[3] > before[3])
        assert stats[2] > before[2] and stats[4] == 0, (before, stats)
        wait_for(client, "sst-ids", lambda ids: orphan not in ids[1:])
        assert client.ask("local")[2] == client.fence

    # Crash after both SSTs and the directory have reached storage, before MS commits the first head.
    # A one-name page forces continuation. The replacement must finish before admitting any KV request.
    ns = new_namespace()
    old = member(ns)
    assert old.ask("put k 71") == ok and old.ask("fault before") == ("armed", 1)
    old.p.stdin.write("flush\n")
    old.p.stdin.flush()
    assert old.p.wait(timeout=12) == 74
    time.sleep(0.75)
    owner = member(ns)
    assert owner.fence > old.fence
    assert owner.ask("head")[3:] == (0, 0) and owner.ask("files") == empty
    stats = owner.ask("cleaner")
    assert stats[1] and stats[2] >= 3 and stats[3:] == (3, 0), stats
    assert owner.ask("get k") == ("get", 2, 0)
    print("PASS first-publication crash reclaims both SSTs and directory before serving", flush=True)

    # Lose only the reply to a successful head commit and terminate before a graceful close.
    assert owner.ask("put k 73") == ok and owner.ask("fault lost") == ("armed", 1)
    assert owner.ask("flush") == ("status", 12)
    owner.crash()
    owner = member(ns)
    published = owner.ask("head")
    files = owner.ask("sst-ids")
    assert published[4] and len(files) == 3
    collect_late(owner)
    assert owner.ask("head") == published and owner.ask("sst-ids") == files
    assert owner.ask("get k") == ("get", 0, 73)
    # Deny the post-List grant check. The orphan must survive failed checks, then disappear
    # under the same grant without requiring another Put or Flush.
    assert owner.ask("fault deny-check") == ("armed", 1)
    before = owner.ask("cleaner")
    orphan = owner.ask("orphan")[1]
    failed = wait_for(owner, "cleaner", lambda stats: stats[4] > before[4])
    assert failed[3] == before[3] and orphan in owner.ask("sst-ids")[1:]
    assert owner.ask("fault resume-check") == ("armed", 1)
    wait_for(owner, "cleaner", lambda stats: stats[3] == before[3] + 1)
    assert owner.ask("head") == published and owner.ask("sst-ids") == files
    assert owner.ask("get k") == ("get", 0, 73)
    print("PASS post-list authority failure preserves the orphan until a successful retry", flush=True)
    owner.close()
    print("PASS lost publication reply protects the committed directory and referenced files", flush=True)

    # With one binding per page, drop the first unlink decision while two other files still exist.
    # Re-list from the beginning. Do not treat an ambiguous unlink as a successful deletion.
    ns = new_namespace()
    old = member(ns)
    assert old.ask("put k 71") == ok and old.ask("fault before") == ("armed", 1)
    old.p.stdin.write("flush\n")
    old.p.stdin.flush()
    assert old.p.wait(timeout=12) == 74
    time.sleep(0.75)
    owner = member(ns, mode="lost-cleanup")
    assert owner.fence == old.fence + 1, (old.fence, owner.fence)
    assert owner.ask("files") == empty and owner.ask("get k") == ("get", 2, 0)
    stats = owner.ask("cleaner")
    assert stats[1] >= 2 and stats[3] == 2, stats
    owner.close()
    print("PASS lost first unlink reply resumes a multi-page replacement under a verified grant", flush=True)

    # Bucket 0 stays lazy on replacement. Bucket 1 has a committed directory under the same parent grant.
    ns = new_namespace()
    key, neighbor = key_for(0, 2), key_for(1, 2)
    old = member(ns, 2)
    assert old.ask(f"put {neighbor} 77") == old.ask("flush") == ok
    neighbor_files = ("file-id 1 directory", "file-id 1 sst", "file-id 1 policy")
    saved = [old.ask(cmd) for cmd in neighbor_files]
    assert old.ask(f"put {key} 71") == ok and old.ask("block-flush") == ("blocked",)
    assert old.ask("sst-ids")[1:]
    old.crash()
    owner = member(ns, 2)
    assert owner.ask("files") == empty
    collect_late(owner)
    assert [owner.ask(cmd) for cmd in neighbor_files] == saved
    assert owner.ask(f"get {key}") == ("get", 2, 0) and owner.ask(f"get {neighbor}") == ("get", 0, 77)
    assert owner.ask(f"put {key} 72") == owner.ask("flush") == ok
    owner.close()
    owner = member(ns, 2)
    assert owner.ask(f"get {key}") == ("get", 0, 72) and owner.ask(f"get {neighbor}") == ("get", 0, 77)
    owner.close()
    print("PASS lazy bucket replacement and idle cleanup preserve the neighbor through cold reopen", flush=True)

    # Resume a stale writer only after its first private upload has been collected by the successor.
    ns = new_namespace()
    old = member(ns)
    assert old.ask("put k 71") == ok and old.ask("block-flush") == ("blocked",)
    assert old.ask("sst-ids")[1:]
    pause(old.p)
    try:
        time.sleep(0.75)
        owner = member(ns)
        assert owner.fence > old.fence and owner.ask("files") == empty
    finally:
        old.p.send_signal(signal.SIGCONT)
    assert old.ask("resume-flush")[1] != 0
    old.close()
    wait_for(owner, "files", lambda files: files == empty)
    # The exact number of late native outputs depends on when the stale writer observed the error.
    # Require a subsequent independent sweep even when that writer abandoned all outputs itself.
    collect_late(owner)
    collect_late(owner)
    assert owner.ask("head")[3:] == (0, 0) and owner.ask("get k") == ("get", 2, 0)
    owner.close()
    print("PASS paused writer cannot publish and repeated idle sweeps reclaim late files", flush=True)

    # Hold an automatic flush in Sync, with an uncommitted but pinned SST and no published head.
    # The background cleaner must distinguish this file from an orphan under the very same prefix.
    ns = new_namespace()
    opts = dict(cap=4 << 20, memtable=1 << 20, threshold=0)
    owner = member(ns, **opts)
    assert owner.ask("fault block") == ("armed", 1)
    assert owner.ask("bulk-put hot 1200000") == ("bulk", 0, 1)
    assert owner.ask("put trigger 1") == ok and owner.ask("wait-sync") == ("blocked",)
    try:
        pending = owner.ask("sst-ids")
        assert pending[1:]
        collect_late(owner)
        assert owner.ask("head")[3:] == (0, 0) and owner.ask("sst-ids") == pending
    finally:
        assert owner.ask("resume-sync") == ("resumed",)
    wait_for(owner, "head", lambda value: value[4])
    owner.crash()
    owner = member(ns, **opts)
    assert owner.ask("bulk-get hot 1200000") == ("bulk", 0, 1)
    owner.close()
    print("PASS cleaner protects a pinned native output before the first published head", flush=True)
