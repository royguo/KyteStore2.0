"""Live NM name resolution and read-only home shard diagnostics."""
import http.client
import json
import re
import time


def check_inspection(ports, corpus):
    def get(shard, url, status=200):
        c = http.client.HTTPConnection("127.0.0.1", ports[shard], timeout=3)
        try:
            c.request("GET", url)
            r = c.getresponse()
            data = r.read()
            assert r.status == status, (shard, url, r.status, data[:200])
            return data
        finally:
            c.close()

    ids = {}
    for shard in ports:
        info = next(line for line in get(shard, "/metrics").decode().splitlines()
                    if line.startswith("kytestore_neofs_nm_inspection_enabled{"))
        assert info.endswith(" 1")
        ids[shard] = re.findall(r'="([0-9]+)"', info)
        assert len(ids[shard]) == 4

    def query(server, view, shard=0, inode=0, after=0, fence=0, path="", status=200):
        cluster, fs, ns, nm = ids[server]
        url = (f"/inspect/neofs/v1/{cluster}/{ns}/{fs}/{nm}/{shard}/{inode}/{after}/"
               f"{fence}/{view}/{path.encode().hex()}")
        raw = get(server, url, status)
        return json.loads(raw) if status == 200 else {}

    # Cached reports can lag the last write. No diagnostic should fetch a
    # fresh FIFO snapshot per shard, or fill an unknown report with zeroes.
    deadline = time.monotonic() + 10
    while True:
        space = query(0, "space")
        reports = space["reports"]
        if all(reports) and sum(int(r["files"]) for r in reports) >= 4096:
            break
        assert time.monotonic() < deadline, space
        time.sleep(.1)
    assert len(reports) == len(ids) == int(space["total"])
    for shard, report in enumerate(reports):
        assert report["shard"] == str(shard) and report["owner"] == ids[shard][3]
        assert int(report["physical"]) > 0 and int(report["gc"]) >= 0
    rest = query(0, "space", after=1, fence=space["fence"])
    assert [r["shard"] for r in rest["reports"]] == [r["shard"] for r in reports[1:]]
    query(0, "space", after=1, status=400)
    query(0, "space", after=len(ids), fence=space["fence"], status=400)
    query(0, "space", fence=int(space["fence"]) + 1, status=409)
    query(1, "space", status=409)
    assert query(1, "path", path="/")["inode"] == "1"
    assert query(0, "path", path="/dataset/corpus")["inode"] == str(corpus)
    home = corpus & 65535
    directory = query(home, "directory", home, corpus)
    assert directory["items"][0]["width"] == "3"
    # Exercise the same order as the SDK, including stripe transitions.
    entries = set()
    slot, after, fence = 0, "", 0
    for _ in range(180):
        result = query(home, "children", home, corpus, slot, fence, after)
        fence = result["fence"]
        assert len(result["entries"]) <= 24
        for entry in result["entries"]:
            value = bytes.fromhex(entry["name"]).decode()
            assert value not in entries and entry["size"] == "256"
            entries.add(value)
        if "resume" not in result:
            break
        slot = result["resume"]["after"]
        after = bytes.fromhex(result["resume"]["cursor"]).decode()
    assert entries == {f"sample-{i}" for i in range(4096)}
    query(home, "children", home, corpus, 3, fence, status=400)
    query(home, "children", home, corpus, 0, fence, "invalid/name", status=400)
    assert "entries" in query(0, "children", 0, 1)
    path = "/dataset/corpus/sample-2"
    item = query(0, "path", path=path)
    shard = int(item["shard"])
    assert not item["directory"] and item["owner"] == ids[shard][3]
    other = (shard + 1) % len(ports)
    assert query(other, "path", path=path)["inode"] == item["inode"]
    query(other, "files", shard, status=409)
    detail = query(shard, "inode", shard, item["inode"], fence=item["fence"])
    assert detail["items"][0]["inline_bytes"] == "256" and detail["extents"] == []
    page = query(shard, "files", shard)
    assert page["next"] == page["items"][-1]["inode"]
    more = query(shard, "files", shard, after=page["next"], fence=page["fence"])
    assert int(more["items"][0]["inode"]) > int(page["next"])
    query(shard, "files", shard, after=page["next"], fence=int(page["fence"]) + 1, status=409)
    query(0, "path", path="/dataset/absent", status=404)
    query(0, "path", path="/dataset//invalid", status=400)
    print("Verified multi-NM inspection, paged ownership and stale grant rejection")
