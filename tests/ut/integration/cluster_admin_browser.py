"""Check the AdminServer navigation and real embedded Grafana on demand."""

from urllib.parse import parse_qs, urlparse

from playwright.sync_api import expect, sync_playwright


def verify_admin_browser(executable, origin, targets, monitoring):
    disk = next(t for t in targets if t["role"] == "cs")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=executable)
        page = browser.new_page(viewport={"width": 1440, "height": 900})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        verify_directory_refresh(browser, origin, errors)
        verify_kitecache(browser, origin, errors)
        verify_neofs(browser, origin, errors)
        verify_manual_snapshots(browser, origin, disk, monitoring, errors)
        page.goto(origin)
        expect(page.locator("#summary")).to_contain_text("7411")
        expect(page.locator("#roles tbody tr")).to_have_count(3)
        expect(page.locator("#summary")).to_contain_text("Coordinator")
        page.locator("#console-settings summary").click()
        expect(page.locator("#console-config")).to_contain_text("configured (redacted)")
        page.locator('[data-page="coordinator"]').click()
        expect(page.locator("#list tbody tr")).to_have_count(1)
        page.locator("#list tbody a").first.click()
        expect(page.locator("#detail-body")).to_contain_text("Coordinator metadata pool")
        page.locator('[data-page="topology"]').click()
        expect(page.locator("#list tbody tr")).to_have_count(1)
        page.keyboard.press("Enter")
        expect(page.locator("#node-scope")).to_contain_text(disk["node"])
        expect(page.locator("#list tbody tr")).to_have_count(2)
        page.locator("#search").fill(disk["disk"])
        expect(page.locator("#list tbody tr")).to_have_count(1)
        page.locator("#list tbody a").first.click()
        expect(page.locator("#detail-body")).to_contain_text("I/O outstanding")
        page.locator('[data-kind="metrics"]').click()
        if monitoring:
            verify_grafana(page, origin, targets, disk, errors)
        else:
            expect(page.locator("#chart-message")).to_contain_text("Monitoring is disabled")
            expect(page.locator("#detail-body")).to_contain_text("kytestore_chunkserver")
            expect(page.locator("iframe")).to_have_count(0)
        page.goto(origin + "/?disk=" + disk["disk"] + "&tab=logs")
        expect(page.locator("#detail-body pre")).to_be_visible()
        page.set_viewport_size({"width": 375, "height": 760})
        page.goto(origin)
        expect(page.locator("#summary")).to_contain_text("7411")
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        assert not errors, errors
        browser.close()


def verify_neofs(browser, origin, errors):
    """A name on shard 0 points at a file on shard 1. A later scrape withdraws that owner."""
    page = browser.new_page(viewport={"width": 1440, "height": 900})
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.clock.install()
    samples, calls = [], []
    for shard in (0, 1):
        labels = dict(instance=f"nm-{shard}:9109", cluster_id="7411", namespace_id="1",
                      filesystem_id="9007199254740993", nm_id=str(shard + 1))
        samples.append(dict(metric=dict(instance=labels["instance"], __name__="up"), value=[123, "1"]))
        for key in ("shard_count", "assigned_shards", "shard_assignment", "nm_topology_current", "nm_inspection_enabled"):
            metric = dict(labels, __name__="kytestore_neofs_" + key)
            if key == "shard_assignment":
                metric["shard_ids"] = str(shard)
            samples.append(dict(metric=metric, value=[123, "2" if key == "shard_count" else "1"]))

    def inspect(route):
        q = {k: v[0] for k, v in parse_qs(urlparse(route.request.url).query).items()}
        calls.append(q["view"])
        assert q["filesystem"] == "9007199254740993"
        if q["view"] == "path":
            assert q["path"] == "/"
            route.fulfill(json=dict(owner="1", shard="0", inode="1", directory=True, fence="3"))
        elif q["view"] == "children":
            assert q["inode"] == "1" and q["fence"] == "3"
            entry = dict(name=b"x + <1>".hex(), directory=False, inode="65537", name_shard="0", shard="1")
            route.fulfill(json=dict(fence="3", entries=[entry], items=[dict(inode="1", created="0", width="2",
                                                                         first_shard="0")]))
        else:
            assert q["shard"] == "1" and q["nm"] == "2" and q["target"] == "nm-1:9109"
            entry = dict(inode="65537", size="7", inline_bytes="7", links="2", modified="0")
            route.fulfill(json=dict(fence="8", items=[entry], extents=[], next="0", files="1", directories="0",
                                    user_bytes="7", meta_bytes="4096", data_bytes="0", published="9", meta_blob="a"*32))

    page.route("**/api/v1/plugins/neofs", lambda r: r.fulfill(json=dict(status="success", data=dict(result=samples))))
    page.route("**/api/v1/plugins/neofs/inspect?*", inspect)
    page.goto(origin + "/plugins/neofs")
    expect(page.locator("#capacity-view")).to_be_visible()
    expect(page.locator("#heat-grid button")).to_have_count(0)
    page.locator('[href="#files"]').click()
    page.locator("#fs-root").click()
    expect(page.locator("#fs-folder")).to_contain_text("On open")
    page.locator("#fs-folder .fs-file").click()
    expect(page.locator("#fs-mapping")).to_contain_text("7 B inline")
    expect(page.locator("#fs-trail")).to_contain_text("NM 2")
    expect(page.locator("#file-path")).to_have_value("/x + <1>")
    page.clock.fast_forward(15000)
    expect(page.locator("#refresh")).to_be_enabled()
    page.locator('[href="#servers"]').click()
    expect(page.locator("#rows tbody tr")).to_have_count(2)
    page.go_back()
    expect(page.locator("#fs-mapping")).to_contain_text("7 B inline")
    assert calls == ["path", "children", "inode", "files"]
    samples[-6]["value"][1] = "0"
    page.locator("#refresh").click()
    expect(page.locator("#fs-trail")).to_contain_text("assignments changed")
    expect(page.locator("#fs-mapping")).not_to_contain_text("65537")
    page.set_viewport_size({"width": 390, "height": 844})
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.close()
    verify_capacity(browser, origin, errors)


def verify_capacity(browser, origin, errors):
    """Exercise 64 tiles per page, unavailable history and a stale report."""
    page = browser.new_page(viewport={"width": 1536, "height": 1040})
    page.clock.install()
    page.on("pageerror", lambda error: errors.append(str(error)))
    labels = dict(instance="nm:9109", cluster_id="7411", namespace_id="1", filesystem_id="42", nm_id="11")
    values = dict(shard_count=65, sampled_shards=65, assigned_shards=65, space_reported_shards=65,
                  report_interval_ms=60000, local_sample_age_ms=0, space_complete=1, space_stale_shards=0,
                  space_fence=7, user_bytes=100, data_bytes=160, meta_bytes=40, physical_bytes=600,
                  live_data_bytes=95, obsolete_data_bytes=65, pending_gc_bytes=10, gc_backlog_bytes=75,
                  capacity_bytes=200, nm_inspection_enabled=1, nm_topology_current=1)
    calls = []

    def summary(route):
        samples = [dict(metric=dict(instance="nm:9109", __name__="up"), value=[0, "1"]),
                   dict(metric=dict(labels, __name__="kytestore_neofs_shard_assignment", shard_ids="0-64"),
                        value=[0, "65"])]
        for name, n in values.items():
            samples.append(dict(metric=dict(labels, __name__="kytestore_neofs_" + name), value=[0, str(n)]))
        route.fulfill(json=dict(status="success", data=dict(result=samples)))

    def reports(route):
        args = parse_qs(urlparse(route.request.url).query)
        assert args["view"] == ["space"] and args["fence"] == ["7"]
        start = int(args["after"][0])
        calls.append(start)
        rows = [dict(shard=str(i), owner="11", user="100", physical="600", gc="75", files="1")
                if i else None for i in range(start, 65)][:64]
        route.fulfill(json=dict(total="65", fence="7", reports=rows))

    page.route("**/api/v1/plugins/neofs", summary)
    page.route("**/api/v1/plugins/neofs/inspect?*", reports)
    page.route("**/api/v1/plugins/neofs/history?*", lambda r: r.fulfill(status=502, body="History offline"))
    page.goto(origin + "/plugins/neofs#capacity")
    expect(page.locator("#space")).to_contain_text("6×")
    expect(page.locator("#breakdown")).to_contain_text("400 B")
    expect(page.locator("#usage-history")).to_contain_text("History offline")
    expect(page.locator("#heat-grid button")).to_have_count(64)
    expect(page.locator("#heat-grid button").first).to_be_disabled()
    page.select_option("#heat-kind", "gc")
    page.locator("#heat-next").click()
    expect(page.locator("#heat-grid button")).to_have_count(1)
    expect(page.locator("#heat-grid")).to_contain_text("75 B")
    page.locator("#heat-prev").click()
    expect(page.locator("#heat-grid button")).to_have_count(64)
    assert calls == [0, 64, 0]
    values["space_stale_shards"] = 1
    page.locator("#refresh").click()
    expect(page.locator("#heat-grid button")).to_have_count(0)
    expect(page.locator("#space")).not_to_contain_text("6×")
    values.update(space_stale_shards=0, nm_inspection_enabled=0)
    page.locator("#refresh").click()
    expect(page.locator("#space")).to_contain_text("6×")
    expect(page.locator("#heat-caption")).to_contain_text("--inspect=on")
    assert calls == [0, 64, 0]
    page.set_viewport_size({"width": 390, "height": 844})
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.close()


def verify_kitecache(browser, origin, errors):
    """An SDK can serve disjoint shard ranges. Keep its process counters and Grafana link scoped to that SDK."""
    page = browser.new_page(viewport={"width": 1440, "height": 900})
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.clock.install()
    samples = []

    def process(host, sdk, active, follower, first, ids, size):
        labels = dict(instance=host, namespace_id="7", shard_id=str(first), sdk_id=str(sdk))
        up = dict(metric=dict(instance=host, __name__="up"), value=[123, "1"])
        samples.append(up)
        for field, value in (("active_writer", active), ("follower", follower), ("assigned_shards", size),
                             ("shard_assignment", size), ("shard_count", 10), ("bucket_count", 27)):
            metric = dict(labels, __name__="kytestore_kitecache_" + field)
            if field == "shard_assignment":
                metric["shard_ids"] = ids
            samples.append(dict(metric=metric, value=[123, str(value)]))
        return up

    writer = process("writer:9010", 31, 1, 0, 0, "0,2,4,6,8", 5)
    process("reader:9010", 33, 0, 1, 0, "0-9", 10)
    process("other:9010", 34, 0, 1, 0, "0-9", 10)
    page.route("**/api/v1/plugins/kitecache",
               lambda route: route.fulfill(json=dict(status="success", data=dict(result=samples))))
    page.goto(origin + "/plugins/kitecache")
    expect(page.locator("#shard-active")).to_have_text("5 / 10")
    expect(page.locator("#shard-missing")).to_have_text("5")
    expect(page.locator("#rows tr")).to_have_count(3)
    page.locator("#shard-next").click()
    expect(page.locator("#shard-page")).to_have_text("2 / 2")
    page.locator("#shard-id").fill("8")
    row = page.locator("#shard-rows tr")
    expect(row).to_have_count(1)
    expect(row.locator("td").nth(3)).to_have_text("2")
    row.locator("summary").click()
    expect(row.locator("details a")).to_have_count(2)
    page.clock.fast_forward(15000)
    expect(page.locator("#refresh")).to_be_enabled()
    expect(row.locator("details a").first).to_be_visible()
    expect(row).to_contain_text("reader:9010")
    scope = parse_qs(urlparse(row.locator("a").first.get_attribute("href")).query)
    assert scope["sdk"] == ["31"] and scope["shard"] == ["0"] and scope["namespace"] == ["7"]
    writer["value"][1] = "0"
    page.clock.fast_forward(15000)
    expect(page.locator("#shard-unknown")).to_have_text("10")
    expect(row).not_to_contain_text("writer:9010")
    samples.clear()
    process("new:9010", 35, 1, 0, 0, "0-9", 10)
    page.locator("#refresh").click()
    expect(page.locator("#shard-active")).to_have_text("10 / 10")
    expect(row).to_contain_text("new:9010")
    page.set_viewport_size({"width": 375, "height": 760})
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.close()


def verify_directory_refresh(browser, origin, errors):
    page = browser.new_page()
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.clock.install()
    page.goto(origin + "/?page=topology&view=disks")
    rows = page.locator("#list tbody tr")
    expect(rows).to_have_count(2)
    second = rows.nth(1).locator("a").first
    key = second.get_attribute("title")
    second.focus()
    expect(second).to_be_focused()

    # Change row order under a focused link at the next automatic tick.
    def reorder(route):
        fetched = route.fetch()
        view = fetched.json()
        view["catalog"]["targets"].reverse()
        route.fulfill(response=fetched, json=view)

    def remove(route):
        fetched = route.fetch()
        view = fetched.json()
        view["catalog"]["targets"] = [t for t in view["catalog"]["targets"] if t["disk"] != key]
        view["matches"] = 1
        route.fulfill(response=fetched, json=view)

    pattern = "**/api/v1/cluster?*"
    # Only intercept the single directory tick. The next navigation loads
    # a summary of its own and must not race a second intercepted request.
    page.route(pattern, reorder, times=1)
    page.clock.fast_forward(11000)
    first = rows.first.locator("a").first
    expect(first).to_have_attribute("title", key)
    expect(first).to_be_focused()
    page.keyboard.press("Enter")
    expect(page.locator("#detail-key")).to_have_text(key)
    page.goto(origin + "/?page=topology&view=disks")
    expect(rows).to_have_count(2)
    second.focus()
    page.route(pattern, remove, times=1)
    page.clock.fast_forward(11000)
    expect(rows).to_have_count(1)
    expect(page.locator("#selection-lost")).to_be_visible()
    expect(page.locator("#list tr.focus")).to_have_count(0)
    page.keyboard.press("Enter")
    page.keyboard.press("ArrowDown")
    expect(page.locator("#list tr.focus")).to_have_count(1)
    expect(page.locator("#selection-lost")).to_be_hidden()
    page.close()


def verify_manual_snapshots(browser, origin, disk, monitoring, errors):
    page = browser.new_page()
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.clock.install()
    boot = disk["route"].split("/")[1]
    source = page.locator("#source-status")
    body = page.locator("#detail-body")
    requests = []
    page.on("request", lambda r: requests.append(r.url) if "/api/v1/process/" in r.url else None)

    def expire(route):
        fetched = route.fetch()
        view = fetched.json()
        view["process"] = {"problem": "No current management route: process lease expired"}
        route.fulfill(response=fetched, json=view)

    pattern = "**/api/v1/cluster?*"
    for tab in ["config", "logs", "raw"] + ([] if monitoring else ["metrics"]):
        page.goto(origin + "/?disk=" + disk["disk"] + "&tab=" + tab)
        expect(source).to_contain_text(boot)
        expect(source).to_contain_text("Manual snapshot received")
        expect(body).not_to_be_empty()
        if tab == "config":
            body.locator('input[type="search"]').fill("read-mib-per-second")
            body.locator('input[type="checkbox"]').check()
            expect(body.locator("tbody tr")).to_have_count(1)
            expect(body.locator("tbody")).to_contain_text("75")
        count = len(requests)
        page.route(pattern, expire, times=1)
        page.clock.fast_forward(11000)
        expect(source).to_contain_text("lease expired")
        expect(body).to_be_empty()
        assert len(requests) == count, "directory refresh reloaded a manual snapshot"
        page.keyboard.press("r")
        expect(source).to_contain_text(boot)
        expect(body).not_to_be_empty()
    page.close()


def verify_grafana(page, origin, targets, disk, errors):
    def inspect(response):
        if "/api/ds/query" in response.url and not response.ok:
            errors.append(f"Grafana datasource query failed with {response.status}")

    def frame(board, title, **filters):
        expect(page.locator("iframe")).to_have_count(1, timeout=15000)
        panel = page.frame_locator("iframe")
        expect(panel.get_by_text(title, exact=True).first).to_be_visible(timeout=30000)
        path = urlparse(page.locator("iframe").get_attribute("src"))
        query = parse_qs(path.query)
        assert not path.netloc and path.path == f"/grafana/d/kytestore-{board}/"
        for k, v in filters.items():
            assert query[k] == [v], query
        return panel

    # A Grafana Live subscription needs a duplex upgrade, independent of HTTP panel queries.
    assert page.evaluate("""() => new Promise(resolve => {
      const ws = new WebSocket("ws://" + location.host + "/grafana/api/live/ws");
      const timer = setTimeout(() => { ws.close(); resolve(false); }, 5000);
      ws.onopen = () => ws.send(JSON.stringify({id: 1, connect: {}}));
      ws.onmessage = e => { clearTimeout(timer); ws.close(); resolve(JSON.parse(e.data).id === 1); };
      ws.onerror = () => { clearTimeout(timer); resolve(false); };
    })"""), "Grafana Live upgrade or subscription failed"
    page.on("response", inspect)
    disk_scope = {"var-disk": disk["disk"], "_dash.hideVariables": "true"}
    frame("disks", "Measured disks", **disk_scope)
    direct = urlparse(page.locator("#full").get_attribute("href"))
    assert direct.path == "/grafana/d/kytestore-disks/"
    assert parse_qs(direct.query)["var-disk"] == [disk["disk"]] and "kiosk" not in direct.query
    page.select_option("#window", "15m")
    frame("disks", "Measured disks", **disk_scope, **{"from": "now-15m"})
    page.locator('button[data-theme="light"]').click()
    frame("disks", "Measured disks", theme="light", **disk_scope)
    page.select_option("#board", "health")
    frame("health", "Awaiting Coordinator confirmation", **disk_scope)
    for role in ["ms", "coordinator"]:
        endpoint = next(t["rpc"] for t in targets if t["role"] == role)
        page.goto(origin + f"/?page={role}&key={endpoint}&tab=metrics")
        panel = frame("control", "Ready endpoints", **{"var-endpoint": endpoint, "var-service": role})
        expect(panel.get_by_text("100.00%", exact=True).first).to_be_visible(timeout=20000)
    page.goto(origin + "/?page=metrics&node=" + disk["node"])
    frame("cluster", "Coordinator directory", **{"var-node": disk["node"]})
    page.select_option("#board", "disks")
    frame("disks", "Measured disks", **{"var-node": disk["node"]})
    page.select_option("#board", "neofs")
    frame("neofs", "NeoFS scrape health")
    page.select_option("#board", "kitecache")
    frame("kitecache", "KiteCache scrape health")
    page.route("**/grafana/api/dashboards/uid/*", lambda route: route.fulfill(status=503))
    page.locator("#refresh").click()
    expect(page.locator("#chart-message")).to_contain_text("unavailable")
    expect(page.locator("iframe")).to_have_count(0)
    assert "7411" in page.locator("#summary").inner_text()
    raw = page.request.get(origin + "/api/v1/process/cs/" + disk["disk"] + "/metrics")
    assert raw.ok and "kytestore_chunkserver" in raw.text()
    page.unroute("**/grafana/api/dashboards/uid/*")
    page.locator("#refresh").click()
    frame("kitecache", "KiteCache scrape health")
