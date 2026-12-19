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
