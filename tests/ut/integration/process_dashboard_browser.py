"""Exercise the embedded process pages with an optional local Chromium executable."""

from playwright.sync_api import expect, sync_playwright


def verify_browser(executable, coordinator_process, meta, disk, history):
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=executable)
        page = browser.new_page(viewport={"width": 1280, "height": 800})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))

        def visit(process, role, section="overview"):
            page.goto(f"http://127.0.0.1:{process.http}/dashboard#{section}")
            expect(page.locator("#role")).to_have_text(role)
            expect(page.locator("#tab-" + section)).to_have_attribute("aria-selected", "true")

        visit(meta, "MetaServer")
        expect(page.locator("#queues")).to_contain_text("Physical RPC")
        expect(page.locator("#overview meter")).to_have_count(0)
        expect(page.locator("#overview th", has_text="Oldest")).to_be_hidden()

        visit(disk, "ChunkServer")
        expect(page.locator("#identity")).to_contain_text(disk.serving()["disk_id"])
        expect(page.locator("#overview meter")).to_be_visible()
        expect(page.locator("#queues canvas").first).to_be_visible()
        page.keyboard.press("t")
        page.reload()
        expect(page.get_by_role("button", name="Light", exact=True)).to_have_attribute("aria-pressed", "true")
        page.keyboard.press("2")
        page.keyboard.press("/")
        expect(page.locator("#cfgFilter")).to_be_focused()
        # Letters and digits entered in a filter must not trigger dashboard shortcuts.
        page.keyboard.type("rt1234")
        expect(page.locator("#cfgFilter")).to_have_value("rt1234")
        expect(page.locator("html")).to_have_attribute("data-theme", "light")
        page.locator("#cfgFilter").fill("read-mib-per-second")
        expect(page.locator("#cfgRows tr")).to_have_count(1)
        expect(page.locator("#cfgRows")).to_contain_text("75")
        page.locator("#cfgGroup").select_option("admission")
        page.locator("#cfgCustom").check()
        expect(page.locator("#cfgRows tr")).to_have_count(1)
        expect(page.locator("#cfgRows")).to_contain_text("Runtime")
        page.locator("#cfgFilter").focus()
        page.keyboard.press("Escape")
        page.keyboard.press("ArrowRight")
        expect(page.locator("#tab-metrics")).to_be_focused()
        page.locator("#metricFilter").fill("no-such-series")
        expect(page.locator("#metricRows tr")).to_have_count(0)
        page.locator("#metricFilter").fill(disk.serving()["disk_id"])
        expect(page.locator("#metricRows tr").first).to_be_visible()
        page.go_back()
        expect(page.locator("#config")).to_be_visible()
        page.set_viewport_size({"width": 375, "height": 800})
        page.locator("#tab-overview").click()
        expect(page.locator("#queues")).to_be_visible()
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        page.set_viewport_size({"width": 1280, "height": 800})
        expect(page.locator("#overview")).to_have_attribute("aria-busy", "false")

        # The management listener can respond even when the storage owner has stopped publishing.
        sample = disk.serving()
        sample.update(sample_current=False, used_bytes=None, queues=[], history=[])
        page.route("**/api/status", lambda route: route.fulfill(json=sample))
        page.locator("#refreshOverview").click()
        expect(page.locator("#sample")).to_contain_text("Stale sample")
        expect(page.locator("#overview meter")).to_have_count(0)
        expect(page.locator("#queueNote")).to_be_visible()
        page.unroute("**/api/status")
        page.locator("#refreshOverview").click()
        expect(page.locator("#sample")).to_contain_text("Sampled")
        expect(page.locator("#overview meter")).to_be_visible()

        history.write_text("".join(f"entry {i}\n" for i in range(250)))
        visit(coordinator_process, "Coordinator", "logs")
        expect(page.locator("#log")).to_contain_text("entry 249")
        page.locator("#older").click()
        expect(page.locator("#log")).to_contain_text("entry 149")
        history.rename(history.with_suffix(".rotated"))
        history.write_text("replacement\n")
        page.locator("#older").click()
        expect(page.locator("#notice")).to_contain_text("Log history changed")
        expect(page.locator("#older")).to_be_disabled()
        page.locator("#latest").click()
        expect(page.locator("#log")).to_have_text("replacement")
        expect(page.locator("#notice")).to_be_empty()
        assert not errors, errors
        browser.close()
