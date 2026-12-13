import { by, clock, make, size, table } from "./shell.mjs";

const names = { cs: "ChunkServer", ms: "MetaServer", coordinator: "Coordinator" };

export function processDetails(params, target, tab) {
  const { role, key } = target;
  const back = params.get("back");
  by("back").href = back?.startsWith("?") ? "/" + back : "/?page=" + (role === "cs" ? "topology&view=disks" : role);
  by("detail").hidden = false;
  by("detail-title").textContent = names[role];
  by("detail-key").textContent = key;
  for (const a of by("tabs").children) {
    const query = new URLSearchParams(params);
    query.set("tab", a.dataset.kind);
    a.href = "/?" + query;
    if (a.dataset.kind === tab) a.setAttribute("aria-current", "page");
  }
  const body = by("detail-body");
  const source = by("source-status");
  let cursor = "", boot = "", serial = 0;
  by("log-actions").hidden = tab !== "logs";
  by("tail").onclick = () => load();
  by("older").onclick = () => load(cursor);
  function clear(reason = "") {
    ++serial;
    boot = cursor = "";
    body.replaceChildren();
    by("older").disabled = by("tail").disabled = true;
    source.hidden = !reason;
    source.className = "warn";
    source.textContent = reason;
  }

  // A routine directory refresh validates the source without advancing the
  // log cursor or repeatedly downloading large manual snapshots.
  function update(route, manual, historical) {
    if (!route?.instance) {
      clear(route?.problem || "No confirmed process.");
      return;
    }
    if (historical) { clear(); return; }
    const changed = boot !== route.instance;
    if (changed) {
      clear();
      boot = route.instance;
    }
    if (changed || manual || tab === "status") load();
  }

  async function load(before = "") {
    if (!boot) return;
    const current = ++serial;
    by("older").disabled = true;
    by("tail").disabled = true;
    const kind = tab === "raw" ? "metrics" : tab;
    let path = "/api/v1/process/" + role + "/" + encodeURIComponent(key) + "/" + kind;
    if (before) path += "?" + new URLSearchParams({ before, instance: boot });
    try {
      const res = await fetch(path, { signal: AbortSignal.timeout(8000) });
      const text = await res.text();
      if (current !== serial) return;
      if (!res.ok) {
        let reason = text.trim();
        try { reason = JSON.parse(text).text || reason; } catch {}
        throw Error(reason);
      }
      if (res.headers.get("X-Kyte-Dashboard-Instance") !== boot) {
        throw Error("Process changed. Refresh the directory.");
      }
      const received = res.headers.get("X-Kyte-Received-At");
      const label = kind === "status" ? "Received" : "Manual snapshot received";
      source.hidden = false;
      source.className = "muted";
      source.textContent = label + " " + new Date(received).toLocaleString() + " · Instance " + boot;
      if (kind === "metrics") { body.replaceChildren(make("pre", text)); return; }
      const data = JSON.parse(text);
      if (kind === "logs") {
        cursor = data.before;
        const log = make("pre", data.text || "No entries.");
        body.replaceChildren(make("p", data.source + (data.clipped ? " · long entry clipped" : "")), log);
        if (!before) log.scrollTop = log.scrollHeight;
        by("older").disabled = !cursor;
      } else if (kind === "config") {
        body.replaceChildren(table(["Setting", "Effective value", "Source", "Applies"],
          data.map(([name, value, source, runtime]) => [name, value, source, runtime ? "Runtime" : "Startup"])));
      } else {
        const stamp = data.sample_ms ? clock(data.sample_ms) : "waiting";
        const state = make("p", data.phase + " · " + (data.sample_current ? "Sampled " : "Stale or missing sample · ") +
          stamp + " · PID " + data.pid + " · RSS " + size(data.rss_bytes) + " · Threads " + (data.threads ?? "—"),
          data.sample_current && data.phase === "serving" ? "ok" : "warn");
        const columns = ["Queue", "Depth", "Limit", "Peak", "Bytes", "Oldest (µs)", "Source"];
        const rows = data.queues.map(([name, source, depth, limit, peak, bytes, oldest]) =>
          [name, depth, limit, peak, size(bytes), oldest, source]);
        body.replaceChildren(state, table(columns, rows));
      }
    } catch (e) {
      if (current === serial) {
        cursor = "";
        body.replaceChildren();
        source.hidden = false;
        source.className = "warn";
        source.textContent = e.message + " · Press R to retry.";
      }
    } finally {
      if (current === serial) by("tail").disabled = false;
    }
  }
  return { update, clear };
}
