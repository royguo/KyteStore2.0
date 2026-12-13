import { by, clock, make, size, table } from "./shell.mjs";

const names = { cs: "ChunkServer", ms: "MetaServer", rs: "RootServer" };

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
  let cursor = "", boot = "", serial = 0;
  by("log-actions").hidden = tab !== "logs";
  by("tail").onclick = () => load();
  by("older").onclick = () => load(cursor);
  async function load(before = "") {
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
      if (kind === "metrics") { body.replaceChildren(make("pre", text)); return; }
      const data = JSON.parse(text);
      if (kind === "logs") {
        cursor = data.before;
        boot = res.headers.get("X-Kyte-Dashboard-Instance");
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
      if (current === serial) body.replaceChildren(make("p", e.message, "warn"));
    } finally {
      if (current === serial) by("tail").disabled = false;
    }
  }
  return { load, clear() { ++serial; body.replaceChildren(); } };
}
