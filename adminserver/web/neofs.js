import { by, clock, link, make, number, shell, showSummary, size, table } from "./shell.mjs";
import { metricsLink } from "./grafana.mjs";
import { freshSample, parseSpace, spaceView } from "./neofs_metrics.mjs";
import { inspector, openShard } from "./neofs_inspector.mjs";
import { capacity } from "./neofs_dashboard.mjs";

shell("plugins");
const selector = by("filesystem");
const pageSize = 25;
let parsed = parseSpace([]), page = 0;
const age = ms => Number.isFinite(ms) ? number(ms / 1000, 1) + " s" : "—";
function processRow(p) {
  const v = p.values;
  const ids = p.blocks.map(b => b.ids).join(", ");
  const shards = make("details");
  shards.append(make("summary", number(v.assigned_shards) + " shards"), make("span", ids, "shard-list"));
  const metrics = metricsLink("neofs", { ...p.scope, fs_host: p.host, nm: p.id });
  const stale = !freshSample(v);
  return [link(p.host, metrics), p.id, ids.length > 22 ? shards : ids || "—", number(v.takeover_shards),
    v.nm_topology_current === 1 ? "Current" : make("span", "Unavailable", "warn"), number(v.nm_wal_queue_waiters),
    make("span", stale ? "Incomplete" : age(v.local_sample_age_ms), stale ? "warn" : ""),
    size(v.local_user_bytes), number(v.local_files), number(v.local_writing_blobs), number(v.local_pending_unlinks),
    stale ? "—" : size(v.local_gc_backlog_bytes), stale ? "—" : age(v.local_gc_backlog_age_ms),
    number(v.local_gc_errors), number(v.report_failures_total + v.snapshot_errors_total)];
}

function render(update = false) {
  const rows = parsed.groups.get(selector.value) ?? [];
  const selection = spaceView(rows, by("shard-id").value.trim());
  const { owner, u, state, visible, observed } = selection;
  const tabs = by("fs-tabs").querySelectorAll('a[href^="#"]');
  const current = [...tabs].find(a => a.hash === location.hash) ?? tabs[0];
  for (const tab of tabs) {
    if (tab === current) tab.setAttribute("aria-current", "page");
    else tab.removeAttribute("aria-current");
    by(tab.hash.slice(1) + "-view").hidden = tab !== current;
  }
  inspector(selector.value, rows);
  by("history").href = metricsLink("neofs", rows[0]?.scope);
  const missing = [...parsed.endpoints].filter(([, up]) => !up).map(([host]) => host);
  by("down").hidden = !missing.length;
  by("down").textContent = "Scrape failed · " + missing.join(" · ");
  by("targets").textContent = (parsed.endpoints.size - missing.length) + "/" + parsed.endpoints.size + " targets up across all filesystems";
  by("space-state").replaceChildren(make("strong", state, state === "Current" ? "ok" : "warn"),
    make("small", owner ? "Shard 0 · NM " + owner.id + " · " + owner.host + " · oldest report " + age(u.space_oldest_report_ms)
      : "Global totals are unavailable until a single owner reports."));
  if (observed.valid) {
    const coverage = "Shard reports " + number(u.space_reported_shards) + "/" + observed.total;
    by("space-state").append(make("small", coverage + " · " + number(u.space_stale_shards) + " stale · " +
      observed.missing + " missing · " + observed.overlap + " overlapping"));
  }
  capacity(current.hash === "#capacity", selector.value, rows, selection, update, (id, owner) => {
    location.hash = "files";
    openShard(id, owner);
  });
  const pages = Math.ceil(visible.length / pageSize);
  page = Math.max(0, Math.min(page, pages - 1));
  by("prev").disabled = page === 0;
  by("next").disabled = page + 1 >= pages;
  by("page").textContent = pages ? (page + 1) + " / " + pages : "—";
  by("rows").replaceChildren(visible.length ? table(["Endpoint", "NM ID", "Shard IDs", "Taken over", "Topology", "WAL waiters", "Sample age",
    "User bytes", "Files", "Writing blobs", "Unlinks", "GC backlog", "Backlog age", "GC errors", "Report errors"],
    visible.slice(page * pageSize, (page + 1) * pageSize).map(processRow)) :
    make("p", rows.length ? "No server reports this shard." : "No current samples for this filesystem.", "muted"));
}

async function refresh() {
  if (by("refresh").disabled) return;
  by("refresh").disabled = true;
  fetch("/api/v1/cluster?view=summary", { signal: AbortSignal.timeout(8000) })
    .then(r => r.json()).then(showSummary)
    .catch(() => { by("summary").textContent = "Cluster directory unavailable"; });
  try {
    const response = await fetch("/api/v1/plugins/neofs", { cache: "no-store", signal: AbortSignal.timeout(8000) });
    by("history").hidden = response.status === 404;
    if (response.status === 404) throw Error("Enable bundled monitoring to collect NeoFS metrics.");
    if (!response.ok) throw Error("Monitoring is starting or unavailable.");
    const data = await response.json();
    if (data.status !== "success") throw Error("Prometheus could not load the current samples.");
    parsed = parseSpace(data.data.result);
    const choices = new Set(parsed.groups.keys());
    const current = selector.value;
    if (current) choices.add(current);
    selector.replaceChildren(...[...choices].sort().map(key => new Option(key, key)));
    if (current) selector.value = current;
    by("notice").hidden = true;
    by("stamp").textContent = "Cluster / namespace / filesystem · " + clock(Date.now()) + " · 15 s refresh";
  } catch (error) {
    parsed = parseSpace([]);
    by("notice").hidden = false;
    by("notice").textContent = error.message;
    by("stamp").textContent = "Waiting for monitoring";
  } finally {
    if (!parsed.groups.size) by("setup").open = true;
    by("refresh").disabled = false;
    render(true);
  }
}
selector.onchange = by("shard-id").oninput = () => { page = 0; render(); };
by("prev").onclick = () => { page--; render(); };
by("next").onclick = () => { page++; render(); };
window.addEventListener("hashchange", () => render(true));
by("refresh").onclick = refresh;
refresh();
setInterval(() => { if (!document.hidden) refresh(); }, 15000);
