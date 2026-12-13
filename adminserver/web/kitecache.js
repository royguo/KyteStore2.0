import { parseSamples, summarize } from "./kitecache_metrics.mjs";
import { rangeLabel, selectShards, shardCoverage } from "./kitecache_shards.mjs";
import { by as byId, link, make, shell, showSummary } from "./shell.mjs";
import { metricsLink } from "./grafana.mjs";

shell("plugins");
const namespace = byId("namespace");
let processes = [];
let observed = new Map();
let coverage = shardCoverage(parseSamples([]), Date.now());
let page = 0;
const number = (n) => Number.isFinite(n) ? n.toLocaleString() : "—";
const age = (seconds) => Number.isFinite(seconds) ? number(seconds) + " s" : "—";

function metrics(p, text) {
  const a = link(text, metricsLink("kitecache", {
    cache_host: p.host, namespace: p.namespace, shard: p.shard, sdk: p.sdk,
  }));
  a.title = "Open metrics for SDK " + p.sdk + " · " + p.host;
  return a;
}

function row(id, values) {
  const tr = byId(id).insertRow();
  for (const value of values) tr.insertCell().append(value);
  return tr;
}

function configured(p) {
  if (!p.ranges) return "—";
  const ids = p.ranges.map(rangeLabel).join(", ");
  if (ids.length <= 24) return ids;
  const list = make("details");
  list.dataset.group = [p.namespace, p.sdk, "configured"].join("/");
  list.append(make("summary", number(p.assigned_shards) + " IDs"), ids);
  return list;
}

function members(list, group, inactive = false) {
  if (!list.length) return "—";
  if (list.length === 1) {
    const p = list[0];
    return metrics(p, p.sdk + " · " + p.host + (inactive ? " (inactive)" : ""));
  }
  const wrap = make("div", null, "shard-list");
  const details = make("details");
  details.dataset.group = group;
  details.append(make("summary", number(list.length) + (inactive ? " inactive" : " SDKs")));
  for (const p of list) details.append(metrics(p, p.sdk + " · " + p.host));
  wrap.append(details);
  return wrap;
}

function gap(ms) {
  const seconds = Math.floor(ms / 1000);
  if (seconds < 60) return seconds + "s";
  return Math.floor(seconds / 60) + "m " + seconds % 60 + "s";
}

function renderShards() {
  const selected = selectShards(coverage, namespace.value, byId("shard-state").value,
    byId("shard-id").value.trim(), page);
  const { rows, total, counts, partial, unavailable, pages } = selected;
  page = selected.page;
  const totals = [
    ["active", "Active", "ok"], ["missing", "No writer seen", "warn"],
    ["overlap", "Overlap", "bad"], ["unknown", "Unknown", "warn"],
  ];
  for (const [id, state, color] of totals) {
    const el = byId("shard-" + id);
    el.textContent = total ? number(counts[state]) + (id === "active" ? " / " + number(total) : "") : "—";
    el.className = counts[state] ? color : "";
  }
  const warnings = [];
  if (unavailable.length) warnings.push("Missing or inconsistent shard counts in namespace " +
    unavailable.join(", ") + ". Excluded from totals. Check SDK versions and settings.");
  if (partial.length) warnings.push("Incomplete scrape data for namespace " + partial.join(", ") +
    ". Only observed SDKs are listed. Unconfirmed writer status is unknown.");
  if (counts.Overlap) warnings.push("Multiple endpoints report a live writer. Check scrape times and current MS grants.");
  if (counts["No writer seen"]) warnings.push("Check the scrape targets and writer grants before restarting a writer.");
  byId("shard-warning").hidden = !warnings.length;
  byId("shard-warning").textContent = warnings.join(" ");
  byId("shard-rows").replaceChildren();
  const colors = { Active: "ok", Overlap: "bad" };
  for (const r of rows) {
    const status = make("span", r.state, colors[r.state] ?? "warn");
    const owners = r.writers.length ? members(r.writers, r.key + "/writers") : members(r.inactive, r.key + "/inactive", true);
    row("shard-rows", [r.namespace, rangeLabel(r), status, number(r.buckets), owners,
      members(r.followers, r.key + "/followers"), r.state === "No writer seen" ? gap(coverage.at - r.since) : "—"]);
  }
  byId("shard-empty").hidden = rows.length > 0;
  byId("shard-empty").textContent = total ? "No matching shards." : "No confirmed shard layout.";
  byId("shard-pages").hidden = pages <= 1;
  byId("shard-page").textContent = (page + 1) + " / " + pages;
  byId("shard-prev").disabled = page === 0;
  byId("shard-next").disabled = page >= pages - 1;
}

function render() {
  byId("history").href = metricsLink("kitecache", namespace.value ? { namespace: namespace.value } : {});
  renderShards();
  const stats = summarize(processes, namespace.value);
  const { visible } = stats;
  const followers = visible.filter((p) => p.follower === 1);
  const views = followers.filter((p) => p.follower_views > 0);
  const up = [...observed.values()].filter(Boolean).length;
  byId("targets").textContent = observed.size ? `${up} / ${observed.size}` : "—";
  byId("writers").textContent = visible.length ? number(visible.filter((p) => p.active_writer === 1).length) : "—";
  byId("followers").textContent = visible.length ? number(followers.length) : "—";
  byId("views").textContent = followers.length ? "Local views · " + number(followers.reduce((n, p) => n + p.follower_views, 0)) : "";
  byId("age").textContent = views.length ? age(Math.max(...views.map((p) => p.follower_oldest_check_age_seconds))) : "—";
  byId("hit-rate").textContent = Number.isFinite(stats.hitRate)
    ? stats.hitRate.toLocaleString(undefined, { style: "percent", maximumFractionDigits: 2 }) : "—";
  byId("get-counts").textContent = `Hits ${number(stats.hits)} · Misses ${number(stats.misses)}`;
  byId("errors").textContent = number(stats.totalErrors);
  byId("error-counts").textContent = stats.errors.filter(([, n]) => n > 0)
    .map(([op, n]) => op[0].toUpperCase() + op.slice(1) + " " + number(n)).join(" · ") ||
    (stats.totalErrors === 0 ? "No failed calls" : "By operation");
  byId("removals").textContent = number(stats.ttl + stats.lru);
  byId("key-counts").textContent = `TTL ${number(stats.ttl)} · LRU ${number(stats.lru)}`;
  byId("unlinked").textContent = number(stats.unlinked);
  byId("cleaner-failures").textContent = "House Cleaner failures · " + number(stats.failures);
  byId("rows").replaceChildren();
  for (const p of visible) {
    const { role } = p;
    const badge = make("span", role, role === "Writer" ? "ok" : role === "Follower" ? "follower" : "warn");
    const tr = row("rows", [metrics(p, p.host), p.namespace, p.sdk, badge, configured(p), number(p.owned_buckets),
      number(p.follower_views), p.follower_views ? age(p.follower_oldest_check_age_seconds) : "—",
      number(p.follower_fallbacks_total), number(p.grant_losses_total)]);
    tr.cells[4].className = "shard-list";
  }
  const reporting = new Set(processes.map((p) => p.host));
  for (const [host, healthy] of observed) {
    if (!reporting.has(host)) row("rows", [host, "—", "—", make("span", healthy ? "No samples" : "Down", "warn"),
      "—", "—", "—", "—", "—", "—"]);
  }
  byId("empty").hidden = byId("rows").rows.length > 0;
  byId("empty").textContent = observed.size ? "No matching processes." : "No KiteCache targets reporting.";
}

function install(samples) {
  // A periodic scrape must not collapse a long list while an operator is reading it.
  const expanded = new Map();
  for (const list of document.querySelectorAll("details[data-group][open]")) {
    expanded.set(list.dataset.group, list.scrollTop);
  }
  const parsed = parseSamples(samples);
  ({ processes, observed } = parsed);
  coverage = shardCoverage(parsed, Date.now(), coverage);
  const selected = namespace.value;
  const choices = new Set(coverage.groups.keys());
  if (selected) choices.add(selected);
  namespace.replaceChildren(new Option("All", ""));
  for (const value of [...choices].sort((a, b) => a - b)) namespace.add(new Option(value, value));
  namespace.value = selected;
  render();
  for (const list of document.querySelectorAll("details[data-group]")) {
    if (expanded.has(list.dataset.group)) {
      list.open = true;
      list.scrollTop = expanded.get(list.dataset.group);
    }
  }
}

async function refresh() {
  const button = byId("refresh");
  if (button.disabled) return;
  button.disabled = true;
  fetch("/api/v1/cluster?view=summary", { signal: AbortSignal.timeout(8000) })
    .then((r) => r.json()).then(showSummary)
    .catch(() => { byId("summary").textContent = "Cluster directory unavailable"; });
  const notice = byId("notice");
  try {
    const r = await fetch("/api/v1/plugins/kitecache", { cache: "no-store", signal: AbortSignal.timeout(8000) });
    byId("history").hidden = r.status === 404;
    if (r.status === 404) throw Error("Enable the monitoring package to collect KiteCache metrics.");
    if (!r.ok) throw Error("Monitoring is starting or unavailable.");
    const data = await r.json();
    if (data.status !== "success") throw Error("Prometheus could not load the current samples.");
    install(data.data.result);
    byId("stamp").textContent = "Queried " + new Date().toLocaleTimeString() + " · updates every 15 seconds";
    notice.hidden = true;
    if (!processes.length) byId("setup").open = true;
  } catch (e) {
    install([]);
    byId("stamp").textContent = "Waiting for monitoring";
    notice.hidden = false;
    notice.textContent = e.message;
    byId("setup").open = true;
  } finally {
    button.disabled = false;
  }
}
namespace.onchange = () => { page = 0; render(); };
byId("shard-state").onchange = byId("shard-id").oninput = () => { page = 0; renderShards(); };
byId("shard-prev").onclick = () => { page--; renderShards(); };
byId("shard-next").onclick = () => { page++; renderShards(); };
byId("refresh").onclick = refresh;
refresh();
setInterval(() => { if (!document.hidden) refresh(); }, 15000);
