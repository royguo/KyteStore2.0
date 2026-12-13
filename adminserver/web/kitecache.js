import { parseSamples, summarize } from "./kitecache_metrics.mjs";
import { by as byId, shell, showSummary } from "./shell.mjs";
import { metricsLink } from "./grafana.mjs";

shell("plugins");
const namespace = byId("namespace");
let processes = [];
let observed = new Map();
const number = (n) => Number.isFinite(n) ? n.toLocaleString() : "—";
const age = (seconds) => Number.isFinite(seconds) ? number(seconds) + " s" : "—";

function row(values, badgeClass, sdk) {
  const tr = byId("rows").insertRow();
  values.forEach((text, index) => {
    const cell = tr.insertCell();
    if (index === 0 && sdk) {
      const a = document.createElement("a");
      a.href = metricsLink("kitecache", { cache_host: sdk.host, namespace: sdk.namespace, shard: sdk.shard, sdk: sdk.sdk });
      a.textContent = text;
      a.title = "Open metrics for this SDK";
      cell.append(a);
    } else if (index === 3) {
      const badge = document.createElement("span");
      badge.className = "badge " + badgeClass;
      badge.textContent = text;
      cell.append(badge);
    } else cell.textContent = text;
  });
}

function render() {
  byId("history").href = metricsLink("kitecache", namespace.value ? { namespace: namespace.value } : {});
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
    row([p.host, p.namespace, p.shard + " / " + p.sdk, role, number(p.owned_buckets), number(p.follower_views),
      p.follower_views ? age(p.follower_oldest_check_age_seconds) : "—",
      number(p.follower_fallbacks_total), number(p.grant_losses_total)], role === "Writer" ? "ok" : role === "Follower" ? "follower" : "", p);
  }
  const reporting = new Set(processes.map((p) => p.host));
  for (const [host, healthy] of observed) {
    if (!reporting.has(host)) row([host, "—", "—", healthy ? "No samples" : "Down", "—", "—", "—", "—", "—"], "warn");
  }
  byId("empty").hidden = byId("rows").rows.length > 0;
  byId("empty").textContent = observed.size ? "No matching processes." : "No KiteCache targets reporting.";
}

function install(samples) {
  ({ processes, observed } = parseSamples(samples));
  const selected = namespace.value;
  const choices = new Set(processes.map((p) => p.namespace));
  if (selected) choices.add(selected);
  namespace.replaceChildren(new Option("All", ""));
  for (const value of choices) namespace.add(new Option(value, value));
  namespace.value = selected;
  render();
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
namespace.onchange = render;
byId("refresh").onclick = refresh;
refresh();
setInterval(() => { if (!document.hidden) refresh(); }, 15000);
