import { by, clock, make, number, ratio, size } from "./shell.mjs";
import { amplification, breakdown, forecast, history, trend } from "./neofs_capacity.mjs";
import { identity, shardIds } from "./neofs_metadata.mjs";

const multiple = n => n == null ? "—" : number(n, 2) + "×";
const rate = n => Number.isFinite(n) ? size(n) + "/s" : "—";
const period = by("trend-window"), metric = by("heat-kind");
const legend = { live: "Live records", meta: "Meta Blobs", obsolete: "Obsolete records", overhead: "Replicas & rounding",
  logical: "Logical", physical: "Physical est.", backlog: "GC backlog", amplification: "Physical / logical" };
const swatch = key => make("span", legend[key], "cap-key cap-" + key);

function svg(tag, attrs, text) {
  const el = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  if (text) el.textContent = text;
  return el;
}

function card(title, value, note) {
  const box = make("article");
  box.append(make("small", title), make("strong", value), make("span", note));
  return box;
}

function totals(u) {
  const target = u.capacity_bytes;
  const left = target - u.user_bytes;
  const usage = !Number.isFinite(left) ? "Waiting for reports" : !target ? "No configured limit"
    : ratio(u.user_bytes, target) + " used · " + size(Math.abs(left)) + (left < 0 ? " over" : " left");
  const limit = card("Soft capacity", target === 0 ? "Unlimited" : size(target), usage);
  if (target && Number.isFinite(left)) {
    const bar = make("meter");
    bar.max = target;
    bar.value = u.user_bytes;
    bar.setAttribute("aria-label", "Logical share of soft capacity");
    limit.querySelector("strong").append(bar);
  }
  const amp = amplification(u.physical_bytes, u.user_bytes);
  by("space").replaceChildren(
    card("Logical file size", size(u.user_bytes), number(u.files) + " files · " + number(u.directories) + " directories"),
    limit,
    card("Physical estimate", size(u.physical_bytes), "Reachable Meta + Data Blobs"),
    card("Space amplification", multiple(amp), "Physical estimate / logical size"));
  const box = by("breakdown"), parts = breakdown(u);
  if (!parts) return box.replaceChildren(make("p", "Waiting for consistent space reports.", "muted"));
  const bar = svg("svg", { viewBox: "0 0 1000 10", preserveAspectRatio: "none", "aria-hidden": true });
  let start = 0;
  const rows = make("div", null, "cap-parts");
  for (const [key, bytes] of Object.entries(parts)) {
    const width = u.physical_bytes ? 1000 * bytes / u.physical_bytes : 0;
    bar.append(svg("rect", { x: start, y: 0, width, height: 10, class: "cap-" + key }));
    start += width;
    rows.append(swatch(key), make("span", size(bytes)), make("small", ratio(bytes, u.physical_bytes)));
  }
  box.replaceChildren(bar, rows, make("small", "Data Blobs " + size(u.data_bytes) + " · single copy, includes headers"));
}

function graph(points, message) {
  const box = by("usage-history");
  const amp = by("trend-kind").value === "amplification";
  const keys = amp ? ["amplification"] : ["logical", "physical", "backlog"];
  const valid = points.filter(p => p.grant && keys.some(k => p[k] != null));
  if (!valid.length) return box.replaceChildren(make("p", message || "No complete samples in this period.", "muted"));
  const format = amp ? multiple : size;
  const peak = Math.max(...valid.flatMap(p => keys.map(k => p[k] ?? 0)));
  const max = peak || 1;
  const from = points[0].time, to = points.at(-1).time;
  const t = v => to - from >= 86400 ? new Date(v * 1000).toLocaleString("en-GB",
    { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" }) : clock(v * 1000);
  const chart = svg("svg", { viewBox: "0 0 580 160", role: "img", "aria-label": keys.map(k => legend[k]).join(", ") +
    " from " + t(from) + " to " + t(to) + ". Peak " + format(peak) });
  const x = time => 92 + (to === from ? 0 : 478 * (time - from) / (to - from));
  const y = value => 126 - 112 * value / max;
  for (const part of [0, .5, 1]) {
    const pos = y(part * max);
    chart.append(svg("line", { x1: 92, x2: 570, y1: pos, y2: pos }),
      svg("text", { x: 83, y: pos + 4, "text-anchor": "end" }, format(part * max)));
    if (from !== to || !part) chart.append(svg("text", { x: 92 + 478 * part, y: 151,
      "text-anchor": part === 0 ? "start" : part === 1 ? "end" : "middle" }, t(from + (to - from) * part)));
  }
  const labels = make("div", null, "cap-legend");
  for (const key of keys) {
    labels.append(swatch(key));
    let path = "", prev;
    for (const p of points) {
      if (p[key] == null) { prev = null; continue; }
      const connected = prev && prev.grant === p.grant && p.time - prev.time <= Math.ceil(+period.value / 120);
      path += (connected ? "L" : "M") + x(p.time) + "," + y(p[key]);
      if (!connected) chart.append(svg("circle", { cx: x(p.time), cy: y(p[key]), r: 2, class: "cap-" + key }));
      prev = p;
    }
    if (path) chart.append(svg("path", { d: path, class: "cap-" + key }));
  }
  for (const p of valid) {
    const band = svg("rect", { x: x(p.time) - 3, y: 9, height: 121, width: 8 });
    band.append(svg("title", {}, [t(p.time), ...keys.map(k => legend[k] + " " + format(p[k]))].join("\n")));
    chart.append(band);
  }
  box.replaceChildren(chart, labels);
}

function rates(u, r) {
  const change = r.growth;
  const note = !Number.isFinite(change) ? "Needs sustained history"
    : change > 0 ? rate(change) + " net growth" : "Flat or shrinking";
  by("rates").replaceChildren(
    card("GC backlog", size(u.gc_backlog_bytes), size(u.pending_gc_bytes) + " retired · single copy"),
    card("Estimated GC inflow", rate(r.generated), "Backlog change + cleared"),
    card("GC cleared", rate(r.completed), "Discard + retired Blobs"),
    card("Time to soft limit", forecast(u, change), note));
}

async function get(view, args, signal) {
  const response = await fetch("/api/v1/plugins/neofs/" + view + "?" + new URLSearchParams(args),
    { signal, cache: "no-store" });
  if (!response.ok) throw Error((await response.text()).slice(0, 165) || "Monitoring unavailable");
  return response.json();
}

// History and shard reports are independent. Changes in tabs, owner, page or
// filesystem cancel the affected request before it can paint old results.
let key, rows, current, navigate, points = [], historyTask, heatTask, page = 0, pageFence, tiles = [];
const perPage = 64;
async function loadHistory(reset) {
  historyTask?.abort();
  const { signal } = historyTask = new AbortController();
  if (reset) {
    points = [];
    graph(points, "Loading history…");
    rates(current.u, {});
  }
  const [cluster, ns, filesystem] = key.split("/");
  try {
    const result = await get("history", { cluster, ns, filesystem, window: period.value }, signal);
    if (signal.aborted) return;
    if (result.status !== "success" || result.data.resultType !== "matrix") throw Error("No history available.");
    points = history(result.data.result, key);
    graph(points);
    rates(current.u, trend(points, +period.value, current.owner, rows));
  } catch (error) {
    if (signal.aborted) return;
    points = [];
    graph(points, error.message);
    rates(current.u, {});
  }
}

function showTiles() {
  const field = metric.value, format = field === "files" ? number : size;
  const max = Math.max(0, ...tiles.map(t => Number(t?.[field] ?? 0)));
  const cells = tiles.map((item, index) => {
    const id = String(page * perPage + index);
    const b = make("button");
    b.append(make("small", "#" + id), make("strong", item ? format(Number(item[field])) : "—"));
    b.disabled = !item;
    if (!item) b.title = "Report missing or ownership changed";
    else {
      const n = Number(item[field]);
      b.className = "heat-" + (n ? Math.ceil(5 * n / max) : 0);
      b.title = "NM " + item.owner + " · " + number(+item.files) + " files · " + size(+item.user) +
        " logical · " + size(+item.physical) + " physical est. · " + size(+item.gc) + " GC backlog";
      b.onclick = () => navigate(id, item.owner);
    }
    b.setAttribute("aria-label", "Shard " + id + " · " + b.title);
    return b;
  });
  by("heat-grid").replaceChildren(...cells);
  const ramp = make("span", null, "heat-scale");
  for (let i = 0; i <= 5; i++) ramp.append(make("i", null, "heat-" + i));
  by("heat-caption").replaceChildren(make("small", "Select a shard to inspect its inodes."), make("small", "0"),
    ramp, make("small", format(max) + " · page max"));
}

function noTiles(text) {
  tiles = [];
  by("heat-grid").replaceChildren();
  by("heat-caption").replaceChildren(make("small", text));
}

async function loadTiles(reset) {
  heatTask?.abort();
  const { signal } = heatTask = new AbortController();
  const { owner, u } = current;
  const start = page * perPage;
  by("heat-count").textContent = (start + 1) + "–" + Math.min(start + perPage, u.shard_count) + " of " + u.shard_count;
  by("heat-prev").disabled = !page;
  by("heat-next").disabled = start + perPage >= u.shard_count || !pageFence;
  if (reset) noTiles("Reading shard reports…");
  if (!owner.values.nm_inspection_enabled)
    return noTiles("Enable --inspect=on on the owner of shard 0 to view cached shard reports.");
  try {
    const result = await get("inspect", { ...identity(owner), shard: 0, view: "space", after: start,
      fence: pageFence ?? (Number.isSafeInteger(u.space_fence) ? u.space_fence : 0) }, signal);
    if (signal.aborted) return;
    if (result.total !== String(u.shard_count) || !result.fence ||
        result.reports.length !== Math.min(perPage, u.shard_count - start))
      throw Error("Shard coverage changed. Refresh to reload.");
    pageFence = result.fence;
    const owners = new Map(rows.map(r => [r.id, new Set(shardIds(r))]));
    tiles = result.reports.map((tile, i) => tile && tile.shard === String(start + i) &&
      owners.get(tile.owner)?.has(tile.shard) ? tile : null);
    showTiles();
    by("heat-next").disabled = start + perPage >= u.shard_count;
  } catch (error) {
    if (signal.aborted) return;
    pageFence = null;
    page = 0;
    by("heat-prev").disabled = by("heat-next").disabled = true;
    noTiles(error.message);
  }
}

export function capacity(active, scope, members, selection, update, open) {
  const changed = key !== scope || current?.owner?.id !== selection.owner?.id ||
    current?.owner?.host !== selection.owner?.host || current?.u.space_fence !== selection.u.space_fence;
  key = scope;
  current = selection;
  rows = members;
  navigate = open;
  if (changed || !active || !current.ready) {
    heatTask?.abort();
    historyTask?.abort();
    page = 0;
    pageFence = null;
    points = [];
  }
  if (!active) return;
  totals(current.u);
  if (!current.ready) {
    rates(current.u, {});
    graph([], current.state);
    by("heat-count").textContent = "";
    by("heat-prev").disabled = by("heat-next").disabled = true;
    return noTiles(current.state);
  }
  if (changed || update) {
    loadHistory(changed || !points.length);
    loadTiles(changed || !tiles.length);
  }
}
period.onchange = () => { if (current?.ready) loadHistory(true); };
by("trend-kind").onchange = () => graph(points);
metric.onchange = () => { if (tiles.length) showTiles(); };
by("heat-prev").onclick = () => { --page; loadTiles(true); };
by("heat-next").onclick = () => { ++page; loadTiles(true); };
