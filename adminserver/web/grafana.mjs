import { by, make } from "./shell.mjs";

// Only provisioned UIDs and their own variable names reach the frame.
// Grafana escapes multi-value variables for its Prometheus data source.
const storage = ["node", "disk"];
const boards = {
  cluster: ["Cluster", storage],
  disks: ["ChunkServer I/O", storage],
  health: ["Disk health", storage],
  control: ["MetaServer / Coordinator", ["service", "endpoint"]],
  neofs: ["NeoFS", ["fs_host", "fs_cluster", "fs_namespace", "filesystem", "nm"]],
  kitecache: ["KiteCache", ["cache_host", "namespace", "shard", "sdk"]],
};
const ranges = ["15m", "1h", "6h", "24h", "7d"];

export function metricsLink(board, scope = {}) {
  return "/?" + new URLSearchParams({ page: "metrics", board, ...scope });
}

export function grafanaPath(board, scope, range, theme, embed, pinned) {
  const args = new URLSearchParams({
    from: "now-" + (ranges.includes(range) ? range : "1h"), to: "now", theme,
  });
  for (const name of boards[board][1]) {
    for (const value of scope.getAll(name)) args.append("var-" + name, value);
  }
  if (embed) {
    args.set("kiosk", "true");
    args.set("_dash.hideTimePicker", "true");
    args.set("_dash.hideLinks", "true");
    if (pinned) args.set("_dash.hideVariables", "true");
  }
  return "/grafana/d/kytestore-" + board + "/?" + args;
}

export function charts(params, process) {
  const fallback = process ? (process.role === "cs" ? "disks" : "control") : "cluster";
  const permitted = process ? (process.role === "cs" ? ["disks", "health"] : ["control"]) : Object.keys(boards);
  for (const id of permitted) by("board").add(new Option(boards[id][0], id));
  const chosen = params.get("board");
  by("board").value = permitted.includes(chosen) ? chosen : fallback;
  by("board").disabled = permitted.length === 1;
  if (ranges.includes(params.get("range"))) by("window").value = params.get("range");
  const scope = new URLSearchParams(process ? (process.role === "cs" ? { disk: process.key } :
    { service: process.role, endpoint: process.key }) : params);
  const message = by("chart-message");
  let enabled = false, loaded = "", checking = false, revision = 0;

  // The embedded dashboard owns its variable picker. Read its same-origin
  // URL before changing the range, theme or board, without accessing Grafana's DOM.
  function rememberFilters() {
    if (!loaded || process) return;
    const frame = by("chart").querySelector("iframe");
    // A reverse proxy may redirect to sign-in. Keep the original selection
    // until the dashboard returns to the console origin.
    let url;
    try { url = new URL(frame.contentWindow.location.href); } catch { return; }
    if (!url.pathname.startsWith("/grafana/d/kytestore-" + loaded + "/")) return;
    for (const name of boards[loaded][1]) {
      const values = url.searchParams.getAll("var-" + name);
      if (!values.length) continue;
      scope.delete(name);
      for (const value of values) if (value !== "$__all") scope.append(name, value);
    }
  }
  function path(embed) {
    return grafanaPath(by("board").value, scope, by("window").value,
      document.documentElement.dataset.theme, embed, !!process);
  }
  by("full").onclick = () => {
    rememberFilters();
    by("full").href = path(false);
  };
  function updateURL() {
    rememberFilters();
    const query = new URLSearchParams(process ? location.search : scope);
    query.set("board", by("board").value);
    query.set("range", by("window").value);
    history.replaceState(null, "", "?" + query);
    show(enabled, true);
  }
  by("board").onchange = by("window").onchange = updateURL;

  function unavailable(text) {
    by("chart").replaceChildren();
    by("full").hidden = true;
    message.textContent = text;
    loaded = "";
  }
  // Recheck readiness while the supervisor restarts Grafana. A routine
  // inventory update must never reload a healthy frame or reset its scroll.
  async function show(monitoring, force = false) {
    enabled = monitoring;
    if (!enabled) {
      ++revision;
      checking = false;
      unavailable(process ? "Monitoring is disabled. Use R to request the current OpenMetrics snapshot." :
        "Monitoring is disabled. Deploy the monitoring package with --monitoring to view Grafana.");
      return;
    }
    if (checking && !force) return;
    if (force) rememberFilters();
    const board = by("board").value;
    const current = ++revision;
    checking = true;
    const filters = boards[board][1].filter((k) => scope.has(k));
    by("scope").textContent = process ? filters.map((k) => k + " " + scope.get(k)).join(" · ") : "";
    by("clear-scope").hidden = !filters.length || !!process;
    by("clear-scope").href = metricsLink(board, { range: by("window").value });
    if (force || loaded !== board) unavailable("Connecting to Grafana…");
    try {
      const check = loaded ? "health" : "dashboards/uid/kytestore-" + board;
      const response = await fetch("/grafana/api/" + check, { cache: "no-store", signal: AbortSignal.timeout(6000) });
      if (!response.ok) throw Error();
      const status = await response.json();
      if (current !== revision) return;
      if (loaded === board && status.database === "ok") return;
      if (status.dashboard?.uid !== "kytestore-" + board) throw Error();
      const frame = make("iframe");
      frame.title = boards[board][0] + " · Grafana";
      frame.src = path(true);
      frame.onload = () => { if (frame.isConnected) message.textContent = ""; };
      by("chart").replaceChildren(frame);
      by("full").href = path(false);
      by("full").hidden = false;
      loaded = board;
    } catch {
      if (current === revision) unavailable("Grafana is starting or unavailable. Retrying automatically.");
    } finally {
      if (current === revision) checking = false;
    }
  }
  return show;
}
