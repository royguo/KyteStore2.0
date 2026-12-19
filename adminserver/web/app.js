import { by, shell, showSummary } from "./shell.mjs";
import { cluster } from "./cluster.mjs";
import { directory } from "./directory.mjs";
import { charts } from "./grafana.mjs";
import { processDetails, showConfiguration } from "./process.mjs";

const params = new URLSearchParams(location.search);
const requested = params.get("page");
const page = ["topology", "ms", "coordinator", "metrics"].includes(requested) ? requested : "cluster";
// Keep existing Grafana links to /?disk=...&tab=logs working.
const disk = !requested && /^[0-9a-f]{32}$/.test(params.get("disk")) ? params.get("disk") : null;
const role = disk || page === "topology" ? "cs" : page;
const key = disk || params.get("key");
const target = key && ["cs", "coordinator", "ms"].includes(role) ? { role, key } : null;
const tab = ["config", "metrics", "raw", "logs"].includes(params.get("tab")) ? params.get("tab") : "status";
const chartMode = page === "metrics" || (target && tab === "metrics");
const detail = target && processDetails(params, target, tab);
const listing = !target && ["topology", "ms", "coordinator"].includes(page) && directory(page, params, refresh);
const showCharts = chartMode && charts(params, target);
let last, request = 0;

shell(disk ? "topology" : page, () => {
  if (showCharts && last) showCharts(last.monitoring, true);
});
by("cluster").hidden = page !== "cluster" || !!target;
by("metrics").hidden = !chartMode;
by("refresh").onclick = () => refresh(true);

// Configuration is immutable until restart. Load it only on explicit expansion.
by("console-settings").ontoggle = async (event) => {
  if (!event.target.open) return;
  const body = by("console-config");
  body.textContent = "Loading configuration…";
  try {
    const response = await fetch("/api/v1/config", { signal: AbortSignal.timeout(8000) });
    if (!response.ok) throw Error("Cannot load AdminServer configuration.");
    showConfiguration(body, await response.json());
  } catch (error) {
    body.textContent = error.message;
  }
};

async function refresh(manual = false) {
  const current = ++request;
  const query = listing ? listing.query() : new URLSearchParams({ view: "summary" });
  if (target) query.set("process", target.role + "/" + target.key);
  try {
    const r = await fetch("/api/v1/cluster?" + query, { cache: "no-store", signal: AbortSignal.timeout(8000) });
    if (!r.ok) throw Error(r.status === 400 ? "Invalid directory filter." : "Console unavailable.");
    const view = await r.json();
    if (current !== request) return;
    last = view;
    showSummary(view);
    by("notice").hidden = !view.problem;
    by("notice").textContent = view.problem || "";
    if (detail) detail.update(view.process, manual, chartMode && view.monitoring);
    if (listing) listing.render(view);
    else if (showCharts) {
      by("chart-controls").hidden = !view.monitoring;
      showCharts(view.monitoring, manual);
    } else if (!target) cluster(view);
  } catch (e) {
    if (current !== request) return;
    detail?.clear("Cannot verify the current process. Check the console connection.");
    by("notice").hidden = false;
    by("notice").textContent = e.message + (last ? " · Showing the last successful update." : "");
  }
}
refresh();
setInterval(() => { if (!document.hidden) refresh(); }, 10000);
