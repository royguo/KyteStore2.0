import { by, clock, link, make, number, ratio, size, table } from "./shell.mjs";
import { metricsLink } from "./grafana.mjs";

const short = (id) => id ? id.slice(0, 5) + "…" + id.slice(-5) : "—";
function identity(id, url) {
  const a = link(short(id), url);
  a.title = id;
  return a;
}
function usage(used, usable, partial) {
  if (used == null || !usable || used > usable) return "—";
  const span = make("span", size(used) + " / " + size(usable));
  span.append(make("small", partial ? " · partial" : " · " + ratio(used, usable), partial ? "warn" : ""));
  return span;
}

function nodeRow(n, live) {
  const url = "/?page=topology&view=disks&node=" + n.node;
  const states = [];
  if (n.expired) states.push(n.expired + " expired");
  if (n.pending) states.push(n.pending + " pending");
  if (n.live > n.sampled) states.push((n.live - n.sampled) + " unsampled");
  if (n.live > n.serving) states.push((n.live - n.serving) + " not confirmed serving");
  if (n.offline) states.push(n.offline + " offline");
  if (n.paused) states.push(n.paused + " paused");
  return [
    identity(n.node, url), n.host || "—",
    make("span", (live ? n.live : "—") + " / " + n.registered, n.expired ? "bad" : n.pending ? "warn" : live ? "ok" : ""),
    live ? n.sampled + " / " + n.live : "—",
    make("span", live ? states.join(" · ") || "Eligible" : "Unconfirmed", n.issues || n.paused ? "warn" : ""),
    usage(n.used_bytes, n.usable_bytes, n.sampled !== n.registered), clock(n.seen),
    link("Metrics", metricsLink("disks", { node: n.node })),
  ];
}

function processRow(t, view, back) {
  const cs = t.role === "cs";
  const key = cs ? t.disk : t.rpc;
  const sample = view.samples[t.role + "/" + key];
  const deadline = Date.parse(t.expires);
  const live = view.live && deadline > Date.parse(view.as_of);
  const pending = view.live && !live && deadline > Date.parse(view.catalog.at);
  const lease = !view.live ? "Unknown" : live ? "Live" : pending ? "Pending" : "Expired";
  const phase = sample?.phase || (live && !t.route ? "No dashboard" : "—");
  const path = "/?" + new URLSearchParams({ page: t.role === "cs" ? "topology" : t.role, role: t.role, key, back });
  const cells = cs ? [identity(key, path), identity(t.node, "/?page=topology&view=disks&node=" + t.node),
    t.rpc || t.rdma || "—"] : [link(key, path)];
  if (cs && t.rpc && t.rdma) cells[2] = make("span", t.rpc + " · RDMA " + t.rdma);
  if (cs && !t.rpc && t.rdma) cells[2] = "RDMA " + t.rdma;
  cells.push(make("span", lease, live ? "ok" : lease === "Expired" ? "bad" : "warn"),
    make("span", phase, phase === "serving" ? "ok" : live ? "warn" : ""));
  if (cs) {
    const policy = t.policy === "active" ? (!live ? "—" : t.accepts ? "Eligible" : "Paused") : t.policy;
    cells.push(policy, usage(sample?.used_bytes, sample?.usable_bytes, false));
  }
  cells.push(clock(t.seen), sample?.sample_ms ? clock(sample.sample_ms) : "—", link("Metrics", path + "&tab=metrics"));
  return cells;
}

export function directory(page, params, refresh) {
  const cs = page === "topology", nodes = cs && params.get("view") !== "disks";
  const node = cs && !nodes ? params.get("node") : "";
  const role = cs ? "cs" : page;
  let offset = Math.max(0, Number.parseInt(params.get("offset"), 10) || 0);
  let pageSize = 100, focused = 0, selected = null, timer;
  by("directory").hidden = by("move").hidden = false;
  by("views").hidden = !cs;
  by("service").hidden = cs;
  by("service").textContent = role === "ms" ? "MetaServer" : "Coordinator";
  by(nodes ? "node-view" : "disk-view").setAttribute("aria-current", "page");
  by("scope-metrics").href = cs ? metricsLink("disks", node ? { node } : {}) : metricsLink("control", { service: role });
  if (!cs) {
    by("search").placeholder = "RPC endpoint";
    by("state").querySelectorAll("[data-disk]").forEach((option) => option.remove());
  }
  if (node) {
    by("node-scope").hidden = false;
    by("node-scope").append(link("← All nodes", "/?page=topology"), make("span", "Node " + node));
  }
  by("search").value = params.get("q") || "";
  by("state").value = params.get("state") || "";
  const query = () => new URLSearchParams({ role, offset, view: nodes ? "nodes" : "", node: node || "",
    q: by("search").value.trim(), state: by("state").value });
  function change(next = 0, reset = true) {
    offset = Math.max(0, next);
    if (reset) selected = null;
    const url = new URL(location.href);
    for (const k of ["offset", "q", "state"]) {
      const val = query().get(k);
      if (val && (k !== "offset" || val !== "0")) url.searchParams.set(k, val);
      else url.searchParams.delete(k);
    }
    history.replaceState(null, "", url);
    refresh();
  }
  by("search").oninput = () => { clearTimeout(timer); timer = setTimeout(() => change(), 180); };
  by("state").onchange = () => change();
  by("prev").onclick = () => change(offset - pageSize);
  by("next").onclick = () => change(offset + pageSize);

  function highlight(i, move) {
    const rows = by("list").querySelectorAll("tbody tr");
    focused = rows.length ? Math.max(0, Math.min(rows.length - 1, i)) : -1;
    selected = rows[focused]?.dataset.key ?? null;
    by("selection-lost").hidden = true;
    rows.forEach((r, j) => r.classList.toggle("focus", j === focused));
    if (move) rows[focused]?.scrollIntoView({ block: "nearest" });
  }
  document.addEventListener("keydown", (e) => {
    if (e.ctrlKey || e.altKey || e.metaKey || e.isComposing) return;
    if (e.key === "Escape" && document.activeElement === by("search")) { by("search").blur(); return; }
    if (e.target.matches("input,select,button,a")) return;
    if (e.key === "/") by("search").focus();
    else if (e.key === "Enter") by("list").querySelector(".focus a")?.click();
    else if (["ArrowUp", "ArrowDown"].includes(e.key)) highlight(focused + (e.key === "ArrowDown" ? 1 : -1), true);
    else return;
    e.preventDefault();
  });
  function render(v) {
    pageSize = v.page_size;
    if (offset && offset >= v.matches) { change(0, false); return; }
    const last = ["Heartbeat", "Sampled", "History"];
    const cols = nodes ? ["Node ID", "Host IP", "Live disks", "Samples", "Status / placement", "Physical use *", "Last seen", "History"] :
      cs ? ["Disk ID", "Node ID", "RPC endpoint", "Lease", "Process", "Placement", "Physical use *", ...last] :
        ["RPC endpoint", "Lease", "Process", ...last];
    const back = location.search;
    const rows = nodes ? v.nodes.map((n) => nodeRow(n, v.live)) : v.catalog.targets.map((t) => processRow(t, v, back));
    const list = table(cols, rows);
    // Reconcile keyboard selection and DOM focus by identity. A page offset
    // can now refer to a different disk, and a row may have several links.
    const active = by("list").contains(document.activeElement) ? document.activeElement.href : null;
    const keys = nodes ? v.nodes.map((n) => n.node) : v.catalog.targets.map((t) => cs ? t.disk : t.rpc);
    for (const [i, row] of [...list.tBodies[0].rows].entries()) {
      row.dataset.key = keys[i];
      row.addEventListener("focusin", () => highlight(i, false));
      row.onclick = (e) => {
        if (!e.target.closest("a") && !window.getSelection().toString()) {
          highlight(i, false);
          row.querySelector("a").click();
        }
      };
    }
    by("list").replaceChildren(list);
    const index = selected === null ? 0 : keys.indexOf(selected);
    const links = list.tBodies[0].rows[index]?.querySelectorAll("a") || [];
    const restore = active && [...links].find((a) => a.href === active);
    if (index < 0 || (active && !restore)) {
      focused = -1;
      selected = "";
      by("selection-lost").hidden = false;
    } else {
      highlight(index, false);
      if (restore) restore.focus({ preventScroll: true });
    }
    by("empty").hidden = rows.length > 0;
    by("empty").textContent = v.catalog.cluster ? "No matching entries." : "Waiting for the first directory.";
    const range = v.matches ? number(offset + 1) + "–" + number(offset + rows.length) + " of " : "";
    by("range").textContent = range + number(v.matches) + (nodes ? " nodes" : cs ? " disks" : " processes");
    const s = v.filtered;
    by("filtered").textContent = v.live ? "Filtered · live " + number(s.live) + " / " + number(s.registered) +
      (cs ? " · samples " + number(s.sampled) + " · used " + (s.sampled ? size(s.used_bytes) + " / " + size(s.usable_bytes) : "—") : "") : "";
    by("prev").disabled = offset === 0;
    by("next").disabled = offset + pageSize >= v.matches;
  }
  return { query, render };
}
