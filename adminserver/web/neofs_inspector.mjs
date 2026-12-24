import { by, clock, link, make, number, size, table } from "./shell.mjs";
import { binding, lookup } from "./blob_view.mjs";
import { component, folderParent, identity, ranges, resolveOwner, shardIds } from "./neofs_metadata.mjs";

const index = by("fs-index"), mapping = by("fs-mapping"), blob = by("fs-blob");
const path = by("file-path"), search = by("nm-search"), trail = by("fs-trail");
const bytes = v => size(Number(v));
const exact = v => BigInt(v).toLocaleString("en-US");
const short = id => id.slice(0, 6) + "…" + id.slice(-7);
const date = v => v === "0" ? "—" : new Date(Number(v)).toLocaleString("en-GB", { hour12: false });
const enabled = n => n.values.nm_inspection_enabled === 1;
const available = n => enabled(n) && n.values.nm_topology_current === 1;
let key, signature, nodes = [], nm, shard, filter = "", listing, detail, chosen, task;
let directory = false, listPages = [], extentPages = [], resolved = "", at;
const folder = by("fs-folder"), parent = by("fs-parent");
let location = null;
const view = () => directory ? "directories" : "files";

function button(label, action, active, cls) {
  const b = make("button", label, cls);
  b.type = "button";
  if (active !== undefined) b.setAttribute("aria-pressed", String(active));
  b.onclick = action;
  return b;
}

function title(num, name, right) {
  const el = make("div", null, "fs-title");
  if (num) el.append(make("span", num));
  el.append(name);
  if (right) el.append(right);
  return el;
}

function facts(...pairs) {
  const list = make("dl", null, "fs-facts");
  for (const [label, value, tooltip] of pairs) {
    const pair = make("div");
    const v = make("dd");
    v.append(value);
    if (tooltip) v.title = tooltip;
    pair.append(make("dt", label), v);
    list.append(pair);
  }
  return list;
}

function pager(pages, next, action) {
  const box = make("div", null, "fs-controls");
  const back = button("Previous", () => action(pages.slice(0, -1)));
  const more = button("Next", () => action([...pages, next]));
  back.disabled = !pages.length;
  more.disabled = !next || next === "0";
  box.append(back, make("small", "Page " + (pages.length + 1)), more);
  return box;
}

function status(text, error = false) {
  trail.replaceChildren(make("span", text, error ? "warn" : "muted"));
}

function breadcrumb() {
  const parts = ["FS " + key.split("/").at(-1), "NM " + nm.id, "Shard " + shard];
  if (detail) parts.push("Inode " + detail.items[0].inode);
  if (chosen) parts.push("Extent @ " + bytes(chosen.offset));
  trail.replaceChildren();
  for (const part of parts) {
    if (trail.childNodes.length) trail.append(make("span", "›", "muted"));
    trail.append(make("strong", part));
  }
  trail.append(make("small", "Sampled " + clock(at), "push"));
}

async function fetchJson(url, signal) {
  const r = await fetch(url, { cache: "no-store", signal });
  if (!r.ok) throw Error((await r.text()).slice(0, 240) || "Lookup failed");
  const result = await r.json();
  signal.throwIfAborted();
  return result;
}

function inspect(n, args, signal) {
  const params = new URLSearchParams({ ...identity(n), ...args });
  return fetchJson("/api/v1/plugins/neofs/inspect?" + params, signal);
}

// A new selection supersedes all stages of an older path walk. A scrape
// refresh never starts an index read or silently advances an existing page.
async function run(work) {
  task?.abort();
  const active = task = new AbortController();
  const timer = setTimeout(() => active.abort("timeout"), 10000);
  const signal = active.signal;
  status("Reading metadata…");
  try {
    await work(signal);
    if (task === active) breadcrumb();
  } catch (err) {
    if (task === active) status(signal.aborted ? "Lookup timed out. Retry the selection." : err.message, true);
  } finally {
    clearTimeout(timer);
    if (task === active) task = null;
  }
}

function clearDetail() {
  chosen = detail = null;
  extentPages = [];
  resolved = "";
  blob.hidden = true;
  blob.replaceChildren();
  mapping.replaceChildren(title("03", "Inode & extents"), make("p", "Select an inode or enter an absolute path.", "muted"));
}

function clearIndex() {
  folder.hidden = true;
  parent.hidden = true;
  index.hidden = mapping.hidden = false;
  location = null;
  listing = null;
  listPages = [];
  index.replaceChildren(title("02", "Shard index"), make("p", "Select a shard to list its inodes.", "muted"));
  clearDetail();
}

function selectNode(n) {
  task?.abort();
  task = null;
  nm = n;
  shard = null;
  directory = false;
  path.value = "";
  clearIndex();
  drawNodes();
  drawShards(0);
  if (!n || !enabled(n)) status("For metadata inspection, enable --inspect=on on each NM.", true);
  else if (!available(n)) status("NM topology unavailable. Check monitoring and retry.", true);
  else status("Select a shard below or inspect a path across this filesystem.");
}

function drawNodes() {
  const visible = nodes.filter(n => (n.host + " " + n.id).includes(filter));
  by("nm-count").textContent = number(visible.length);
  by("nm-list").replaceChildren(...visible.map(n => {
    const b = button(null, () => selectNode(n), nm === n, "fs-nm");
    const line = make("span");
    line.append(make("strong", "NM " + n.id), make("small", available(n) ? "● Online" : enabled(n) ? "● Stale" : "Metrics",
      available(n) ? "ok" : "warn"));
    b.append(line, make("small", n.host), make("small", n.shards.length + " shards · " + number(n.values.local_files) + " files"));
    return b;
  }));
}

function drawShards(page) {
  const ids = nm?.shards ?? [], box = by("shard-select"), batch = 24;
  by("shard-count").textContent = number(ids.length);
  const grid = make("div", null, "fs-shards");
  for (const id of ids.slice(page * batch, (page + 1) * batch)) {
    const b = button(id, () => browse(id, false), shard === id);
    b.disabled = !available(nm);
    b.setAttribute("aria-label", "Shard " + id);
    grid.append(b);
  }
  box.replaceChildren(grid);
  if (ids.length > batch) box.append(pager(Array(page), (page + 1) * batch < ids.length, pages => drawShards(pages.length)));
}

function drawIndex() {
  const top = index.querySelector(".fs-rows")?.scrollTop ?? 0;
  const p = listing;
  const tabs = make("div", null, "fs-controls");
  tabs.append(button("Files", () => browse(shard, false), !directory), button("Directories", () => browse(shard, true), directory));
  const head = link("Meta Blob ↗", "/blobs?" + lookup("id", p.meta_blob, "", "0"));
  head.title = "Current journal head " + p.meta_blob + " · published " + exact(p.published) + " B";
  index.replaceChildren(title("02", "Shard " + shard, make("small", "Fence " + p.fence)),
    facts(["Files", exact(p.files)], ["Directories", exact(p.directories)], ["Logical", bytes(p.user_bytes)],
      ["Meta", bytes(p.meta_bytes)], ["Data", bytes(p.data_bytes)], ["Journal", head]), tabs);
  const rows = [...p.items];
  const current = detail?.items[0];
  // A path may resolve to a row beyond the first page. Keep it visible
  // without scanning the shard for its ordinal.
  const pin = current && resolved && !rows.some(i => i.inode === current.inode);
  if (pin) rows.unshift(current);
  const list = table(["Inode", directory ? "Width" : "Size", directory ? "First" : "Links"], rows.map(i => {
    const b = button(i.inode, () => {
      if (directory) navigate({ inode: i.inode, shard, owner: nm.id, fence: p.fence, directory: true });
      else openInode(i.inode);
    }, current?.inode === i.inode, "fs-inode");
    if (pin && i === current) b.title = "Path result · pinned above this page";
    return [b, directory ? i.width : bytes(i.size), directory ? i.first_shard : i.links];
  }));
  const scroller = make("div", null, "scroll fs-rows");
  scroller.append(rows.length ? list : make("p", "No " + view() + " on this shard.", "muted"));
  index.append(scroller, pager(listPages, p.next, pages => browse(shard, directory, pages, p.fence)));
  scroller.scrollTop = top;
}

function browse(id, dirs, pages = [], fence = "0") {
  clearIndex();
  path.value = "";
  shard = id;
  directory = dirs;
  drawShards(Math.floor(nm.shards.indexOf(shard) / 24));
  index.replaceChildren(title("02", "Shard " + shard));
  run(async signal => {
    listing = await inspect(nm, { shard, view: view(), fence, after: pages.at(-1) ?? "0" }, signal);
    listPages = pages;
    at = Date.now();
    drawIndex();
  });
}

// Lengths are relative to this page only. Use exact offsets up to the
// final pixel projection, including when the file exceeds 2^53 bytes.
function extentBar(rows) {
  const svg = element => document.createElementNS("http://www.w3.org/2000/svg", element);
  const bar = svg("svg");
  bar.setAttribute("viewBox", "0 0 1000 10");
  bar.setAttribute("preserveAspectRatio", "none");
  bar.setAttribute("aria-hidden", "true");
  const left = BigInt(rows[0].offset);
  const width = BigInt(rows.at(-1).offset) + BigInt(rows.at(-1).length) - left;
  if (width > 0n) for (const row of rows) {
    const part = svg("rect");
    const title = svg("title");
    title.textContent = (row.hole ? "Hole" : "Extent") + " at " + exact(row.offset) + " B · " + bytes(row.length);
    part.append(title);
    part.setAttribute("x", 1000 * Number(BigInt(row.offset) - left) / Number(width));
    part.setAttribute("width", 1000 * Number(row.length) / Number(width));
    part.setAttribute("height", 10);
    part.setAttribute("class", row.hole ? "fs-hole" : row === chosen ? "fs-selected" : "fs-run");
    if (!row.hole) part.onclick = () => openBlob(row);
    bar.append(part);
  }
  return bar;
}

function drawDetail() {
  const top = mapping.querySelector(".fs-extents")?.scrollTop ?? 0;
  const i = detail.items[0];
  mapping.replaceChildren(title("03", "Inode " + i.inode, make("small", "File")));
  if (resolved) mapping.append(make("div", resolved, "fs-path"));
  mapping.append(facts(["File size", bytes(i.size), exact(i.size) + " B"], ["Links", i.links], ["Modified", date(i.modified)]));
  if (i.links === "0") mapping.append(make("p", "No visible names. This inode may be open, uploading or pending deletion.", "warn"));
  if (i.inline_bytes !== "0" || i.size === "0") {
    mapping.append(make("p", i.size === "0" ? "Empty file · no extents" :
      bytes(i.inline_bytes) + " inline in the inode · no Data Blob", "muted"));
    return;
  }
  mapping.append(title("", "Extent map", make("small", "Logical → physical")));
  const rows = ranges(detail, extentPages.at(-1) ?? "0");
  if (rows.length) mapping.append(extentBar(rows));
  const list = table(["File offset", "Length", "Blob offset", "Data Blob"], rows.map(e => {
    if (e.hole) return [exact(e.offset), bytes(e.length), "—", make("span", "Hole", "muted")];
    const b = button(short(e.blob) + " →", () => openBlob(e), chosen === e, "fs-extent");
    b.title = e.blob + " · " + exact(e.stored) + " stored bytes including record headers";
    const offset = make("span", exact(e.offset));
    offset.title = "File offset in bytes";
    return [offset, bytes(e.length), exact(e.payload), b];
  }));
  const scroller = make("div", null, "scroll fs-extents");
  scroller.append(list);
  mapping.append(scroller, pager(extentPages, detail.next, pages => openInode(i.inode, pages, resolved)));
  scroller.scrollTop = top;
}

function openInode(inode, pages = [], name = "") {
  const fence = listing.fence;
  if (!name) {
    parent.hidden = true;
    path.value = "";
  }
  clearDetail();
  drawIndex();
  run(async signal => {
    const data = await inspect(nm, { shard, inode, fence, view: directory ? "directory" : "inode", after: pages.at(-1) ?? "0" }, signal);
    detail = data;
    resolved = name;
    extentPages = pages;
    at = Date.now();
    drawIndex();
    drawDetail();
  });
}

function showFolder() {
  const { items: [i], entries, resume } = detail;
  const { name, pages } = location;
  const heading = title("02", name || "Directory " + i.id, make("small", "Directory · inode " + i.inode));
  const filter = make("input");
  filter.type = "search";
  filter.placeholder = "Filter this page";
  filter.setAttribute("aria-label", filter.placeholder);
  const count = make("small");
  const toolbar = make("div", null, "fs-controls");
  toolbar.append(filter, count, pager(pages, resume, next => navigate({ ...location, pages: next })));
  const rows = make("div", null, "scroll fs-entries");
  function render() {
    const data = [];
    for (const entry of entries) {
      const raw = component(entry.name), label = raw ?? "0x" + entry.name;
      if (!label.toLowerCase().includes(filter.value.toLowerCase())) continue;
      const nameButton = button(label + (entry.directory ? "/" : ""), () => {
        const childPath = name && raw ? (name === "/" ? "" : name) + "/" + raw : "";
        navigate({ ...entry, name: childPath, previous: location });
      }, undefined, entry.directory ? "fs-dir" : "fs-file");
      nameButton.title = raw ?? "Raw filename bytes in hexadecimal";
      const owner = nodes.filter(n => n.shards.includes(entry.shard));
      const size = entry.directory ? "—" : entry.size == null ? "On open" : bytes(entry.size);
      data.push([nameButton, size, entry.modified ? date(entry.modified) : "—", entry.name_shard, entry.inode,
        entry.shard, owner.length === 1 ? owner[0].id : "—"]);
    }
    count.textContent = data.length + (data.length === 1 ? " entry" : " entries");
    rows.replaceChildren(data.length ? table(["Name", "Size", "Modified", "Name shard", "Inode", "Home shard", "NM"], data) :
      make("p", !entries.length && !pages.length && !resume ? "Empty directory" : "No matching entries on this page.", "muted"));
  }
  filter.oninput = render;
  render();
  index.hidden = mapping.hidden = true;
  folder.hidden = false;
  folder.replaceChildren(heading, facts(["Shard count", i.width], ["First shard", i.first_shard], ["Created", date(i.created)]),
    toolbar, rows, make("small", "Entries follow shard and hash order. Open a name to inspect its inode on the home shard.", "muted"));
}

// Navigating a named entry follows the exact inode from List, even if
// that name has since been reused. A new path search resolves names afresh.
async function load(target, signal) {
  if (!target.owner) {
    const candidates = nodes.filter(n => n.shards.includes(target.shard));
    if (candidates.length !== 1) throw Error("Missing or overlapping shard owner. Refresh monitoring.");
    target.owner = candidates[0].id;
  }
  nm = resolveOwner(nodes, target);
  shard = target.shard;
  directory = target.directory;
  search.value = filter = "";
  drawNodes();
  drawShards(Math.floor(nm.shards.indexOf(shard) / 24));
  const { name = "", pages = [], inode, fence = "0" } = target;
  const data = await inspect(nm, { shard, inode, fence, view: directory ? "children" : "inode", ...pages.at(-1) }, signal);
  if (data.items?.[0]?.inode !== inode) throw Error("Unexpected inode returned by NM.");
  if (!directory) listing = await inspect(nm, { shard, fence: data.fence, view: "files" }, signal);
  detail = data;
  at = Date.now();
  resolved = path.value = name;
  location = { inode, shard, owner: nm.id, directory, fence: data.fence, name, pages, previous: target.previous };
  const up = folderParent(name);
  parent.hidden = !target.previous && !up;
  parent.onclick = () => target.previous ? navigate(target.previous) : find(up);
  if (directory) showFolder();
  else {
    drawIndex();
    drawDetail();
  }
}

function navigate(target) {
  clearIndex();
  run(signal => load(target, signal));
}

function find(value = path.value) {
  const trailing = value.length > 1 && value.endsWith("/") && !value.endsWith("//");
  const name = trailing ? value.slice(0, -1) : value;
  if (!name.startsWith("/") || new TextEncoder().encode(name).length > 4096)
    return status("Enter an absolute path of up to 4096 bytes.", true);
  const source = nm && available(nm) ? nm : nodes.find(available);
  if (!source) return status("No current NM with --inspect=on. Check monitoring.", true);
  clearIndex();
  path.value = name;
  run(async signal => {
    const hit = await inspect(source, { view: "path", path: name }, signal);
    if (trailing && !hit.directory) throw Error("The selected path is a file. Remove the trailing slash.");
    await load({ ...hit, name }, signal);
  });
}

by("fs-root").onclick = () => find("/");

function openBlob(e) {
  chosen = e;
  drawDetail();
  blob.hidden = false;
  const params = lookup("id", e.blob, "", e.payload);
  blob.replaceChildren(title("04", "Data Blob", link("Open Blob inspector ↗", "/blobs?" + params)),
    make("code", e.blob), facts(["Payload offset", exact(e.payload)], ["Record start", exact(e.start)], ["Stored", bytes(e.stored), exact(e.stored) + " B"]));
  run(async signal => {
    const b = await fetchJson("/api/v1/blobs/inspect?" + params, signal);
    if (b.id !== e.blob || String(b.namespace_id) !== nm.scope.fs_namespace || b.cluster !== nm.scope.fs_cluster)
      throw Error("Blob identity mismatch. Check the selected cluster and namespace.");
    const g = b.groups.find(group => BigInt(group.start) <= BigInt(e.payload) &&
      BigInt(group.start) + BigInt(group.length) > BigInt(e.payload));
    const layout = b.layout === "replica" ? b.copies + (Number(b.copies) === 1 ? " replica" : " replicas") : b.layout.toUpperCase() + " " + b.data + "+" + b.parity;
    blob.append(facts(["Logical", bytes(b.logical)], ["Protection", layout], ["Group", g ? "#" + g.index : "—"]));
    if (!g || g.state === "hole" || b.deleted) throw Error("Mapping changed or unavailable. Repeat the inode lookup.");
    const copies = make("div", null, "fs-copies");
    for (const u of g.units) {
      const d = binding(b, u), healthy = d?.live && u.eligible && !u.isolated;
      const line = make("div");
      line.append(make("span", "● ", healthy ? "ok" : "warn"), make("strong", "Slot " + u.slot),
        make("span", d?.rpc || d?.rdma || "Unknown CS"),
        link("Disk " + short(u.disk), "/?page=topology&view=disks&key=" + encodeURIComponent(u.disk)),
        make("small", u.isolated ? "Isolated" : !u.eligible ? "Excluded" : !d?.live ? "Unconfirmed" : "Eligible", healthy ? "ok" : "warn"));
      line.title = "Chunk " + u.chunk + " · UID " + u.uid + " · Disk " + u.disk;
      copies.append(line);
    }
    blob.append(copies);
  });
}

by("find-file").onsubmit = event => { event.preventDefault(); find(); };
search.oninput = () => { filter = search.value.trim(); drawNodes(); };

export function openShard(id, owner) {
  const current = nodes.find(n => n.id === owner && n.shards.includes(id) && available(n));
  if (!current) {
    selectNode(null);
    status("Shard unavailable. Refresh monitoring and check --inspect=on on the owner.", true);
    return;
  }
  search.value = filter = "";
  selectNode(current);
  browse(id, false);
}

export function inspector(scope, rows) {
  by("inspector").hidden = !rows.length;
  const off = !rows.some(enabled);
  by("find-file").hidden = by("inspector").querySelector(".fs-panes").hidden = off;
  const snapshot = rows.map(n => ({ ...n, shards: shardIds(n) }))
    .sort((a, b) => a.id.localeCompare(b.id, "en", { numeric: true }));
  const current = JSON.stringify(snapshot.map(n => [n.id, n.host, n.shards, enabled(n), available(n)]));
  if (key === scope && signature === current) {
    const list = by("nm-list");
    const top = list.scrollTop;
    nodes.forEach((n, i) => n.values = snapshot[i].values);
    if (!list.contains(document.activeElement)) {
      drawNodes();
      list.scrollTop = top;
    }
    return;
  }
  const changed = key === scope && nm && shard != null;
  key = scope;
  signature = current;
  nodes = snapshot;
  search.value = filter = "";
  selectNode(nodes.find(available) ?? nodes[0]);
  if (changed) status("NM assignments changed. Repeat the lookup.", true);
}
