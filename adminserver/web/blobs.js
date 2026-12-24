import { by, clock, number, size, ratio, make, link, table, shell, showSummary } from "./shell.mjs";
import { binding, footprint, lookup, probeState, verifyCommands } from "./blob_view.mjs";

let current, selected, request = 0, historyOffsets = [];
const short = id => by("expand").checked || id.length < 16 ? id : id.slice(0, 6) + "…" + id.slice(-7);
const dataSize = v => v == null ? "—" : size(Number(v));
const exact = v => BigInt(v).toLocaleString("en-US") + " B";
const multiple = (n, d) => Number(d) > 0 && n != null ? number(Number(n) / Number(d), 2) + "×" : "—";
const time = us => !us || us === "0" ? "—" : new Date(Number(us) / 1000).toLocaleString("en-GB");
const pair = (title, value, tag = "b") => {
  const cell = make("span", title + " ");
  cell.append(make(tag, value));
  return cell;
};
function facts(id, entries) {
  by(id).replaceChildren(...entries.map(([title, value, tip]) => {
    const cell = pair(title, value, "strong");
    if (tip) cell.title = tip;
    return cell;
  }));
}

function footprintBars(b) {
  const { mapped, span, rounded, whole } = footprint(b);
  by("coverage").textContent = !b.groups.length ? "No mapping" : whole ? "All Groups" : "This page";
  const root = by("footprint");
  root.replaceChildren();
  if (!b.groups.length) {
    by("projection").textContent = b.deleted ? "Logical deletion can precede disk reclamation." :
      "No readable Groups at this offset. Check the first valid byte and EOF.";
    return;
  }
  for (const [label, bytes] of [["Mapped", mapped], ["With protection", span], ["Rounded est.", rounded]]) {
    const row = make("div", null, "scale");
    const meter = make("meter");
    meter.max = Number(rounded ?? span ?? mapped) || 1;
    meter.value = Number(bytes);
    meter.setAttribute("aria-label", label);
    row.append(make("span", label), meter, make("span", dataSize(bytes)));
    if (bytes !== null) row.title = exact(bytes);
    root.append(row);
  }
  by("projection").textContent = span === null ? "Active tail included. Sealed storage spans are incomplete." :
    rounded === null ? "Includes sealed unit spans. Rounding requires all Groups and fresh allocation samples." :
    multiple(rounded, mapped) + " mapped bytes with SPDK rounding and seal pages. Trims, holes and repairs may change actual use.";
}

function commands(blob, g, u, observation) {
  const [logical, physical] = verifyCommands(blob, g, u, observation);
  by("commands").hidden = !logical;
  for (const [id, cmd] of [["logical-check", logical], ["unit-check", physical]]) {
    const row = by(id);
    row.replaceChildren();
    if (!cmd) continue;
    const button = make("button", "Copy");
    button.onclick = () => copy(cmd);
    row.append(make("code", cmd), button);
  }
  by("verify-note").textContent = physical ?
    "Check up to the first 4 KiB of slot " + u.slot + " on this disk. Compare the reported UID with " + u.uid + "." :
    "Select Check on a sealed slot to prepare a physical verification command.";
}

let checking = false;
async function probe(g, u) {
  if (checking) return;
  checking = true;
  const blob = current;
  const output = by("probe");
  commands(blob);
  output.hidden = false;
  output.textContent = "Checking one Chunk on its CS…";
  const params = new URLSearchParams({ id: blob.id, offset: g.start, stamp: blob.stamp, group: g.id,
    binding: g.binding, slot: u.slot });
  try {
    const r = await fetch("/api/v1/blobs/inspect?" + params, { cache: "no-store", signal: AbortSignal.timeout(4000) });
    if (!r.ok) throw Error((await r.text()).slice(0, 240) || "No CS observation");
    const doc = await r.json();
    if (blob !== current || g !== selected) return;
    const p = doc.probe;
    const [label, cls] = probeState(g, u, p);
    commands(blob, g, u, p);
    blob.observations ??= [];
    blob.observations = blob.observations.filter(row => row.group !== p.group || row.slot !== p.slot);
    blob.observations.push({ ...p, received: doc.received, source: doc.source });
    output.replaceChildren(make("strong", "Slot " + u.slot + " · " + label, cls));
    if (p.result === "matched") {
      output.append(pair("CS", p.phase + " / " + p.health), pair("Readable", exact(p.readable_end)),
        pair("Seal rev.", p.seal_revision), pair("Journal SN", p.journal_sn), pair("Damage ranges", p.damage_ranges),
        pair("Flags", p.recovery_flags));
    }
    output.append(make("small", clock(doc.received) + " · " + number(Number(p.elapsed_us) / 1000, 2) + " ms"));
  } catch (err) {
    if (blob === current && g === selected) output.replaceChildren(make("span", err.message, "warn"));
  } finally {
    checking = false;
    for (const button of document.querySelectorAll(".probe-button")) button.disabled = false;
  }
}

function showGroup(g) {
  const b = current;
  // Changing how IDs are displayed keeps the same observation. A new
  // mapping snapshot or another Group invalidates the selection.
  if (!g || g !== selected) {
    by("probe").hidden = true;
    commands(b);
  }
  selected = g;
  for (const el of by("map").children) el.setAttribute("aria-pressed", String(el.dataset.id === g?.id));
  by("group-key").textContent = g ? "#" + g.index : "";
  by("eligibility").textContent = g ? g.units.filter(u => u.eligible).length + " / " + g.units.length + " eligible in MS" : "";
  for (const id of ["selected", "units", "unit-notes"]) by(id).replaceChildren();
  if (!g) return;
  by("selected").append(pair("Group", g.id), pair("State", g.state), pair("Offset", exact(g.start)),
    pair("Capacity", dataSize(g.capacity)), pair("Placement", g.placement), pair("Binding", g.binding),
    pair("Seal rev.", g.seal_revision), pair("Discarded", dataSize(g.discarded_bytes)), pair("Tail cut", dataSize(g.tail_cut_bytes)),
    pair("Eligible clusters", g.eligible_clusters), pair("MS plan / replica", g.planned_clusters));
  if (g.state === "hole") {
    by("eligibility").textContent = "Discarded range";
    by("unit-notes").textContent = "No live replicas. The previous group is reclaimed asynchronously.";
    return;
  }
  const rows = g.units.map(u => {
    const d = binding(b, u), s = d?.sample;
    const disk = "/?page=topology&view=disks&key=" + encodeURIComponent(u.disk);
    const node = make("div", d?.rpc || d?.rdma || "No matching route", d?.live ? "" : "warn");
    node.append(make("small", short(u.node)));
    node.title = u.node;
    const address = make("div");
    address.append(d ? link(short(u.disk), disk) : short(u.disk));
    address.title = u.disk;
    if (d) address.append(make("small", (d.live ? "Live" : "Expired") + " · " + d.policy, d.live ? "ok" : "warn"));
    const status = u.isolated ? "Isolated" : u.eligible ? "Eligible" : "Excluded";
    const state = make("div", status, u.eligible && !u.isolated ? "ok" : "warn");
    const flags = [u.incident && "Task " + u.incident, u.damage_ranges && u.damage_ranges + " damage ranges",
      u.spare_disk && "Spare " + short(u.spare_disk)].filter(Boolean);
    if (flags.length) state.append(make("small", flags.join(" · "), "warn"));
    const ids = make("div", short(u.chunk));
    ids.append(make("small", short(u.uid)));
    ids.title = u.chunk + " / " + u.uid;
    const fill = make("div", s?.usable_bytes ? ratio(s.used_bytes, s.usable_bytes) : "—");
    if (s?.used_bytes != null) fill.append(make("small", dataSize(s.used_bytes) + " used"));
    if (s?.sample_ms) fill.title = "Disk sample " + new Date(s.sample_ms).toLocaleString("en-GB");
    const actions = make("div", null, "actions");
    if (u.uid !== "0") {
      const check = make("button", "Check", "probe-button");
      check.setAttribute("aria-label", "Check slot " + u.slot + " at CS");
      check.title = "Read Chunk metadata and compare its UID. No payload read.";
      check.disabled = checking;
      check.onclick = () => {
        if (checking) return;
        for (const button of document.querySelectorAll(".probe-button")) button.disabled = true;
        probe(g, u);
      };
      actions.append(check);
    }
    if (d) actions.append(link("Logs ↗", disk + "&tab=logs"));
    return [u.slot + " · " + u.role, node, address, ids, state, dataSize(u.sealed_end ?? u.readable_end), fill,
      s?.reclaim_pending == null ? "—" : number(s.reclaim_pending) + " / " + dataSize(s.reclaim_bytes),
      actions];
  });
  by("units").append(table(["Slot", "CS endpoint / Node", "Disk / Lease", "Chunk / UID", "MS read policy",
    g.state === "sealed" ? "Sealed" : "Observed", "Disk fill", "Pending on disk", "Inspect"], rows));
  by("unit-notes").append(make("span", "Check reads one CS metadata record. It does not verify payload CRC."),
    make("span", "Disk queues show all deleted Chunks and their logical bytes."));
}

function groups(b) {
  const list = b.groups;
  by("map").replaceChildren(...list.map(g => {
    const warning = g.units.some(u => !u.eligible || !binding(b, u)?.live);
    const button = make("button", "#" + g.index, warning ? "segment warn" : "segment");
    button.append(make("span", dataSize(g.length)));
    button.title = g.state + " · " + exact(g.start) + " – " + exact(BigInt(g.start) + BigInt(g.length));
    button.dataset.id = g.id;
    button.onclick = () => showGroup(g);
    return button;
  }));
  by("range").textContent = list.length + " shown";
  by("axis").replaceChildren();
  if (list.length) by("axis").append(make("span", exact(list[0].start)),
    make("span", exact(BigInt(list.at(-1).start) + BigInt(list.at(-1).length))));
  by("first").disabled = !historyOffsets.length && !Number(by("offset").value);
  by("prev").disabled = !historyOffsets.length;
  by("next").disabled = b.next === "0";
  showGroup(list[0]);
}

function details(b) {
  by("mslogs").href = "/?page=ms&tab=logs&key=" + encodeURIComponent(b.source);
  const fields = [["Source MS", b.source], ["Writer / Epoch", b.writer + " / " + b.epoch],
    ["Lease expires", time(b.lease_end_us)], ["Active / Prepared", [b.active, b.prepared].map(n => n === "0" ? "—" : n).join(" / ")],
    ["Sealed / Published", exact(b.sealed) + " / " + exact(b.published)],
    ["Grants / Staged", b.grants + " / " + b.staged], ["Staged end", exact(b.staged_end)]];
  by("catalog").replaceChildren(...fields.flatMap(([k, v]) => [make("dt", k), make("dd", v)]));
  by("alias-count").textContent = "Names · " + b.names.length + " of " + b.links;
  by("aliases").replaceChildren(...b.names.map(n => {
    const li = make("li", n.name);
    li.title = n.hex;
    return li;
  }));

  const count = b.retired.length + b.work.length;
  by("work-label").textContent = count + " shown" + (b.next_work ? " · more available" : "");
  by("work-pages").hidden = !workFrom && !b.next_work;
  by("work-reset").disabled = !workFrom;
  by("work-next").disabled = !b.next_work;
  const stages = [
    ["Namespace links", b.deleted ? "Unlinked" : b.links + " live", false],
    ["Prefix retirement", b.reclaim_end === "18446744073709551615" ? "Full removal" :
      b.reclaim_end === "0" ? "None" : "Before " + exact(b.reclaim_end), b.reclaim_end !== "0"],
    ["Detached mappings", b.detached ? "Pending" : "None", b.detached],
    ["Retired Groups shown", b.retired.join(", ") || "—", b.retired.length > 0],
    ["Work shown", b.work.length + " tickets · " + b.work.filter(t => t.failures).length + " with failures",
      b.work.some(t => t.failures)],
    ["Removal lease ends", time(b.removal_lease_us), false]
  ];
  by("queue").replaceChildren(...stages.map(([title, value, warn]) => {
    const row = make("div", title, "stage");
    row.append(make("small", value, warn ? "warn" : ""));
    return row;
  }));
  by("tickets").hidden = !b.work.length;
  by("ticket-count").textContent = "Inspect " + b.work.length + " tickets";
  by("work").replaceChildren(table(["Ticket", "Kind", "Group / Slot", "State", "Failures", "Last result",
    "Disk", "Chunk / UID", "Failed since", "Due or expiry"], b.work.map(t => {
    const disk = t.disk ? link(short(t.disk), "/?page=topology&view=disks&key=" + encodeURIComponent(t.disk)) : "—";
    if (t.disk) disk.title = t.disk;
    return [t.id, t.kind, t.group + " / " + t.slot, t.state, t.failures, t.result, disk,
      t.chunk + " / " + t.uid, time(t.failed_since_us), time(t.due_us)];
  })));
}

function render(b) {
  by("snapshot").textContent = "MS snapshot · " + clock(b.received) + " · map v" + b.map_version;
  by("scope").textContent = b.namespace + " · ns " + b.namespace_id + (b.namespace_deleted ? " (deleted)" : "");
  by("name").textContent = b.names[0]?.name ?? "No remaining name";
  by("identity").textContent = b.id;
  by("state").textContent = b.deleted ? "DELETED" : b.recovering ? "RECOVERING" : b.pending ? "PENDING" : "LIVE";
  by("state").className = "tag " + (b.deleted || b.recovering || b.pending ? "warn" : "ok");
  const layout = b.layout === "replica" ? b.copies + "× replica" : b.layout.toUpperCase() + " " + b.data + "+" + b.parity;
  facts("facts", [["Logical", dataSize(b.logical), exact(b.logical)], ["Capacity", dataSize(b.capacity), exact(b.capacity)],
    ["Protection", layout, b.stripe ? "Stripe " + dataSize(b.stripe) : ""],
    ["Layout estimate", dataSize(b.layout_bytes), "SDK estimate before per-Chunk rounding"],
    ["First valid byte", exact(b.first)], ["Visible EOF", dataSize(b.eof), exact(b.eof)], ["Writer", b.writer]]);
  footprintBars(b);
  groups(b);
  details(b);
}

let summaries = 0;
async function cluster() {
  const seq = ++summaries;
  try {
    const r = await fetch("/api/v1/cluster?view=summary", { cache: "no-store", signal: AbortSignal.timeout(6000) });
    if (!r.ok) throw Error();
    const view = await r.json();
    if (seq !== summaries) return;
    showSummary(view);
    const cs = view.roles.cs;
    by("sample").textContent = number(cs.accounted) + " / " + number(cs.registered) + " disks · directory " + clock(view.catalog.at);
    if (!cs.accounted || !view.live) {
      by("totals").textContent = "No comparable samples available.";
      return;
    }
    facts("totals", [["Live Chunk bytes", size(cs.logical_bytes)], ["Allocated", size(cs.allocated_bytes)],
      ["Allocated / Live", multiple(cs.allocated_bytes, cs.logical_bytes)], ["Pending Chunks", number(cs.reclaim_pending)],
      ["Pending logical", size(cs.reclaim_bytes)]]);
  } catch {
    if (seq !== summaries) return;
    by("summary").replaceChildren();
    by("sample").textContent = "";
    by("totals").textContent = "Cluster summary unavailable.";
  }
}

function mode() {
  const name = by("mode").value === "name";
  by("scope-options").hidden = !name;
  by("prompt").textContent = name ? "Exact Blob name" : "Blob ID";
  by("query").placeholder = name ? "Name in this namespace" : "32 hexadecimal characters";
}

let position = "", workFrom = "";
async function inspect(offset, stack, cursor) {
  const seq = ++request;
  const pinned = stack && current;
  current = null;
  by("result").hidden = true;
  by("empty").hidden = true;
  by("notice").hidden = true;
  by("share").disabled = by("save").disabled = true;
  by("snapshot").textContent = "Reading catalog…";
  by("lookup").setAttribute("aria-busy", "true");
  try {
    const args = pinned ? lookup("id", pinned.id, "", offset) :
      lookup(by("mode").value, by("query").value, by("ns").value, offset);
    if (pinned) args.set("stamp", pinned.stamp);
    if (cursor) args.set("work_from", cursor);
    const r = await fetch("/api/v1/blobs/inspect?" + args, { cache: "no-store", signal: AbortSignal.timeout(6000) });
    if (!r.ok) throw Error((await r.text()).slice(0, 240) || "Lookup failed");
    const b = await r.json();
    if (seq !== request) return;
    current = b;
    position = offset;
    workFrom = cursor || "";
    historyOffsets = stack || [];
    // A removed name could be re-used before the next click. Follow the ID from here on.
    by("mode").value = "id";
    mode();
    by("query").value = b.id;
    by("offset").value = offset;
    history.replaceState(null, "", "/blobs?" + lookup("id", b.id, "", offset));
    render(b);
    by("result").hidden = false;
    if (cursor !== undefined) by("queue").scrollIntoView({ block: "center" });
    by("share").disabled = by("save").disabled = false;
  } catch (err) {
    if (seq !== request) return;
    current = null;
    by("notice").textContent = err.message;
    by("notice").hidden = false;
    by("snapshot").textContent = "Lookup failed";
    by("empty").hidden = false;
    history.replaceState(null, "", "/blobs");
  } finally {
    if (seq === request) by("lookup").removeAttribute("aria-busy");
  }
}

async function copy(text) {
  try {
    await navigator.clipboard.writeText(text);
    by("feedback").textContent = "Copied";
  } catch { by("feedback").textContent = "Clipboard unavailable. Select the ID or URL to copy."; }
  setTimeout(() => { by("feedback").textContent = ""; }, 3500);
}

shell("blobs");
by("mode").onchange = () => { mode(); by("query").select(); };
by("lookup").onsubmit = e => { e.preventDefault(); cluster(); inspect(by("offset").value); };
by("first").onclick = () => inspect("", []);
by("prev").onclick = () => inspect(historyOffsets.at(-1), historyOffsets.slice(0, -1));
by("next").onclick = () => inspect(current.next, [...historyOffsets, position]);
by("work-reset").onclick = () => inspect(position, historyOffsets, "");
by("work-next").onclick = () => inspect(position, historyOffsets, current.next_work);
by("expand").onchange = () => { showGroup(selected); details(current); };
by("refresh").onclick = () => {
  cluster();
  if (by("query").value) inspect("");
};
by("copy").onclick = () => copy(current.id);
by("share").onclick = () => {
  // Share the selected Group even when it was the last tile on a page.
  const args = lookup("id", current.id, "", selected?.start ?? position);
  copy(location.origin + "/blobs?" + args);
};
by("save").onclick = () => {
  const url = URL.createObjectURL(new Blob([JSON.stringify(current, null, 2)], { type: "application/json" }));
  const a = link("", url);
  a.download = "blob-" + current.id + "-" + (position || "0") + ".json";
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 3000);
};
document.addEventListener("keydown", e => {
  if (e.key === "/" && !e.target.matches("input, select, textarea") && !e.ctrlKey && !e.metaKey && !e.altKey) {
    e.preventDefault();
    by("query").select();
  }
});
const params = new URLSearchParams(location.search);
cluster();
if (params.has("id") || params.has("name")) {
  by("mode").value = params.has("name") ? "name" : "id";
  mode();
  by("ns").value = params.get("namespace_id") ?? "1";
  by("query").value = params.get(by("mode").value);
  inspect(params.get("offset") ?? "");
}
