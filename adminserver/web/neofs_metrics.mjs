const prefix = "kytestore_neofs_";

// Keep opaque 64-bit IDs as strings. Two namespaces with the same number in
// different clusters must never share a total, even during target replacement.
export function parseSpace(samples) {
  const endpoints = new Map();
  const rows = new Map();
  for (const { metric: m, value } of samples) {
    const n = Number(value[1]);
    if (!m.instance || !Number.isFinite(n) || n < 0) continue;
    if (m.__name__ === "up") {
      endpoints.set(m.instance, n === 1);
      continue;
    }
    const ids = [m.cluster_id, m.namespace_id, m.filesystem_id, m.nm_id];
    if (!ids.every(id => /^\d{1,20}$/.test(id)) || !m.__name__?.startsWith(prefix)) continue;
    const key = [...ids, m.instance].join("/");
    if (!rows.has(key)) {
      rows.set(key, { key: ids.slice(0, 3).join("/"), host: m.instance, id: m.nm_id, blocks: [],
        scope: { fs_cluster: m.cluster_id, fs_namespace: m.namespace_id, filesystem: m.filesystem_id },
        values: Object.create(null) });
    }
    const row = rows.get(key);
    const field = m.__name__.slice(prefix.length);
    if (field === "shard_assignment") row.blocks.push({ ids: m.shard_ids, count: n });
    else row.values[field] = n;
  }
  const groups = new Map();
  for (const row of rows.values()) {
    if (!endpoints.get(row.host) || !row.values.shard_count) continue;
    const list = groups.get(row.key) ?? [];
    list.push(row);
    groups.set(row.key, list);
  }
  return { endpoints, groups };
}

export function freshSample(v) {
  return v.sampled_shards === v.assigned_shards && v.report_interval_ms > 0 &&
    v.local_sample_age_ms < 3 * v.report_interval_ms;
}

// Only observed assignments count. A complete report can outlive a failed
// scrape. Missing and overlapping IDs can also cancel in the sum of counts.
function coverage(rows) {
  const total = rows[0]?.values.shard_count ?? 0;
  const events = new Map();
  let valid = Number.isInteger(total) && total > 0 && total <= 65535;
  const zero = [];
  const change = (id, delta) => events.set(id, (events.get(id) ?? 0) + delta);
  change(0, 0);
  change(total, 0);
  for (const row of rows) {
    let assigned = 0;
    for (const block of row.blocks) {
      let count = 0;
      for (const range of (block.ids ?? "").split(",")) {
        const [start, end = start] = range.split("-").map(Number);
        if (!/^\d{1,5}(-\d{1,5})?$/.test(range) || end < start || end >= total) {
          valid = false;
          continue;
        }
        if (start === 0) zero.push(row);
        count += end - start + 1;
        change(start, 1);
        change(end + 1, -1);
      }
      if (count !== block.count) valid = false;
      assigned += count;
    }
    if (row.values.shard_count !== total || row.values.assigned_shards !== assigned) valid = false;
  }
  let last = 0, owners = 0, missing = 0, overlap = 0;
  for (const [at, delta] of [...events].sort(([a], [b]) => a - b)) {
    if (owners === 0) missing += at - last;
    if (owners > 1) overlap += at - last;
    owners += delta;
    last = at;
  }
  return { total, valid, missing, overlap, zero };
}

export function spaceView(rows, shard = "") {
  const observed = coverage(rows);
  const owners = rows.filter(p => p.values.space_fence > 0);
  // Scrapes are asynchronous. Never add two shard-zero reports or silently
  // switch to another filesystem if the selected one disappears.
  const ambiguous = owners.length > 1 || observed.zero.length > 1;
  const owner = !ambiguous && owners[0] === observed.zero[0] ? owners[0] : undefined;
  const u = owner?.values ?? {};
  const complete = u.space_complete === 1 && u.space_reported_shards === u.shard_count && u.space_stale_shards === 0;
  const warning = ambiguous ? "Multiple shard 0 owners observed" : !owners.length ? "Waiting for shard 0"
    : !observed.valid ? "Invalid shard assignments"
    : observed.missing || observed.overlap || !owner ? "Check shard assignments"
    : rows.some(p => p.values.nm_topology_current !== 1) ? "Topology unavailable"
    : rows.some(p => !freshSample(p.values)) ? "Incomplete local samples"
    : !complete ? "Incomplete reports" : "";
  const ready = !warning;
  const state = warning || (u.capacity_bytes && u.user_bytes > u.capacity_bytes ? "Above soft limit" : "Current");
  const visible = rows.filter(row => !shard || (/^\d{1,5}$/.test(shard) && row.blocks.some(block =>
    block.ids?.split(",").some(chunk => {
      if (!/^\d{1,5}(-\d{1,5})?$/.test(chunk)) return false;
      const [start, end = start] = chunk.split("-").map(Number);
      return start <= +shard && +shard <= end && end < row.values.shard_count;
    }))));
  visible.sort((a, b) => a.host.localeCompare(b.host, "en", { numeric: true }));
  // Preserve coverage and the formatted limit for diagnosis. Never show a
  // partial or stale sample as the current size of the entire filesystem.
  const { capacity_bytes, shard_count, space_reported_shards, space_stale_shards, space_oldest_report_ms } = u;
  const usage = ready ? u : { capacity_bytes, shard_count, space_reported_shards, space_stale_shards, space_oldest_report_ms };
  return { owner, state, ready, u: usage, visible, observed };
}
