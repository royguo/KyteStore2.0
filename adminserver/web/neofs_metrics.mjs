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

export function spaceView(rows, shard = "") {
  const owners = rows.filter(p => p.values.space_fence > 0);
  // Scrapes are asynchronous. Never add two shard-zero reports or silently
  // switch to another filesystem if the selected one disappears.
  const owner = owners.length === 1 ? owners[0] : undefined;
  const u = owner?.values ?? {};
  const ready = u.space_complete === 1 && u.space_reported_shards === u.shard_count && u.space_stale_shards === 0;
  const state = owners.length > 1 ? "Multiple shard 0 owners observed" : !owner ? "Waiting for shard 0"
    : !ready ? "Incomplete reports" : u.capacity_bytes && u.user_bytes > u.capacity_bytes ? "Above soft limit" : "Current";
  const visible = rows.filter(row => !shard || (/^\d{1,5}$/.test(shard) && row.blocks.some(block =>
    block.ids?.split(",").some(chunk => {
      if (!/^\d{1,5}(-\d{1,5})?$/.test(chunk)) return false;
      const [start, end = start] = chunk.split("-").map(Number);
      return start <= +shard && +shard <= end && end < row.values.shard_count;
    }))));
  visible.sort((a, b) => a.host.localeCompare(b.host, "en", { numeric: true }));
  return { owner, state, ready, u, visible };
}
