// Never coerce identifiers or filesystem offsets through JS Number.
export function identity(node) {
  const [cluster, ns, filesystem] = node.key.split("/");
  return { cluster, ns, filesystem, nm: node.id, target: node.host };
}

export function shardIds(node) {
  const result = new Set(), total = node.values.shard_count;
  if (!Number.isInteger(total) || total < 1 || total > 65535) return [];
  for (const block of node.blocks) {
    const before = result.size;
    for (const group of (block.ids ?? "").split(",")) {
      if (!/^\d{1,5}(-\d{1,5})?$/.test(group)) return [];
      const [start, end = start] = group.split("-").map(Number);
      if (end < start || end >= total) return [];
      for (let i = start; i <= end; i++) {
        if (result.has(i)) return [];
        result.add(i);
      }
    }
    if (result.size - before !== block.count) return [];
  }
  return [...result].sort((a, b) => a - b).map(String);
}

export function resolveOwner(nodes, item) {
  const owners = nodes.filter(n => n.id === item.owner && n.values.nm_inspection_enabled === 1 && n.values.nm_topology_current === 1);
  if (owners.length !== 1 || !owners[0].shards.includes(item.shard))
    throw Error("Owner changed or unavailable. Refresh monitoring and repeat the lookup.");
  return owners[0];
}

// The first run may overlap a cursor after concurrent coalescing. A
// continuation describes the next run, not the end of the last payload.
export function ranges(page, after) {
  const file = page.items[0];
  if (file.inline_bytes !== "0") return [];
  let cursor = BigInt(after);
  const result = [];
  const hole = end => {
    if (cursor < end) result.push({ offset: String(cursor), length: String(end - cursor), hole: true });
  };
  for (const e of page.extents) {
    hole(BigInt(e.offset));
    result.push(e);
    cursor = BigInt(e.offset) + BigInt(e.length);
  }
  hole(BigInt(page.next === "0" ? file.size : page.next));
  return result;
}

// Directory components are byte strings. Preserve valid UTF-8 and keep
// non-text names distinguishable without inventing a path for them.
export function component(hex) {
  if (!/^(?:[0-9a-f]{2}){1,255}$/.test(hex)) throw Error("Invalid filename returned by NM.");
  const data = Uint8Array.from(hex.match(/../g), byte => parseInt(byte, 16));
  try {
    const value = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(data);
    if (!/[\x00-\x1f\x7f/]/.test(value) && value !== "." && value !== "..") return value;
  } catch { /* Show the exact bytes below. */ }
  return null;
}

export function folderParent(path) {
  return !path || path === "/" ? "" : path.slice(0, path.lastIndexOf("/")) || "/";
}
