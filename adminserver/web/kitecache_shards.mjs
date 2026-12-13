// Placement gauges describe configured IDs even after the SDK has stopped. Only the
// active_writer sample from the same process can turn an assignment into a live grant.
const validCount = (n) => Number.isInteger(n) && n > 0 && n <= 65535;

export function assignment(p) {
  if (!validCount(p.shard_count) || !validCount(p.assigned_shards) || p.assigned_shards > p.shard_count ||
      ![0, 1].includes(p.active_writer) || ![0, 1].includes(p.follower) || (p.active_writer && p.follower)) return null;
  const ranges = [];
  let total = 0;
  for (const { ids, count } of p.blocks ?? []) {
    let size = 0;
    for (const part of (ids ?? "").split(",")) {
      if (!/^\d{1,5}(-\d{1,5})?$/.test(part)) return null;
      const [first, last = first] = part.split("-").map(Number);
      if (last < first || last >= p.shard_count) return null;
      ranges.push({ first, last });
      size += last - first + 1;
    }
    if (size !== count) return null;
    total += size;
  }
  if (total !== p.assigned_shards) return null;
  ranges.sort((a, b) => a.first - b.first);
  if (ranges[0].first !== Number(p.shard) || ranges.some((r, i) => i && r.first <= ranges[i - 1].last)) return null;
  return ranges;
}

export function rangeLabel({ first, last }) {
  return first === last ? String(first) : first + "–" + last;
}

// Build rows only at assignment boundaries. A 65,535-shard writer with the same
// followers throughout its range occupies one row. Counts always refer to IDs.
function partition(group, now, previous) {
  const { namespace, count, buckets, members, incomplete } = group;
  const events = new Map([[0, 0], [count, 0]]);
  for (const p of members) {
    for (const { first, last } of p.ranges ?? []) {
      // Followers and inactive writers split rows without changing the number of live writers.
      events.set(first, (events.get(first) ?? 0) + p.active_writer);
      events.set(last + 1, (events.get(last + 1) ?? 0) - p.active_writer);
    }
  }
  const ids = [...events.keys()].sort((a, b) => a - b);
  let writers = 0;
  const rows = [];
  // Bucket i maps to i % count. Remainder buckets belong to the lowest IDs.
  const before = (id) => Math.floor(buckets / count) * id + Math.min(id, buckets % count);
  for (let i = 0; i + 1 < ids.length; i++) {
    const first = ids[i], last = ids[i + 1] - 1;
    writers += events.get(first);
    const state = writers > 1 ? "Overlap" : writers ? "Active" : incomplete ? "Unknown" : "No writer seen";
    const key = [namespace, first, last, state].join("/");
    const since = previous?.get(key) ?? now;
    rows.push({ namespace, first, last, state, key, since, buckets: before(last + 1) - before(first) });
  }
  return rows;
}

// Materialize SDK lists only for visible rows. Thousands of readers can share a
// subscription, and one sparse writer can split that subscription into thousands of rows.
function withMembers(row, members) {
  const writers = [], inactive = [], followers = [];
  for (const p of members) {
    if (!p.ranges?.some((r) => r.first <= row.first && row.first <= r.last)) continue;
    if (p.follower) followers.push(p);
    else if (p.active_writer) writers.push(p);
    else inactive.push(p);
  }
  return { ...row, writers, inactive, followers };
}

export function shardCoverage({ processes, observed, offline }, now, prior) {
  const groups = new Map();
  function group(ns) {
    if (!groups.has(ns)) groups.set(ns, { namespace: ns, members: [], sizes: new Set(), buckets: NaN });
    return groups.get(ns);
  }
  const unclassified = new Set(observed.keys());
  for (const p of processes) {
    unclassified.delete(p.host);
    const g = group(p.namespace);
    g.members.push(p);
    if (!p.ranges) g.incomplete = true;
    if (validCount(p.shard_count)) g.sizes.add(p.shard_count);
    if (Number.isInteger(p.bucket_count) && p.bucket_count > 0 && p.bucket_count <= 4294967295) {
      if (Number.isFinite(g.buckets) && g.buckets !== p.bucket_count) g.conflict = true;
      g.buckets = p.bucket_count;
    }
  }
  for (const p of offline) {
    unclassified.delete(p.host);
    const g = group(p.namespace);
    g.incomplete = true;
    if (!g.members.length && validCount(p.shard_count)) g.sizes.add(p.shard_count);
  }
  // Do not count a closed tab, failed refresh or long gap as observed downtime.
  const previous = prior && now >= prior.at && now - prior.at < 45000 ? prior.since : null;
  const since = new Map();
  for (const g of groups.values()) {
    g.incomplete ||= unclassified.size > 0;
    g.count = g.sizes.size === 1 && !g.conflict ? [...g.sizes][0] : null;
    g.rows = g.count ? partition(g, now, previous) : [];
    for (const r of g.rows) if (r.state === "No writer seen") since.set(r.key, r.since);
  }
  return { groups, since, at: now };
}

// The summary always counts the entire namespace. Search narrows just the table,
// including the bucket count for an individual shard inside a displayed range.
export function selectShards(coverage, ns, state, search, page = 0) {
  const counts = { Active: 0, "No writer seen": 0, Overlap: 0, Unknown: 0 };
  const rows = [], unavailable = [], partial = [];
  let total = 0;
  for (const g of coverage.groups.values()) {
    if (ns && g.namespace !== ns) continue;
    if (!g.count) {
      unavailable.push(g.namespace);
      continue;
    }
    total += g.count;
    if (g.incomplete) partial.push(g.namespace);
    for (const row of g.rows) {
      counts[row.state] += row.last - row.first + 1;
      if (state && row.state !== state) continue;
      if (!search) rows.push(row);
      else if (/^\d{1,5}$/.test(search) && +search >= row.first && +search <= row.last) {
        const buckets = Math.floor(g.buckets / g.count) + Number(+search < g.buckets % g.count);
        rows.push({ ...row, first: +search, last: +search, buckets });
      }
    }
  }
  // Surface exceptions ahead of healthy ranges without losing namespace and shard ordering.
  rows.sort((a, b) => (a.state === "Active") - (b.state === "Active") ||
    a.namespace - b.namespace || a.first - b.first);
  const size = 8;
  const pages = Math.ceil(rows.length / size);
  page = Math.max(0, Math.min(page, pages - 1));
  const visible = rows.slice(page * size, (page + 1) * size)
    .map((r) => withMembers(r, coverage.groups.get(r.namespace).members));
  return { rows: visible, total, counts, partial, unavailable, page, pages };
}
