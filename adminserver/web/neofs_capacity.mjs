// Physical estimates contain one copy of each reachable byte plus layout
// overhead. Retired Blobs are already outside this total. The backlog is a
// separate measure, not another stripe in the stacked bar.
const measured = n => Number.isFinite(n) && n >= 0;
export function breakdown(u) {
  const { physical_bytes: physical, data_bytes: data, live_data_bytes: live,
    obsolete_data_bytes: obsolete, meta_bytes: meta } = u;
  if (![physical, data, live, obsolete, meta].every(measured) ||
      Math.abs(live + obsolete - data) > Number.EPSILON * data || physical < data + meta) return null;
  return { live, meta, obsolete, overhead: physical - (data + meta) };
}

export function amplification(physical, logical) {
  return measured(physical) && measured(logical) && logical > 0 ? physical / logical : null;
}

// Prometheus returns independent series. Join by timestamp and reporting NM.
// A partial report or overlapping owners must leave a gap, never a zero or a
// sum. Use both the endpoint and opaque grant token to split at handoffs.
export function history(samples, key) {
  const points = new Map();
  for (const { metric: m, values } of samples) {
    if ([m.cluster_id, m.namespace_id, m.filesystem_id].join("/") !== key) continue;
    const id = m.instance + "/" + m.nm_id;
    const field = m.__name__.slice("kytestore_neofs_".length);
    for (const [time, raw] of values) {
      if (!points.has(time)) points.set(time, { time, owners: new Map(), counters: new Map() });
      const p = points.get(time);
      if (field === "nm_gc_completed_bytes_total") {
        if (measured(Number(raw))) p.counters.set(id, Number(raw));
        continue;
      }
      if (!p.owners.has(id)) p.owners.set(id, { id });
      p.owners.get(id)[field] = field === "space_fence" ? raw : Number(raw);
    }
  }
  return [...points.values()].sort((a, b) => a.time - b.time).map(({ time, owners, counters }) => {
    const o = owners.values().next().value;
    if (owners.size !== 1 || !o || o.space_complete !== 1 || !(Number(o.space_fence) > 0) ||
        ![o.user_bytes, o.physical_bytes, o.gc_backlog_bytes].every(measured)) return { time };
    return { time, grant: o.id + "/" + o.space_fence, counters,
      logical: o.user_bytes, physical: o.physical_bytes, backlog: o.gc_backlog_bytes,
      amplification: amplification(o.physical_bytes, o.user_bytes) };
  });
}

// Only the uninterrupted tail of the current grant can support estimates.
// A changing counter set (including maintenance or restart) cannot be used
// to infer new garbage from the change in backlog.
export function trend(points, window, owner, members) {
  const last = points.at(-1);
  const id = n => n.host + "/" + n.id;
  if (!owner || !last?.grant || !last.grant.startsWith(id(owner) + "/")) return {};
  if (Number(last.grant.split("/").at(-1)) !== owner.values.space_fence) return {};
  const seconds = owner.values.report_interval_ms / 1000;
  const step = Math.ceil(window / 120);
  let begin = points.length - 1;
  while (begin && points[begin - 1].grant === last.grant &&
         points[begin].time - points[begin - 1].time <= step) --begin;
  const first = points[begin], span = last.time - first.time;
  if (!(seconds > 0) || span < Math.max(...members.map(m => m.values.report_interval_ms / 1000)) * 2 ||
      points.length - begin < 3) return {};
  const result = { span };
  // Fit linked file lengths over a representative window. Do not project
  // an isolated write burst or a partial window immediately after restart.
  if (span >= Math.max(window * .75, seconds * 4, 240) && points.length - begin >= 5) {
    const mid = (first.time + last.time) / 2;
    let cross = 0, variance = 0;
    for (const p of points.slice(begin)) {
      cross += (p.time - mid) * (p.logical - first.logical);
      variance += (p.time - mid) ** 2;
    }
    result.growth = cross / variance;
  }
  let completed = 0;
  for (const member of members) {
    const name = id(member);
    let before = first.counters.get(name);
    if (!measured(before)) return result;
    for (let i = begin + 1; i < points.length; ++i) {
      const value = points[i].counters.get(name);
      if (!measured(value) || value < before || points[i].counters.size !== members.length) return result;
      completed += value - before;
      before = value;
    }
  }
  if (!members.length || first.counters.size !== members.length) return result;
  result.completed = completed / span;
  const generated = last.backlog - first.backlog + completed;
  if (generated >= 0) result.generated = generated / span;
  return result;
}

export function forecast(u, growth) {
  if (!measured(u.capacity_bytes) || !measured(u.user_bytes)) return "Unavailable";
  if (!u.capacity_bytes) return "Unlimited";
  if (u.user_bytes >= u.capacity_bytes) return "Target reached";
  if (!Number.isFinite(growth)) return "Insufficient history";
  if (growth <= 0) return "No growth";
  const hours = (u.capacity_bytes - u.user_bytes) / growth / 3600;
  if (hours < 1) return "< 1 hour";
  if (hours < 24) return Math.ceil(hours) + " h";
  return hours > 8760 ? "> 1 year" : Math.ceil(hours / 24) + " d";
}
