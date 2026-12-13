import { assignment } from "./kitecache_shards.mjs";

// The native exporter emits every bounded operation and result, including zeros.
// Missing counters stay unknown so an incomplete scrape cannot inflate hit rate.
const fields = [
  "shard_count", "bucket_count", "assigned_shards",
  "active_writer", "read_only", "owned_buckets", "follower", "follower_views",
  "follower_oldest_check_age_seconds", "follower_fallbacks_total", "grant_losses_total",
  "expired_keys_total", "evicted_keys_total", "cleaner_unlinked_total", "cleaner_failures_total",
];
const operations = ["get", "put", "delete", "exist", "touch"];

function role(p) {
  if (p.follower === 1 || p.read_only === 1) return "Follower";
  return p.active_writer === 1 ? "Writer" : "Writer (inactive)";
}

export function parseSamples(samples) {
  const observed = new Map();
  const rows = new Map();
  for (const { metric: m, value } of samples) {
    const host = m.instance;
    const n = Number(value[1]);
    if (m.__name__ === "up") {
      observed.set(host, n === 1);
      continue;
    }
    const { namespace_id: ns, shard_id: shard, sdk_id: sdk } = m;
    if (![ns, shard, sdk].every((s) => /^\d+$/.test(s)) || !Number.isFinite(n) || n < 0) continue;
    const key = JSON.stringify([host, ns, shard, sdk]);
    if (!rows.has(key)) rows.set(key, { host, namespace: ns, shard, sdk });
    const p = rows.get(key);
    const field = m.__name__.slice("kytestore_kitecache_".length);
    if (fields.includes(field)) p[field] = n;
    if (field === "shard_assignment") (p.blocks ??= []).push({ ids: m.shard_ids, count: n });
    if (field !== "requests_total") continue;
    if (m.op === "get" && m.result === "ok") p.hits = n;
    if (m.op === "get" && m.result === "miss") p.misses = n;
    if (operations.includes(m.op) && m.result === "error") p[m.op + "_errors"] = n;
  }
  // A down endpoint can still have older values in Prometheus's lookback window.
  const processes = [...rows.values()].filter((p) => observed.get(p.host) && Number.isFinite(p.active_writer));
  for (const p of processes) {
    p.role = role(p);
    p.ranges = assignment(p);
  }
  processes.sort((a, b) => a.namespace - b.namespace || a.shard - b.shard ||
    b.active_writer - a.active_writer || a.host.localeCompare(b.host));
  const offline = [...rows.values()].filter((p) => observed.get(p.host) === false && p.shard_count)
    .map(({ host, namespace, shard_count }) => ({ host, namespace, shard_count }));
  return { processes, observed, offline };
}

export function summarize(processes, namespace) {
  const visible = processes.filter((p) => !namespace || namespace === p.namespace);
  // Add current per-open counters once. Reopening a cache resets that SDK's contribution.
  const sum = (field) => visible.length ? visible.reduce((n, p) => n + p[field], 0) : NaN;
  const hits = sum("hits"), misses = sum("misses");
  const errors = operations.map((op) => [op, sum(op + "_errors")]);
  return {
    visible, hits, misses,
    hitRate: hits + misses > 0 ? hits / (hits + misses) : NaN,
    errors, totalErrors: errors.reduce((n, [, value]) => n + value, 0),
    ttl: sum("expired_keys_total"), lru: sum("evicted_keys_total"),
    unlinked: sum("cleaner_unlinked_total"), failures: sum("cleaner_failures_total"),
  };
}
