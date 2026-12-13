import assert from "node:assert/strict";
import { parseSamples, summarize } from "./web/kitecache_metrics.mjs";
import { selectShards, shardCoverage } from "./web/kitecache_shards.mjs";

const samples = [];
function add(metric, n) {
  samples.push({ metric, value: [123, String(n)] });
}

function endpoint(instance, up) {
  add({ __name__: "up", instance }, up);
}

function cache(instance, ns, sdk, active, readOnly, follower, hits, misses, errors) {
  const labels = { instance, namespace_id: ns, shard_id: "1", sdk_id: sdk };
  const emit = (name, n, extra = {}) => add({ ...labels, ...extra, __name__: "kytestore_kitecache_" + name }, n);
  emit("active_writer", active);
  emit("follower", follower);
  emit("read_only", readOnly);
  emit("requests_total", hits, { op: "get", result: "ok" });
  emit("requests_total", misses, { op: "get", result: "miss" });
  for (const op of ["get", "put", "delete", "exist", "touch"]) {
    emit("requests_total", errors[op] || 0, { op, result: "error" });
  }
  emit("expired_keys_total", active * 3);
  emit("evicted_keys_total", active * 5);
  emit("cleaner_unlinked_total", active * 7);
  emit("cleaner_failures_total", active * 2);
}

// SDK IDs can repeat across namespaces. A failed host may still have old samples.
// Shuffle metric order to exercise discovery before and after the "up" series.
endpoint("other-reader", 1);
cache("writer", "15", "1", 1, 0, 0, 90, 0, { put: 3 });
cache("follower", "15", "2", 0, 1, 1, 0, 10, { get: 5 });
cache("other-reader", "15", "3", 0, 1, 0, 0, 0, { delete: 2, touch: 4, exist: 1 });
cache("inactive", "15", "4", 0, 0, 0, 0, 0, {});
cache("offline", "15", "5", 1, 0, 0, 0, 999, { put: 1000 });
cache("writer", "88", "1", 1, 0, 0, 0, 0, { get: 1 });
endpoint("offline", 0);
for (const host of ["writer", "follower", "inactive"]) endpoint(host, 1);

const { processes, observed } = parseSamples(samples);
assert.equal(observed.get("offline"), false);
const ns = summarize(processes, "15");
assert.deepEqual(ns.visible.map((p) => p.role), ["Writer", "Follower", "Writer (inactive)", "Follower"]);
assert.equal(ns.hitRate, 0.9); // Sum hits and misses before dividing. Ignore errors.
assert.equal(ns.totalErrors, 15);
assert.deepEqual(Object.fromEntries(ns.errors), { get: 5, put: 3, delete: 2, exist: 1, touch: 4 });
assert.deepEqual([ns.ttl, ns.lru, ns.unlinked, ns.failures], [3, 5, 7, 2]);
assert.equal(summarize(processes, "").totalErrors, 16);
assert(Number.isNaN(summarize(processes, "88").hitRate));
assert(Number.isNaN(summarize(processes, "unknown").totalErrors));

// Reopening or replacing an SDK starts a new sum. Missing series remain unknown.
samples.length = 0;
endpoint("writer", 1);
cache("writer", "15", "6", 1, 0, 0, 0, 3, {});
const current = summarize(parseSamples(samples).processes, "15");
assert.equal(current.hitRate, 0);
assert.equal(current.totalErrors, 0);
const partial = samples.filter((s) => s.metric.result !== "miss" && !s.metric.__name__.endsWith("cleaner_failures_total"));
const incomplete = summarize(parseSamples(partial).processes, "15");
assert(Number.isNaN(incomplete.hitRate));
assert(Number.isNaN(incomplete.failures));

// The first shard remains the process label. Assignment blocks can arrive in any
// order and cannot contribute additional SDK counters or substitute for a grant.
function assignment(host, ns, sdk, first, writer, follower, blocks, total = 8, buckets = 19) {
  const key = { instance: host, namespace_id: ns, sdk_id: sdk, shard_id: String(first) };
  const emit = (field, n, extra = {}) => add({ ...key, ...extra, __name__: "kytestore_kitecache_" + field }, n);
  emit("active_writer", writer);
  emit("follower", follower);
  emit("shard_count", total);
  emit("bucket_count", buckets);
  emit("assigned_shards", blocks.reduce((n, [, size]) => n + size, 0));
  for (const [ids, count] of blocks) emit("shard_assignment", count, { shard_ids: ids });
  emit("requests_total", 4, { op: "get", result: "ok" });
  emit("requests_total", 1, { op: "get", result: "miss" });
}

function scrape(at, prior, source = samples) {
  return shardCoverage(parseSamples(source), at, prior);
}

samples.length = 0;
assignment("writer", "1", "18446744073709551615", 0, 1, 0, [["5,7", 2], ["0-2", 3]]);
assignment("reader", "1", "2", 1, 0, 1, [["1-4,6", 5]]);
assignment("stopped", "1", "3", 3, 0, 0, [["3-4,6", 3]]);
assignment("second", "2", "2", 0, 1, 0, [["0-1", 2]], 2, 1);
for (const host of ["writer", "reader", "stopped", "second"]) endpoint(host, 1);
const live = parseSamples(samples);
assert.equal(live.processes.length, 4);
assert.equal(summarize(live.processes, "1").hits, 12);
const first = shardCoverage(live, 100);
const coverage = selectShards(first, "1", "", "");
assert.deepEqual(coverage.counts, { Active: 5, "No writer seen": 3, Overlap: 0, Unknown: 0 });
assert.equal(coverage.rows.reduce((n, r) => n + r.buckets, 0), 19);
assert.equal(coverage.rows[0].state, "No writer seen");
assert.equal(coverage.rows[0].inactive[0].sdk, "3");
assert.equal(selectShards(first, "", "", "").total, 10);
assert.equal(selectShards(first, "2", "", "1").rows[0].buckets, 0);
const exact = selectShards(first, "1", "Active", "2").rows;
assert.equal(exact.length, 1);
assert.deepEqual([exact[0].first, exact[0].last, exact[0].buckets], [2, 2, 3]);
assert.equal(exact[0].writers[0].sdk, "18446744073709551615");
assert.equal(exact[0].followers[0].sdk, "2");
assert.equal(selectShards(first, "1", "Active", "3").rows.length, 0);
assert.equal(selectShards(first, "1", "", "8").rows.length, 0);
assert.equal(selectShards(first, "1", "", "-1").rows.length, 0);

const next = scrape(15100, first);
assert.equal(selectShards(next, "1", "", "4").rows[0].since, 100);
assert.equal(selectShards(scrape(70100, next), "1", "", "4").rows[0].since, 70100);
const lost = samples.filter((s) => s.metric.shard_ids !== "5,7");
assert.equal(selectShards(scrape(30100, next, lost), "1", "", "").counts.Unknown, 8);
assert.equal(selectShards(scrape(30100, next, partial), "15", "", "").total, 0);

endpoint("writer", 0);
const down = scrape(30100, next);
assert.equal(selectShards(down, "1", "", "").counts.Unknown, 8);
assert.equal(selectShards(down, "2", "", "").counts.Active, 2);
assert.equal(selectShards(down, "1", "", "2").rows[0].followers[0].sdk, "2");
endpoint("second", 0);
const allDown = selectShards(scrape(30100), "2", "", "");
assert.equal(allDown.counts.Unknown, 2);
assert.equal(allDown.rows[0].writers.length, 0);
assert(Number.isNaN(allDown.rows[0].buckets));
endpoint("writer", 1);
const back = scrape(45100, down);
assert.equal(selectShards(back, "1", "", "3").rows[0].since, 45100);
assignment("replacement", "1", "77", 1, 1, 0, [["1-4", 4]]);
endpoint("replacement", 1);
const overlap = selectShards(scrape(60100, back), "1", "Overlap", "");
assert.equal(overlap.counts.Overlap, 2);
assert.equal(overlap.rows[0].writers.length, 2);
assert.equal(overlap.counts.Active, 5);

samples.length = 0;
assignment("max", "42", "1", 0, 1, 0, [["0-65534", 65535]], 65535, 4294967295);
endpoint("max", 1);
const wide = selectShards(scrape(0), "42", "", "");
assert.equal(wide.total, 65535);
assert.equal(wide.rows.length, 1);
assert.equal(wide.rows[0].buckets, 4294967295);
assert.equal(selectShards(scrape(0), "42", "", "65534").rows[0].buckets, 65537);
assignment("wrong", "42", "2", 0, 0, 1, [["0", 1]]);
endpoint("wrong", 1);
assert.deepEqual(selectShards(scrape(0), "42", "", "").unavailable, ["42"]);

for (const blocks of [[["0-8", 9]], [["0-1,1", 3]], [["2-0", 1]], [["1", 1]], [["bad", 1]], [["0-2", 1]]]) {
  samples.length = 0;
  assignment("partial", "1", "42", 0, 1, 0, blocks);
  endpoint("partial", 1);
  assert.equal(selectShards(scrape(0), "1", "", "").counts.Unknown, 8);
}

// Worst-case sparse placement stays bounded both at export and on a table page.
samples.length = 0;
const stripes = [];
for (let i = 0; i < 65535; i += 256) {
  stripes.push([Array.from({ length: 128 }, (_, j) => i + 2 * j).join(","), 128]);
}
assignment("even", "1", "42", 0, 1, 0, stripes.reverse(), 65535, 65535);
endpoint("even", 1);
const striped = scrape(0);
const last = selectShards(striped, "1", "", "", 10000);
assert.equal(last.counts.Active, 32768);
assert.equal(last.counts["No writer seen"], 32767);
assert.equal(last.pages, 8192);
assert.equal(last.rows.length, 7);
assert.equal(last.rows.at(-1).last, 65534);
assert.equal(selectShards(striped, "1", "Active", "65534").rows[0].writers[0].sdk, "42");
