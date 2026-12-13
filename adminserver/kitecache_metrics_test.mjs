import assert from "node:assert/strict";
import { parseSamples, summarize } from "./web/kitecache_metrics.mjs";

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
