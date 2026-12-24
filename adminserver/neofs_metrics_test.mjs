import assert from "node:assert/strict";
import fs from "node:fs";
import { parseSpace, spaceView } from "./web/neofs_metrics.mjs";
import { component, folderParent, identity, ranges, resolveOwner, shardIds } from "./web/neofs_metadata.mjs";
import { grafanaPath } from "./web/grafana.mjs";
import { amplification, breakdown, forecast, history, trend } from "./web/neofs_capacity.mjs";

const samples = [];
const add = (metric, n) => samples.push({ metric, value: [1, String(n)] });
function mount(host, cluster, nm, fields, up = 1, ids = "0-2,5", count = 4) {
  add({ __name__: "up", instance: host }, up);
  const labels = { instance: host, cluster_id: cluster, namespace_id: "1", filesystem_id: "9007199254740995", nm_id: nm };
  for (const [field, value] of Object.entries({ shard_count: 6, assigned_shards: count,
    sampled_shards: count, report_interval_ms: 1000, local_sample_age_ms: 200, nm_topology_current: 1, ...fields })) {
    add({ ...labels, __name__: "kytestore_neofs_" + field }, value);
  }
  add({ ...labels, __name__: "kytestore_neofs_shard_assignment", shard_ids: ids }, count);
}
const complete = { physical_bytes: 800, live_data_bytes: 120, obsolete_data_bytes: 90, pending_gc_bytes: 12,
  gc_backlog_bytes: 102, space_fence: 9, user_bytes: 101, capacity_bytes: 100, space_complete: 1,
  space_reported_shards: 6, space_stale_shards: 0 };
mount("first", "9", "9007199254740993", complete);
mount("other", "10", "9007199254740993", { ...complete, capacity_bytes: 0 }, 1, "0-5", 6);
mount("down", "9", "40", complete, 0);
mount("third", "9", "41", { local_files: 3 }, 1, "3-4", 2);
const { groups, endpoints } = parseSpace(samples);
assert.equal(groups.size, 2);
assert.equal(endpoints.get("down"), false);
const key = "9/1/9007199254740995";
const rows = groups.get(key);
assert.equal(rows.length, 2);
assert.equal(spaceView(rows).state, "Above soft limit");
assert.equal(spaceView(rows).u.gc_backlog_bytes, 102);
assert.equal(spaceView(rows).u.live_data_bytes, 120);
const query = fs.readFileSync(new URL("./monitoring/neofs.promql", import.meta.url), "utf8");
for (const key of ["live_data_bytes", "gc_backlog_bytes", "local_gc_backlog_bytes", "local_gc_backlog_age_ms"]) {
  assert.ok(query.includes("|" + key + "|"));
}
assert.equal(spaceView(groups.get("10/1/9007199254740995")).state, "Current");
assert.equal(spaceView(rows, "5").visible.length, 1);
assert.equal(spaceView(rows, "3").visible.length, 1);
assert.equal(spaceView(rows, "0-2").visible.length, 0);
assert.equal(spaceView([rows[1]]).owner, undefined);
assert.equal(spaceView(rows).observed.missing, 0);
assert.equal(spaceView([rows[0]]).observed.missing, 2);
assert.equal(spaceView([rows[0]]).ready, false);
const partial = (fields, blocks = rows[1].blocks) => spaceView([rows[0],
  { ...rows[1], blocks, values: { ...rows[1].values, ...fields } }]);
const mixed = partial({}, [{ ids: "2-3", count: 2 }]);
assert.equal(mixed.observed.missing, 1);
assert.equal(mixed.observed.overlap, 1);
assert.equal(mixed.ready, false);
const twoZero = partial({}, [{ ids: "0,4", count: 2 }]);
assert.equal(twoZero.owner, undefined);
assert.equal(twoZero.u.user_bytes, undefined);
assert.equal(twoZero.state, "Multiple shard 0 owners observed");
for (const ids of ["3,8", "4-3", "3-", "4,5,6", null]) {
  assert.equal(partial({}, [{ ids, count: 2 }]).observed.valid, false);
}
assert.equal(partial({ shard_count: 7 }).ready, false);
assert.equal(partial({ assigned_shards: 1 }).ready, false);
assert.equal(partial({ nm_topology_current: 0 }).state, "Topology unavailable");
assert.equal(partial({ sampled_shards: 0 }).state, "Incomplete local samples");
assert.equal(partial({ local_sample_age_ms: 3000 }).ready, false);
assert.equal(partial({ local_sample_age_ms: 2999 }).ready, true);
mount("new", "9", "9007199254740992", complete);
const handoff = spaceView(parseSpace(samples).groups.get(key));
assert.equal(handoff.owner, undefined);
assert.equal(handoff.u.user_bytes, undefined);
rows[0].values.space_stale_shards = 1;
assert.equal(spaceView(rows).state, "Incomplete reports");
const stale = spaceView(rows).u;
assert.equal(stale.capacity_bytes, 100);
assert.equal(stale.space_stale_shards, 1);
for (const key of ["physical_bytes", "user_bytes", "live_data_bytes", "gc_backlog_bytes"]) {
  assert.equal(stale[key], undefined);
  assert.equal(partial({ sampled_shards: 0 }).u[key], undefined);
}
rows[0].values.space_stale_shards = 0;
rows[0].values.space_reported_shards = 5;
assert.equal(spaceView(rows).ready, false);
const board = JSON.parse(fs.readFileSync(new URL("./monitoring/neofs.json", import.meta.url)));
const q = new URLSearchParams({ ...rows[0].scope, nm: rows[0].id, fs_host: "first", ignored: "bad" });
const href = grafanaPath("neofs", q, "1h", "dark", true, false);
assert.ok(!href.includes("bad") && href.includes("var-nm=9007199254740993"));
for (const v of board.templating.list) assert.ok(href.includes("var-" + v.name + "="));

const home = { key: "7/1/9007199254740993", id: "12", host: "localhost", values: { shard_count: 9, nm_inspection_enabled: 1, nm_topology_current: 1 },
  blocks: [{ ids: "5,7-8", count: 3 }, { ids: "0-1", count: 2 }] };
home.shards = shardIds(home);
assert.deepEqual(home.shards, ["0", "1", "5", "7", "8"]);
assert.deepEqual(shardIds({ ...home, blocks: [{ ids: "1-5,3", count: 6 }] }), []);
assert.deepEqual(shardIds({ ...home, blocks: [{ ids: "1-9", count: 9 }] }), []);
assert.equal(identity(home).filesystem, "9007199254740993");
const target = { owner: "12", shard: "7" };
assert.equal(resolveOwner([home], target), home);
assert.throws(() => resolveOwner([home, home], target));
assert.throws(() => resolveOwner([home], { ...target, shard: "3" }));
const run = { offset: "9007199254740992", length: "1" };
const detail = { items: [{ size: "9007199254741000", inline_bytes: "0" }], next: "0", extents: [run] };
assert.deepEqual(ranges(detail, "9007199254740990"), [
  { offset: "9007199254740990", length: "2", hole: true }, run, { offset: "9007199254740993", length: "7", hole: true },
]);
assert.deepEqual(ranges({ ...detail, next: "9007199254740993" }, run.offset), [run]);
assert.deepEqual(ranges({ ...detail, items: [{ inline_bytes: "7" }] }, "0"), []);
assert.equal(component("e69687e4bbb6"), "文件");
assert.equal(component("203c2b2609"), null);
assert.equal(component("ff"), null);
assert.equal(component("3c2b2620"), "<+& ");
assert.throws(() => component("abc"));
assert.equal(folderParent("/"), "");
assert.equal(folderParent("/file"), "/");
assert.equal(folderParent("/data/train"), "/data");

// The 12 bytes awaiting a checkpoint are absent from both reachable
// lengths. Adding all 102 backlog bytes to this bar would count them twice.
const amounts = { ...complete, meta_bytes: 10, data_bytes: 210 };
assert.deepEqual(breakdown(amounts), { live: 120, obsolete: 90, meta: 10, overhead: 580 });
assert.equal(breakdown({ ...amounts, data_bytes: 211 }), null);
assert.equal(breakdown({ ...amounts, physical_bytes: 200 }), null);
assert.equal(breakdown({}), null);
assert.equal(amplification(8, 0), null);
assert.equal(amplification(25, 100), .25);
assert.equal(amplification(0, 8), 0);
assert.equal(forecast({ user_bytes: 100, capacity_bytes: 0 }, 1), "Unlimited");
assert.equal(forecast(amounts, 0), "Target reached");
const below = { user_bytes: 1, capacity_bytes: 172801 };
assert.equal(forecast(below, 1), "2 d");
assert.equal(forecast(below, -1), "No growth");
assert.equal(forecast(below, null), "Insufficient history");

const zero = { id: "1", host: "nm", values: { space_fence: 9, report_interval_ms: 60000 } };
const others = [zero, { ...zero, id: "2" }];
const series = [];
for (const [field, n] of Object.entries({ space_complete: () => 1, space_fence: () => 9,
  user_bytes: t => 2 * t, physical_bytes: t => 6 * t, gc_backlog_bytes: t => t + 10,
  nm_gc_completed_bytes_total: t => 2 * t })) {
  const metric = { instance: "nm", __name__: "kytestore_neofs_" + field, cluster_id: "7",
    namespace_id: "1", filesystem_id: "9007199254740993", nm_id: "1" };
  const values = Array.from({ length: 121 }, (_, i) => [i * 30, String(n(i * 30))]);
  series.push({ metric, values });
  if (field.endsWith("_total")) series.push({ metric: { ...metric, nm_id: "2" }, values });
}
const points = history(series, home.key);
assert.equal(points[0].amplification, null);
assert.equal(points.at(-1).amplification, 3);
assert.deepEqual(trend(points, 3600, zero, others), { span: 3600, growth: 2, completed: 4, generated: 5 });
assert.deepEqual(history(series, "7/1/9007199254740992"), []);
assert.equal(trend(points.slice(100), 3600, zero, others).growth, undefined);
assert.equal(trend(points, 3600, zero, [zero]).generated, undefined);
const overlap = [...series, { ...series[0], metric: { ...series[0].metric, instance: "revived" } }];
assert.deepEqual(trend(history(overlap, home.key), 3600, zero, others), {});
const missing = points.slice(0, -2).concat(points.at(-1));
assert.deepEqual(trend(missing, 3600, zero, others), {});
points[55].counters.set("nm/2", 0);
assert.equal(trend(points, 3600, zero, others).completed, undefined);
points[120].grant = "nm/1/10";
assert.deepEqual(trend(points, 3600, zero, others), {});
