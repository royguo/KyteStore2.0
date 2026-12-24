import assert from "node:assert/strict";
import fs from "node:fs";
import { parseSpace, spaceView } from "./web/neofs_metrics.mjs";
import { grafanaPath } from "./web/grafana.mjs";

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
