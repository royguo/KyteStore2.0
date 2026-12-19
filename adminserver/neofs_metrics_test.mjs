import assert from "node:assert/strict";
import fs from "node:fs";
import { parseSpace, spaceView } from "./web/neofs_metrics.mjs";
import { grafanaPath } from "./web/grafana.mjs";

const samples = [];
const add = (metric, n) => samples.push({ metric, value: [1, String(n)] });
function mount(host, cluster, nm, fields, up = 1) {
  add({ __name__: "up", instance: host }, up);
  const labels = { instance: host, cluster_id: cluster, namespace_id: "1", filesystem_id: "9007199254740995", nm_id: nm };
  for (const [field, value] of Object.entries({ shard_count: 6, ...fields })) {
    add({ ...labels, __name__: "kytestore_neofs_" + field }, value);
  }
  add({ ...labels, __name__: "kytestore_neofs_shard_assignment", shard_ids: "0-2,5" }, 4);
}
const complete = { space_fence: 9, user_bytes: 101, capacity_bytes: 100, space_complete: 1,
  space_reported_shards: 6, space_stale_shards: 0 };
mount("first", "9", "9007199254740993", complete);
mount("other", "10", "9007199254740993", { ...complete, capacity_bytes: 0 });
mount("down", "9", "40", complete, 0);
mount("third", "9", "41", { local_files: 3 });
const { groups, endpoints } = parseSpace(samples);
assert.equal(groups.size, 2);
assert.equal(endpoints.get("down"), false);
const key = "9/1/9007199254740995";
const rows = groups.get(key);
assert.equal(rows.length, 2);
assert.equal(spaceView(rows).state, "Above soft limit");
assert.equal(spaceView(groups.get("10/1/9007199254740995")).state, "Current");
assert.equal(spaceView(rows, "5").visible.length, 2);
assert.equal(spaceView(rows, "3").visible.length, 0);
assert.equal(spaceView(rows, "0-2").visible.length, 0);
assert.equal(spaceView([rows[1]]).owner, undefined);
mount("new", "9", "9007199254740992", complete);
const handoff = spaceView(parseSpace(samples).groups.get(key));
assert.equal(handoff.owner, undefined);
assert.equal(handoff.u.user_bytes, undefined);
rows[0].values.space_stale_shards = 1;
assert.equal(spaceView(rows).state, "Incomplete reports");
rows[0].values.space_stale_shards = 0;
rows[0].values.space_reported_shards = 5;
assert.equal(spaceView(rows).ready, false);
const board = JSON.parse(fs.readFileSync(new URL("./monitoring/neofs.json", import.meta.url)));
const q = new URLSearchParams({ ...rows[0].scope, nm: rows[0].id, fs_host: "first", ignored: "bad" });
const href = grafanaPath("neofs", q, "1h", "dark", true, false);
assert.ok(!href.includes("bad") && href.includes("var-nm=9007199254740993"));
for (const v of board.templating.list) assert.ok(href.includes("var-" + v.name + "="));
