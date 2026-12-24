import assert from "node:assert/strict";
import { footprint, lookup } from "./web/blob_view.mjs";

const id = "0000000000001ce90001000000000003";
const max = "18446744073709551615";
const q = lookup("id", id, "", max);
assert.equal(q.get("offset"), max);
assert.equal(q.get("id"), id);
const name = " a/+%?&=\u2600 ";
assert.equal(lookup("name", name, "65535", "").get("name"), name);
for (const args of [["id", "x"], ["name", "a", "0"], ["name", "a", "65536"], ["name", "λ".repeat(513), "1"],
  ["id", id, "", "18446744073709551616"], ["id", id, "", "1.0"], ["id", id, "", "-1"]])
  assert.throws(() => lookup(...args));

const u = { node: "n", disk: "a", storage_span: "12288", prefix_span: "8192", capacity_span: "12288" };
const g = { start: "0", length: "4082", units: [u, { ...u, disk: "b" }], state: "sealed" };
const b = { groups: [g], first: "0", next: "0", disks: {
  a: { node: "n", sample: { allocation_bytes: 4096 } },
  b: { node: "n", sample: { allocation_bytes: 1048576 } },
} };
assert.deepEqual(footprint(b), { mapped: 4082n, span: 24576n, rounded: 12288n + 1048576n, whole: true });
assert.equal(footprint({ ...b, next: "4082" }).rounded, null);
assert.equal(footprint({ ...b, first: "1" }).rounded, null);
assert.equal(footprint({ ...b, disks: {} }).rounded, null);
assert.equal(footprint({ ...b, groups: [{ ...g, state: "active" }] }).span, null);
assert.equal(footprint({ ...b, groups: [{ ...g, length: max }] }).mapped, BigInt(max));
// One short replica plus a distant seal on a thin 64 MiB reservation.
const spare = { ...u, disk: "b", capacity_span: "67641344" };
const thin = { ...b, groups: [{ ...g, units: [spare] }] };
assert.equal(footprint(thin).rounded, 2097152n);
assert.equal(footprint({ ...thin, groups: [{ ...g, units: [{ ...spare, prefix_span: undefined }] }] }).rounded, null);
assert.equal(footprint({ ...thin, disks: { b: { node: "n", sample: {
  allocation_bytes: 1048576, usable_bytes: 1048576,
} } } }).rounded, 1048576n);
b.disks.a.node = "other";
assert.equal(footprint(b).rounded, null);

import { probeState } from "./web/blob_view.mjs";
const group = { id: "91", binding: "4", state: "sealed", seal_revision: "5" };
const unit = { chunk: "11", uid: max, slot: 0, sealed_end: max };
const observed = { ...unit, group: "91", binding: "4", result: "matched", readable_end: max, seal_revision: "5",
  health: "healthy", phase: "sealed" };
assert.equal(probeState(group, unit, observed)[1], "ok");
assert.equal(probeState(group, unit, { ...observed, readable_end: "18446744073709551614" })[1], "warn");
assert.equal(probeState(group, unit, { ...observed, result: "unconfirmed", reason: "not_found" })[1], "warn");
assert.equal(probeState(group, unit, { ...observed, damage_ranges: 1 })[1], "bad");
assert.throws(() => probeState(group, unit, { ...observed, binding: "5" }));

import { verifyCommands } from "./web/blob_view.mjs";
const physical = { ...unit, disk: id, node: id };
const cmd = verifyCommands({ id }, group, physical, observed);
assert.equal(cmd[0], "blob_tool check --id " + id);
assert.ok(cmd[1].endsWith("--chunk 11 --offset 0 --length 4096"));
assert.deepEqual(verifyCommands({ id, deleted: true }), []);
assert.equal(verifyCommands({ id }, group, physical, { ...observed, result: "changed" }).length, 1);
assert.equal(verifyCommands({ id }, group, { ...physical, node: "invalid node" }, observed).length, 1);
assert.equal(verifyCommands({ id }, group, { ...physical, uid: "3" }, observed).length, 1);
assert.equal(verifyCommands({ id }, group, { ...physical, sealed_end: "7" },
  { ...observed, readable_end: "7" })[1].split(" ").at(-1), "7");
