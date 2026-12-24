// Preserve exact catalog offsets in URLs and in the exported snapshot. Only
// presentation (bar lengths, rounded sizes) converts byte counts to Number.
export function lookup(mode, text, scope, offset) {
  const q = new URLSearchParams();
  if (mode === "name") {
    if (!/^[0-9]+$/.test(scope) || Number(scope) < 1 || Number(scope) > 65535)
      throw Error("Enter a namespace ID between 1 and 65535.");
    if (!text || new TextEncoder().encode(text).length > 1024) throw Error("Use an exact name of 1–1024 bytes.");
    q.set("namespace_id", scope);
    q.set("name", text);
  } else {
    if (!/^[a-f0-9]{32}$/i.test(text.trim())) throw Error("Enter the full 32-character Blob ID.");
    q.set("id", text.trim().toLowerCase());
  }
  if (offset) {
    if (!/^\d{1,20}$/.test(offset) || BigInt(offset) >= 1n << 64n) throw Error("Invalid byte offset.");
    q.set("offset", String(BigInt(offset)));
  }
  return q;
}

export function binding(blob, u) {
  const disk = blob.disks[u.disk];
  return disk?.node === u.node ? disk : null;
}

export function footprint(blob) {
  let mapped = 0n, span = 0n, rounded = 0n, sealed = true, known = true;
  for (const g of blob.groups) {
    mapped += BigInt(g.length);
    if (g.state !== "sealed") { sealed = false; continue; }
    for (const u of g.units) {
      const bytes = BigInt(u.storage_span);
      span += bytes;
      const sample = binding(blob, u)?.sample;
      const quantum = sample?.allocation_bytes;
      if (!Number.isSafeInteger(quantum) || quantum <= 0 || !u.prefix_span || !u.capacity_span) {
        known = false;
        continue;
      }
      const block = BigInt(quantum);
      const clusters = n => (BigInt(n) + block - 1n) / block;
      // A thin SPDK Blob stores its seal footer in the last virtual cluster.
      // Count it once when it lies beyond the header and data clusters. The
      // intervening unwritten clusters contribute no allocation.
      const prefix = clusters(u.prefix_span);
      let end = clusters(u.capacity_span);
      if (Number.isSafeInteger(sample.usable_bytes) && sample.usable_bytes > 0) {
        const disk = BigInt(sample.usable_bytes) / block;
        if (disk && disk < end) end = disk;
      }
      rounded += (prefix + (end > prefix ? 1n : 0n)) * block;
    }
  }
  const whole = blob.groups[0]?.start === blob.first && blob.next === "0";
  return { mapped, span: sealed ? span : null, rounded: sealed && known && whole ? rounded : null, whole };
}

// Observation is limited to the selected physical incarnation. A CS can be
// temporarily unreachable. A missing observation never establishes data loss.
export function probeState(g, u, p) {
  if (p.group !== g.id || p.binding !== g.binding || p.slot !== u.slot || p.uid !== u.uid || p.chunk !== u.chunk)
    throw Error("The selected binding changed. Refresh the Blob.");
  if (p.result === "unconfirmed") return ["Unconfirmed · " + p.reason, "warn"];
  if (p.result !== "matched") return ["Binding changed · refresh", "warn"];
  if (p.health !== "healthy" || p.damage_ranges > 0) return ["Damage reported", "bad"];
  if (p.phase === "deleted") return ["Logically deleted", "warn"];
  if (g.state === "sealed" && (p.phase !== "sealed" || p.seal_revision !== g.seal_revision ||
      p.readable_end !== u.sealed_end)) return ["Check seal / length", "warn"];
  return ["UID matched", "ok"];
}

// Only emit canonical numeric identifiers. Names and endpoint text never
// become shell arguments. The operator chooses whether to run a read.
export function verifyCommands(blob, group, unit, observed) {
  const id = /^[0-9a-f]{32}$/;
  const commands = [];
  if (!blob.deleted && id.test(blob.id)) commands.push("blob_tool check --id " + blob.id);
  if (!observed || observed.result !== "matched" || observed.phase !== "sealed" || group.state !== "sealed" ||
      observed.seal_revision !== group.seal_revision || observed.readable_end !== unit.sealed_end ||
      observed.uid !== unit.uid || observed.chunk !== unit.chunk || observed.slot !== unit.slot ||
      observed.group !== group.id || observed.binding !== group.binding ||
      !id.test(unit.node) || !id.test(unit.disk) || !/^[1-9][0-9]{0,19}$/.test(unit.chunk)) return commands;
  const length = Math.min(4096, Number(observed.readable_end));
  if (Number.isInteger(length) && length > 0)
    commands.push("admin_tool chunk-verify --node-id " + unit.node + " --disk-id " + unit.disk +
      " --chunk " + unit.chunk + " --offset 0 --length " + length);
  return commands;
}
