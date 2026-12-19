#pragma once

#include <algorithm>
#include <map>

#include "format/back_pointer.h"
#include "protocol.h"
#include "storage/segment.h"

namespace neofs::direct {
// The peer envelope only carries write intent and immutable addresses. Data records
// keep the same back pointers as owner-created records, including during GC.
inline constexpr uint32_t kVersion = 0x0244574e;
inline constexpr size_t kMaxParts = 192;
inline constexpr uint64_t kReserved = 65536;
inline constexpr size_t kMaxBytes = kMaxIngestRpcBytes + 2 * kMaxBatch * kMaxFileBytes;
struct Slice {
  uint64_t offset;  // Logical position, zero before assigning an append.
  uint32_t size;    // Number of user bytes.
};
struct Edge {
  SegmentId id{};       // Empty for a hole.
  uint64_t offset = 0;  // Physical payload position.
  uint32_t length = 0;  // Bytes to preserve before patching.
  auto operator<=>(const Edge&) const = default;
};
struct Basis {
  uint64_t size = 0;               // Observed EOF, compared for append and partial writes.
  std::string small;               // Existing inline prefix when converting an inode.
  std::map<uint64_t, Edge> edges;  // Immutable old references for partial blocks.
  bool operator==(const Basis&) const = default;
  void Encode(Encoder& e) const {
    e.U64(size);
    e.String(small);
    e.U16(edges.size());
    for (auto& [block, ref] : edges) {
      e.U64(block);
      e.U64(ref.id.high);
      e.U64(ref.id.low);
      e.U64(ref.offset);
      e.U32(ref.length);
    }
  }
  bool Decode(Decoder& d) {
    size = d.U64();
    small = d.String(1024);
    auto n = d.U16();
    if (size > INT64_MAX || n > kMaxBatch * 2 || small.size() > size) return false;
    for (unsigned i = 0; i < n; i++) {
      auto block = d.U64();
      Edge ref{{d.U64(), d.U64()}, d.U64(), d.U32()};
      if (ref.length > kMaxFileBytes || !edges.emplace(block, ref).second) return false;
    }
    return true;
  }
};
struct Row {
  Inode inode = 0;            // Reserved for new files, pinned for handle writes.
  uint64_t token = 0;         // Durable writer grant or hidden upload inode.
  std::string name;           // Empty for handle writes.
  std::vector<Slice> slices;  // User order, including overlaps in MultiPWrite.
  Basis basis;                // Empty on the aligned hot path.
  std::string small;          // Inline values in mixed ingest batches only.
  bool Guarded(Op op) const {
    if (op == Op::Append) return true;
    if (op != Op::PWrite) return false;
    for (auto& s : slices)
      if (s.offset % kMaxFileBytes || s.size % kMaxFileBytes) return true;
    return false;
  }
};
struct Part {
  SegmentId id;    // One Data Blob issued to this peer by this shard.
  uint64_t begin;  // Previously committed frontier.
  uint64_t end;    // Newly synced frontier, exclusive.
};
struct Transfer {
  Op op = Op::PWrite;  // Original SDK operation.
  bool EditsHandles() const {
    return HandleWrite(op) && !rows.empty() &&
           std::ranges::all_of(rows, [](const Row& r) { return r.token && r.name.empty(); });
  }
  bool many = false;        // Return one result per row.
  uint64_t total = 0;       // Advertised size of a streaming ingest.
  std::vector<Row> rows;    // One batch for one shard.
  std::vector<Part> parts;  // Record-aligned physical slices in input order.
  // Only a single positioned write may have to discover an old inline
  // prefix after conflict. A stale stream never turns a batch into a probe.
  bool Inspect(const Row& row, bool retry) const { return !many && (row.Guarded(op) || (retry && op == Op::PWrite)); }
  std::string Encode() const {
    Encoder e;
    e.U32(kVersion);
    e.U8(static_cast<uint8_t>(op));
    e.U8(many);
    e.U64(total);
    e.U16(rows.size());
    for (auto& row : rows) {
      e.U64(row.inode);
      e.U64(row.token);
      e.String(row.name);
      e.String(row.small);
      e.U16(row.slices.size());
      for (auto& s : row.slices) {
        e.U64(s.offset);
        e.U32(s.size);
      }
      row.basis.Encode(e);
    }
    e.U16(parts.size());
    for (auto& p : parts) {
      e.U64(p.id.high);
      e.U64(p.id.low);
      e.U64(p.begin);
      e.U64(p.end);
    }
    return std::move(e.bytes);
  }
  bool Decode(std::string_view bytes) {
    Decoder d(bytes);
    if (d.U32() != kVersion) return false;
    op = static_cast<Op>(d.U8());
    auto flag = d.U8();
    many = flag;
    total = d.U64();
    auto n = d.U16();
    if (flag > 1 || !n || n > kCreateItems || (!many && n != 1) ||
        (op != Op::PWrite && op != Op::Append && op != Op::Ingest && op != Op::Write && op != Op::Create) ||
        ((op == Op::Append || op == Op::Ingest) && many) || (op != Op::Ingest && total))
      return false;
    rows.resize(n);
    size_t sum = 0;
    for (auto& row : rows) {
      row.inode = d.U64();
      row.token = d.U64();
      row.name = d.String(kNameLimit);
      row.small = d.String(1024);
      auto m = d.U16();
      if (!m || m > kMaxBatch || (op != Op::PWrite && m != 1)) return false;
      for (unsigned j = 0; j < m; j++) {
        Slice s{d.U64(), d.U32()};
        if (s.offset > INT64_MAX - s.size || (sum += s.size) > kMaxIngestRpcBytes) return false;
        row.slices.push_back(s);
      }
      if (!row.basis.Decode(d)) return false;
    }
    auto count = d.U16();
    if (count > kMaxParts) return false;
    for (unsigned i = 0; i < count; i++) parts.push_back({{d.U64(), d.U64()}, d.U64(), d.U64()});
    return d.Done();
  }
};
// Compute one canonical block list at both ends. A repeated or overlapping
// range writes a single final record. Only partially covered blocks need IO.
struct Block {
  uint32_t length = 0;   // New stored length, including preserved bytes.
  bool partial = false;  // May require a prior mapping.
};
using Layout = std::map<uint64_t, Block>;
inline bool Plan(Op op, const Row& row, Layout& layout, uint64_t& end) {
  end = 0;
  if (!row.small.empty()) return row.small.size() == row.slices.front().size;
  for (auto& range : row.slices) {
    uint64_t start = op == Op::Append ? row.basis.size : range.offset;
    if (start > INT64_MAX - range.size) return false;
    const auto stop = start + range.size;
    if (!range.size) continue;
    end = std::max(end, stop);
    while (start < stop) {
      auto block = start / kMaxFileBytes;
      auto& x = layout[block];
      uint32_t length = std::min<uint64_t>(stop - block * kMaxFileBytes, kMaxFileBytes);
      x.length = std::max(x.length, length);
      x.partial |= start % kMaxFileBytes || length < kMaxFileBytes;
      start = block * kMaxFileBytes + length;
    }
  }
  if (!row.basis.small.empty() && end) layout[0].length = std::max<uint32_t>(layout[0].length, row.basis.small.size());
  for (auto& [index, ref] : row.basis.edges) {
    auto it = layout.find(index);
    if (it == layout.end() || !it->second.partial) return false;
    it->second.length = std::max(it->second.length, ref.length);
  }
  return true;
}
}  // namespace neofs::direct
