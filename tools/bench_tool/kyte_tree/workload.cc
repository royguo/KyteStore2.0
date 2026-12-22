#include "workload.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <stdexcept>

namespace kytestore::tree::bench {
void Require(bool ok, std::string_view message) {
  if (!ok) throw std::runtime_error(std::string(message));
}
void Check(Status s) {
  if (!s.ok()) throw std::runtime_error(std::to_string(s.code) + " " + s.message);
}
static uint64_t Ordered(uint64_t value) {
  if constexpr (std::endian::native == std::endian::little) return __builtin_bswap64(value);
  return value;
}
template <class... Fields>
static std::string Number(Fields... values) {
  const std::array<uint64_t, sizeof...(values)> encoded{Ordered(values)...};
  return std::string(reinterpret_cast<const char*>(encoded.data()), encoded.size() * sizeof(uint64_t));
}
static uint64_t Decode(std::string_view v) {
  Require(v.size() == 8, "invalid u64");
  uint64_t value;
  std::memcpy(&value, v.data(), sizeof(value));
  return Ordered(value);
}
File::File(const Settings& o, Layout where)
    : layout(where), prefix("E" + Number(layout.inode)), options(o), random(o.seed), expected(o.Blocks()) {}
std::string File::Key(uint64_t block) const {
  auto key = prefix;
  auto value = Ordered(block);
  key.append(reinterpret_cast<const char*>(&value), sizeof(value));
  return key;
}
static constexpr uint64_t kStride = 4096 + 24;
struct Extent {
  uint64_t start;   // First logical block in the file.
  uint64_t blocks;  // Number of consecutive 4 KiB blocks.
  uint64_t blob;    // Seed or overwrite stream sequence in the file cluster.
  uint64_t offset;  // First data byte after the reverse header.
  static Extent Parse(const File& file, const Record& r) {
    const std::string_view v = r.value;
    Require(v.size() == 32 && r.key.starts_with(file.prefix) && Decode(v.substr(0, 8)) == file.layout.cluster,
            "invalid extent");
    return {Decode(std::string_view(r.key).substr(file.prefix.size())), Decode(v.substr(24)) / 4096,
            Decode(v.substr(8, 8)), Decode(v.substr(16, 8))};
  }
  void Put(const File& file, WriteBatch& b) const {
    b.Put(file.Key(start), Number(file.layout.cluster, blob, offset, blocks * 4096));
  }
  uint64_t At(uint64_t block) const { return offset + (block - start) * kStride; }
  uint64_t End() const { return start + blocks; }
};
void File::Seed(Tree& tree) {
  WriteBatch b;
  Extent{0, options.Blocks(), layout.initial, 24}.Put(*this, b);
  b.Put("I", Number(uint64_t(options.Blocks()) * 4096) + Number(0));
  b.Put("U1", Number(uint64_t(options.Blocks()) * kStride));
  b.Put("U2", Number(0));
  b.Put("W", Number(0));
  Check(tree.Commit(b));
  Check(tree.Checkpoint(true));
}

void File::Write(Tree& tree, uint64_t begin, uint32_t count) {
  // Physical order is append order. The last occurrence of a block wins,
  // even when earlier writes to it are in this same acknowledged prefix.
  const bool sequential = options.workload == "sequential";
  const auto blocks = options.Blocks();
  const auto window = options.window ? options.window : blocks;
  std::vector<std::pair<uint64_t, uint64_t>> updates;
  updates.reserve(count);
  for (uint64_t i = begin; i < begin + count; ++i) updates.emplace_back(sequential ? i % blocks : random() % window, i);
  Install(tree, begin, std::move(updates));
}
// Both drivers use the same ordered key layout, extent edits and atomic
// accounting. The NM replay supplies the physical ordinals from its wire frames.
void File::Install(Tree& tree, uint64_t begin, Updates updates) {
  const auto count = updates.size();
  const bool sequential = options.workload == "sequential";
  if (!std::is_sorted(updates.begin(), updates.end())) std::sort(updates.begin(), updates.end());

  // Keep one key for each distinct position. A later occurrence has a
  // larger physical offset, including a sequential batch wrapping at EOF.
  std::vector<std::string> keys;
  keys.reserve(count);
  size_t n = 0;
  for (size_t i = 0; i < updates.size(); ++i) {
    if (i + 1 < updates.size() && updates[i + 1].first == updates[i].first) continue;
    updates[n++] = updates[i];
    keys.push_back(Key(updates[i].first));
  }
  updates.resize(n);
  auto view = tree.Read();
  ReadView::Results old;
  if (n > 1 && updates.front().first + n == updates.back().first + 1) {
    Record first;
    Check(view.Floor(keys.front(), first, prefix));
    if (Extent::Parse(*this, first).End() > updates.back().first) old.emplace_back(std::move(first));
  }
  if (old.empty()) Check(view.MultiFloor(keys, old, prefix));
  WriteBatch batch;
  batch.Reserve(2 * n + 5);
  // Emit the final mutations in key order. Old starts are overwritten
  // directly, except for boundaries swallowed by a contiguous replacement.
  size_t next_run = 0;
  for (size_t i = 0; i < n;) {
    Require(i < old.size() && old[i].has_value(), "missing predecessor");
    auto run = Extent::Parse(*this, *old[i]);
    auto cursor = run.start;
    do {
      auto [block, ordinal] = updates[i];
      Require(block >= cursor && block < run.End(), "invalid old mapping");
      if (run.blob == layout.initial) ++changed;
      if (cursor < block) Extent{cursor, block - cursor, run.blob, run.At(cursor)}.Put(*this, batch);
      if (i == next_run) {
        ++next_run;
        while (next_run < n && updates[next_run].first == block + next_run - i &&
               updates[next_run].second == ordinal + next_run - i)
          ++next_run;
        Extent fresh{block, next_run - i, layout.writes, ordinal * kStride + 24};
        if (sequential && !i && block && run.start == block) {
          Record r;
          Check(view.Floor(Key(block - 1), r, prefix));
          auto prev = Extent::Parse(*this, r);
          if (prev.End() == block && prev.blob == fresh.blob && prev.At(block) == fresh.offset) {
            prev.blocks += fresh.blocks;
            fresh = prev;
          }
        }
        fresh.Put(*this, batch);
        if (fresh.start != block) batch.Delete(Key(block));
      } else if (run.start == block)
        batch.Delete(Key(block));
      cursor = block + 1;
      ++i;
    } while (i < n && updates[i].first < run.End());
    if (cursor < run.End()) Extent{cursor, run.End() - cursor, run.blob, run.At(cursor)}.Put(*this, batch);
  }
  const auto end = begin + count;
  batch.Put("I", Number(uint64_t(options.Blocks()) * 4096) + Number(end));
  batch.Put("U1", Number((options.Blocks() - changed) * kStride));
  batch.Put("U2", Number(changed * kStride));
  batch.Put("W", Number(end * kStride));
  Check(tree.Commit(batch, view.Sequence()));
  for (auto [block, ordinal] : updates) expected[block] = ordinal + 1;
}
static void VerifyBlock(const Layout& layout, const Extent& run, uint64_t block, uint64_t ordinal) {
  const auto offset = (ordinal ? ordinal - 1 : block) * kStride + 24;
  if (block < run.start || block >= run.End() || run.blob != (ordinal ? layout.writes : layout.initial) ||
      run.At(block) != offset)
    throw std::runtime_error("mapping mismatch at logical block " + std::to_string(block));
}
void File::Verify(const ReadView& view) const {
  std::string value;
  Check(view.Get("I", value));
  Require(value == Number(uint64_t(options.Blocks()) * 4096) + Number(options.ops), "incorrect inode state");
  Check(view.Get("W", value));
  Require(Decode(value) == options.ops * kStride, "incorrect acknowledged prefix");
  Check(view.Get("U1", value));
  Require(Decode(value) == (options.Blocks() - changed) * kStride, "seed accounting");
  Check(view.Get("U2", value));
  Require(Decode(value) == changed * kStride, "update accounting");
  uint64_t next = 0;
  while (next < expected.size()) {
    std::vector<Record> rows;
    Check(view.Scan(Key(next), "F", 4096, rows));
    Require(!rows.empty(), "unmapped tail");
    for (auto& row : rows) {
      auto run = Extent::Parse(*this, row);
      Require(run.start == next && run.blocks && run.End() <= expected.size(), "overlap or gap");
      for (; next < run.End(); ++next) VerifyBlock(layout, run, next, expected[next]);
    }
  }
}
void File::Read(const ReadView& view, uint32_t count) {
  std::vector<std::string> keys;
  keys.reserve(count);
  for (uint32_t i = 0; i < count; ++i) keys.push_back(Key(random() % options.Blocks()));
  ReadView::Results out;
  Check(view.MultiFloor(keys, out, prefix));
  for (size_t i = 0; i < keys.size(); ++i) {
    auto block = Decode(std::string_view(keys[i]).substr(prefix.size()));
    Require(out[i].has_value(), "unmapped block");
    VerifyBlock(layout, Extent::Parse(*this, *out[i]), block, expected[block]);
  }
}

void Names(Tree& tree, uint64_t start, uint32_t count, std::string_view action) {
  std::vector<std::string> keys;
  WriteBatch batch;
  if (action == "lookup")
    keys.reserve(count);
  else
    batch.Reserve(count * 2);
  for (uint64_t i = start; i < start + count; ++i) {
    auto name = "D" + Number(i * 11400714819323198485ull) + "sample-" + std::to_string(i);
    auto inode = "I" + Number(i);
    if (action == "create") {
      batch.Put(std::move(name), Number(i));
      batch.Put(std::move(inode), Number(16384, 1, i * 4 * kStride + 24, 4));
    } else if (action == "delete") {
      batch.Delete(std::move(name));
      batch.Delete(std::move(inode));
    } else
      keys.push_back(std::move(name));
  }
  if (action == "lookup") {
    ReadView::Results rows;
    Check(tree.Read().MultiGet(keys, rows));
    for (size_t i = 0; i < rows.size(); ++i) Require(rows[i] && Decode(rows[i]->value) == start + i, "missing name");
  } else
    Check(tree.Commit(batch));
}
}  // namespace kytestore::tree::bench
