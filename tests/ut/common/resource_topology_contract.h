#pragma once
#include <cassert>

#include "coordinator/store.h"

namespace kytestore::tests {
inline void ResourceTopologyContract(kyte::coordinator::CoordinatorStore& first,
                                     kyte::coordinator::CoordinatorStore& second) {
  using namespace kyte::coordinator::resources;
  Request read{first.cluster_id(), 6, "resource-contract"};
  Reply result;
  const auto snapshot = [&](uint64_t rev, std::string_view owner) {
    assert(second.ResourceTopology(read, result).ok() && result.revision == rev && !result.more &&
           result.entries.size() == 7);
    for (size_t i = 0; i < 7; ++i)
      assert(result.entries[i].resource == i + 1 && result.entries[i].group == (i < 4 ? "A" : owner));
  };
  assert(first.ResourceTopology(read, result).ok() && !result.revision && result.entries.empty());
  auto seed = read;
  seed.id = "seed";
  for (unsigned i = 1; i <= 7; ++i) seed.changes.push_back({i, "", i <= 4 ? "A" : "B"});
  assert(first.ResourceTopology(seed, result).ok() && result.revision == 1);
  snapshot(1, "B");
  auto batch = read;
  batch.id = "b-to-a";
  batch.revision = 1;
  batch.changes = {{5, "B", "A"}, {6, "B", "A"}, {7, "B", "A"}};
  auto wrong = batch;
  wrong.id = "bad-source";
  wrong.changes.back().from = "C";
  assert(second.ResourceTopology(wrong, result).code == Code::kConflict);
  snapshot(1, "B");
  auto future = batch;
  future.revision = 2;
  future.id = "premature";
  future.changes = {{5, "A", "X"}};
  assert(second.ResourceTopology(future, result).code == Code::kConflict);
  assert(first.ResourceTopology(batch, result).ok() && result.revision == 2);
  snapshot(2, "A");
  assert(second.ResourceTopology(future, result).code == Code::kConflict);
  auto onward = batch;
  onward.revision = 2;
  onward.id = "a-to-c";
  for (auto& c : onward.changes) {
    c.from = "A";
    c.to = "C";
  }
  assert(second.ResourceTopology(onward, result).ok() && result.revision == 3);
  assert(second.ResourceTopology(batch, result).ok() && result.revision == 2);
  auto reused = batch;
  reused.changes.front().to = "X";
  assert(first.ResourceTopology(reused, result).code == Code::kConflict);
  snapshot(3, "C");
  auto unbind = read;
  unbind.revision = 3;
  unbind.id = "unbind";
  unbind.changes = {{7, "C", ""}};
  assert(first.ResourceTopology(unbind, result).ok() && result.revision == 4);
  assert(second.ResourceTopology(read, result).ok() && result.entries.size() == 6);
  auto other = seed;
  ++other.ns;
  assert(second.ResourceTopology(other, result).ok() && result.revision == 1);
  other = seed;
  other.directory += "2";
  assert(second.ResourceTopology(other, result).ok() && result.revision == 1);
  other.cluster ^= 1;
  assert(second.ResourceTopology(other, result).code == Code::kClusterMismatch);
}
}  // namespace kytestore::tests
