#pragma once

#include <cassert>

#include "chunkserver/local_chunk.h"
#include "common/fault_injection.h"

namespace kytestore::tests {
// Exercise the whole store dispatch, including the single read guard. Checking
// just the backend would miss a caller splitting a list into separate requests.
inline void CheckTrimBatch(kyte::v2::local::ChunkFS& disk, const char* barrier) {
  using namespace kyte::v2::local;
  struct Journal final : ChunkLifecycle {
    uint64_t sn = 0;  // Last lifecycle record number for this local fixture.
    Result Persist(uint64_t, ChunkState& state) override {
      state.chunk_journal_sn = ++sn;
      return {};
    }
    Result PhysicalDelete(uint64_t, uint64_t) override { return {}; }
  } journal;
  LocalChunkStore store(disk);
  store.SetLifecycle(&journal);
  constexpr uint64_t id = 177, n = protocol::kReclaimClusterPages;
  const DiscardedPages batch[] = {{n - 1, n}, {3 * n - 1, 2 * n}};
  uint64_t uid = 0;
  assert(store.Create(id, {6U << 20, false}, &uid).ok());
  const std::string bytes(5 * n * kPayloadBytes, 'a');
  assert(store.Append(id, uid, 0, bytes).ok());
  assert(store.Seal(id, uid, 123).ok());

  // An error at the last barrier must also be observable when replay finds
  // only holes. BUSY leaves this replica eligible for a same-UID retry.
  for (const bool fail : {true, true, false}) {
    fault::Configure(177, {{barrier, fail ? 1000000u : 0u, 0, 1, Code::kBusy}});
    const auto result = store.TrimClusters(id, uid, batch);
    const auto stats = fault::Snapshot();
    fault::Reset();
    assert(stats.size() == 1 && stats[0].calls == 1 && stats[0].hits == fail);
    if (fail)
      assert(result.code == Code::kOutcomeUnknown && result.cause == Code::kBusy);
    else
      assert(result.ok());
    assert(!store.GetTrimReadMetrics().active);
    // Even a failed final barrier can leave all holes visible. Check the last
    // page in each run and the start of every cluster, including the second run.
    for (auto i : {n - 1, 2 * n - 2, 3 * n - 1, 4 * n - 1, 5 * n - 2}) {
      Page page{};
      assert(disk.ReadPage(id, i, page).ok() && page == Page{});
    }
    for (auto i : {n - 2, 2 * n - 1, 3 * n - 2, 5 * n - 1}) {
      std::string kept;
      assert(store.Read(id, i * kPayloadBytes, kPayloadBytes, kept).ok() && kept == std::string(kPayloadBytes, 'a'));
    }
  }
  assert(store.GetTrimReadMetrics().guards == 3);
  assert(store.Delete(id, uid).ok() && store.ReclaimDeleted(id).ok());
}
}  // namespace kytestore::tests
