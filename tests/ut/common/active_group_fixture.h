#pragma once

#include <stdexcept>

#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::meta_fixture {
// Start a public per-Group writer on an existing sealed Blob. MS A publishes changes
// while tests keep the read cache of MS B warm, including across a Group transition.
class ActiveGroupFixture {
 public:
  ActiveGroupFixture(Fixture& f, BlobId id) : f_(f) {
    SessionLease session;
    f_.SeedMutation([&](const Mutation& m) { return f_.a->CreateSession(m, "active-reader", session); });
    Decision<WriteView> result;
    f_.SeedMutation([&](const Mutation& m) { return f_.a->OpenWrite(m, id, session.session_id, result); });
    const auto& v = std::get<WriteView>(result);
    writer_.position = {v.owner, v.view.state.map_version, v.view.state.sealed_prefix_end};
    Commit(v.candidate.value());
  }

  void Checkin(size_t length) {
    writer_.tail = f_.chunks.Write(plan_, std::string(length, 'r'), ++version_);
    uint64_t confirmed = 0;
    RequireCatalogSuccess(f_.a->CheckinChunk(f_.call, writer_.position, *writer_.tail, confirmed));
    if (confirmed != plan_.blob_start + length) throw std::runtime_error("wrong confirmed test offset");
  }

  void Rotate() {
    PreparedChunkGroup next;
    f_.SeedMutation([&](const Mutation& m) {
      return f_.a->PrepareChunkGroup(m, {writer_.position, plan_.key, {}}, next);
    });
    Commit(next);
  }

  void Close() {
    Decision<AdoptedEnd> end;
    f_.SeedMutation([&](const Mutation& m) { return f_.a->CloseWriter(m, writer_, end); });
  }

  const ChunkPlan& Active() const { return plan_; }

 private:
  void Commit(const PreparedChunkGroup& group) {
    const auto units = f_.chunks.CreateUnits(group);
    CommittedChunkGroup committed;
    f_.SeedMutation([&](const Mutation& m) {
      return f_.a->CommitChunkGroup(m, {writer_, group.plan.key, group.predecessor, units}, committed);
    });
    writer_ = {{writer_.position.owner, committed.map_version, committed.old_adopted_end}};
    plan_ = committed.active;
  }

  Fixture& f_;             // Test MS pair and simulated disks.
  WriterProgress writer_;  // Position and latest evidence for the active Group.
  uint64_t version_ = 0;   // Monotonic simulated write sequence.
  ChunkPlan plan_;         // Physical bindings from the most recent successful activation.
};
}  // namespace kytestore::tests::meta_fixture
