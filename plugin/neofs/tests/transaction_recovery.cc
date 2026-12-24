// Six independent shards. Faults only affect participant messages. Each
// service reopens its own published journal, including the coordinator.
#include <algorithm>
#include <array>
#include <functional>
#include <memory>
#include <string_view>
#include <utility>

#include "memory.h"
#include "server/service.h"
#include "transaction/authority.h"

namespace neofs::test {
namespace {
constexpr uint16_t kShards = 6;
std::string Name(uint16_t id, std::string stem) {
  while (Route(kRoot, stem, kShards) != id) stem.push_back('x');
  return stem;
}

class Owners {
 public:
  Owners() {
    for (uint16_t id = 0; id < kShards; ++id) Restart(id);
  }

  void Restart(uint16_t id) {
    services_[id].reset();
    Config config;
    config.shard = id;
    config.options.shard_count = kShards;
    services_[id] = std::make_unique<Service>(config, media_[id]);
    OK(services_[id]->Start(id + 1, {}, [&](uint16_t to, const Request& req, Reply& reply) {
      if (to == offline) return Error(KYTESTORE_UNAVAILABLE);
      if (to == 3 || to == 5) ++independent_calls;
      auto status = Invoke(to, req, reply);
      if (after) after(to, req);
      return to == offline ? Error(KYTESTORE_OUTCOME_UNKNOWN) : status;
    }));
  }
  Status Invoke(uint16_t id, const Request& req, Reply& out) {
    std::string bytes;
    if (req.op == Op::Transaction && id == stale) return fence_.Check(2, 42, {}, 1, 41);
    auto s = services_[id]->Handle(EncodeRequest(req), bytes, req.op == Op::Transaction);
    return s.ok() ? DecodeReply(bytes, out, BatchLimit(req.op), req.op == Op::ReadRanges) : s;
  }
  Status Edit(const Request& req) {
    Reply out;
    return Invoke(0, {Op::Coordinate, kRoot, "", 0, EncodeRequest(req)}, out);
  }
  Reply Local(uint16_t id, const Request& req, int code = KYTESTORE_OK) {
    Reply out;
    auto s = Invoke(id, req, out);
    if (s.code != code)
      std::fprintf(stderr, "shard=%u op=%u name=%s got=%d expected=%d\n", id, unsigned(req.op), req.name.c_str(),
                   s.code, code);
    CHECK(s.code == code);
    return out;
  }
  Faults& Journal() { return media_[0].faults; }
  Status Recover() { return services_[0]->Maintain(); }
  uint16_t offline = kShards;
  uint16_t stale = kShards;
  unsigned independent_calls = 0;
  std::function<void(uint16_t, const Request&)> after;

 private:
  transaction::CoordinatorFence fence_;  // Simulates a delayed participant topology update.
  std::array<Memory, kShards> media_;
  std::array<std::unique_ptr<Service>, kShards> services_;
};

// A reply lost after the first or last participant is durable. Hold that
// participant offline through two coordinator restarts. A new edit must
// neither steal its serial nor inherit a successful or ambiguous result.
void Interrupted(Phase cut, uint16_t lost, Op op) {
  Owners p;
  const auto src = Name(2, "src"), dst = Name(4, "target"), x = Name(3, "x"), y = Name(5, "y");
  const auto original = p.Local(2, {Op::Create, kRoot, src, 0, "original"}).entries.at(0).inode;
  const auto other = p.Local(3, {Op::Create, kRoot, x, 0, "other"}).entries.at(0).inode;
  if (op == Op::Replace) p.Local(4, {Op::Create, kRoot, dst, 0, "old"});
  const Request move{op, kRoot, src, kRoot, dst};
  const Request unrelated{Op::Rename, kRoot, x, kRoot, y};
  Request late;
  p.after = [&](uint16_t id, const Request& req) {
    if (id == lost && req.limit == unsigned(cut)) {
      late = req;
      p.offline = lost;
    }
  };
  const bool committed = cut != Phase::Prepare;
  auto s = p.Edit(move);
  CHECK(p.offline == lost && s.code == (committed ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_UNAVAILABLE));
  p.after = {};
  NamespaceEdit m;
  CHECK(m.Decode(late.data, kShards) && EditSlot(m.serial) == 0 && m.source == original);
  CHECK(m.state == (committed ? Decision::Committed : Decision::Preparing));
  for (int i = 0; i < 2; ++i) {
    p.Restart(0);
    CHECK(p.Recover().code == KYTESTORE_UNAVAILABLE);
    // Characterize today's single slot. A failed attempt must not reach
    // either unrelated shard. Revisit the availability assertion if the
    // coordinator starts assigning independent slots to these edits.
    CHECK(p.Edit(unrelated).code == KYTESTORE_UNAVAILABLE);
    CHECK(p.independent_calls == 0);
    CHECK(p.Local(3, {Op::Read, kRoot, x}).data == "other");
    p.Local(5, {Op::Lookup, kRoot, y}, KYTESTORE_NOT_FOUND);
  }
  p.Restart(2);
  p.Restart(4);
  p.offline = kShards;
  OK(p.Recover());
  OK(p.Recover());
  OK(p.Edit(unrelated));
  CHECK(p.Local(5, {Op::Lookup, kRoot, y}).entries.at(0).inode == other);
  p.Local(3, {Op::Lookup, kRoot, x}, KYTESTORE_NOT_FOUND);
  // Re-deliver the old phase after participant recovery. A duplicate
  // committed Apply/Release is a no-op, a late Prepare must be rejected.
  Reply ignored;
  s = p.Invoke(lost, late, ignored);
  CHECK(s.code == (committed ? KYTESTORE_OK : KYTESTORE_CONFLICT));
  p.Restart(0);
  p.Restart(2);
  p.Restart(4);
  OK(p.Recover());
  if (!committed || op == Op::Link) {
    auto e = p.Local(2, {Op::Lookup, kRoot, src}).entries.at(0);
    CHECK(e.inode == original && e.nlink == (committed ? 2u : 1u));
    CHECK(p.Local(2, {Op::Read, kRoot, src}).data == "original");
  } else {
    p.Local(2, {Op::Lookup, kRoot, src}, KYTESTORE_NOT_FOUND);
  }
  if (committed) {
    CHECK(p.Local(4, {Op::Lookup, kRoot, dst}).entries.at(0).inode == original);
  } else if (op == Op::Replace) {
    CHECK(p.Local(4, {Op::Read, kRoot, dst}).data == "old");
  } else {
    p.Local(4, {Op::Lookup, kRoot, dst}, KYTESTORE_NOT_FOUND);
  }
}

// Failure of the same coordinator barrier with two different durable
// prefixes. Only the recovered decision can tell them apart.
void LostDecision(bool durable) {
  Owners p;
  const auto src = Name(2, "first"), dst = Name(4, "alias");
  const auto id = p.Local(2, {Op::Create, kRoot, src, 0, "bytes"}).entries.at(0).inode;
  bool armed = false, fired = false;
  p.after = [&](uint16_t to, const Request& req) {
    if (to != 4 || req.limit != unsigned(Phase::Prepare)) return;
    CHECK(!armed);
    armed = true;
    auto fail_once = [&] { return std::exchange(fired, true) ? Status{} : Error(KYTESTORE_OUTCOME_UNKNOWN); };
    if (durable)
      p.Journal().after_sync = fail_once;
    else
      p.Journal().before_append = [fail_once](SegmentId, uint64_t) { return fail_once(); };
  };
  CHECK(p.Edit({Op::Link, kRoot, src, kRoot, dst}).code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(armed && fired);
  p.after = {};
  p.Journal().before_append = {};
  p.Journal().after_sync = {};
  for (unsigned n = 0; n < 2; ++n) {
    p.Restart(0);
    p.Restart(2);
    p.Restart(4);
    OK(p.Recover());
    auto old = p.Local(2, {Op::Lookup, kRoot, src}).entries.at(0);
    CHECK(old.inode == id && old.nlink == (durable ? 2u : 1u));
    if (durable)
      CHECK(p.Local(4, {Op::Lookup, kRoot, dst}).entries.at(0).inode == id);
    else
      p.Local(4, {Op::Lookup, kRoot, dst}, KYTESTORE_NOT_FOUND);
  }
}

// Distinguish an occupied gate (no attempt at recovery) from a free
// gate with a durable pending edit, and from a participant-wide lock.
void Scope() {
  Owners p;
  const auto src = Name(2, "active"), dst = Name(4, "next"), x = Name(3, "independent"), y = Name(5, "new");
  const auto neighbor = Name(2, "neighbor");
  p.Local(2, {Op::Create, kRoot, src});
  p.Local(2, {Op::Create, kRoot, neighbor, 0, "intact"});
  p.Local(3, {Op::Create, kRoot, x, 0, "free"});
  bool active = false;
  const Request other{Op::Link, kRoot, x, kRoot, y};
  auto blocked = [&] {
    p.Local(2, {Op::Read, kRoot, neighbor}, KYTESTORE_UNAVAILABLE);
    p.Local(2, {Op::Write, kRoot, neighbor, 0, "must not be applied"}, KYTESTORE_UNAVAILABLE);
    p.Local(2, {Op::Stats});
    CHECK(p.Local(3, {Op::Read, kRoot, x}).data == "free");
    CHECK(p.Edit(other).code == KYTESTORE_UNAVAILABLE);
    CHECK(p.independent_calls == 0);
  };
  p.after = [&](uint16_t to, const Request& r) {
    if (to == 2 && r.limit == unsigned(Phase::Prepare)) {
      CHECK(!active);
      active = true;
      blocked();
    }
    if (to == 4 && r.limit == unsigned(Phase::Apply)) p.offline = 4;
  };
  CHECK(p.Edit({Op::Rename, kRoot, src, kRoot, dst}).code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(active);
  p.after = {};
  blocked();
  p.Restart(0);
  p.Restart(2);
  blocked();
  p.offline = kShards;
  OK(p.Recover());
  CHECK(p.Local(2, {Op::Read, kRoot, neighbor}).data == "intact");
  OK(p.Edit(other));
  CHECK(p.Local(3, {Op::Lookup, kRoot, x}).entries.at(0).nlink == 2);
}

// Reverse control. An interrupted deletion in a nonzero slot must
// leave Slot 0 and other removal slots usable through a cold open.
void PendingRemoval() {
  Owners p;
  auto a = Name(2, "first"), b = Name(4, "remove"), x = Name(3, "other"), y = Name(5, "second");
  p.Local(2, {Op::Create, kRoot, a, 0, "first"});
  p.Local(3, {Op::Create, kRoot, x, 0, "other"});
  OK(p.Edit({Op::Link, kRoot, a, kRoot, b}));
  size_t pending = 0, independent = 0;
  p.after = [&](uint16_t id, const Request& req) {
    if (req.limit != unsigned(Phase::Apply)) return;
    NamespaceEdit m;
    CHECK(m.Decode(req.data, kShards));
    if (m.edit.name == b && id == 4) {
      pending = EditSlot(m.serial);
      p.offline = 4;
    } else if (m.edit.name == y)
      independent = EditSlot(m.serial);
  };
  CHECK(p.Edit({Op::Unlink, kRoot, b}).code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(pending != 0);
  p.Restart(0);
  CHECK(p.Recover().code == KYTESTORE_UNAVAILABLE);
  OK(p.Edit({Op::Link, kRoot, x, kRoot, y}));
  OK(p.Edit({Op::Unlink, kRoot, y}));
  CHECK(independent && independent != pending);
  CHECK(p.Local(3, {Op::Lookup, kRoot, x}).entries.at(0).nlink == 1);
  p.after = {};
  p.offline = kShards;
  OK(p.Recover());
  CHECK(p.Local(2, {Op::Lookup, kRoot, a}).entries.at(0).nlink == 1);
  p.Local(4, {Op::Lookup, kRoot, b}, KYTESTORE_NOT_FOUND);
}

// Use four different parents and two disjoint participant sets. Leave
// only Release outstanding, so even the source shard is serving ordinary
// file requests. The failure below is at the coordinator, not a shared
// directory or a participant admission gate.
void DistinctParents() {
  Owners p;
  auto dir = [&](uint16_t id) {
    return p.Local(id, {Op::Mkdir, kRoot, Name(id, "parent" + std::to_string(id))}).entries.at(0).inode;
  };
  const auto a = dir(2), b = dir(4), c = dir(3), d = dir(5);
  CHECK(Route(a, "a", kShards) == 2 && Route(b, "b", kShards) == 4);
  CHECK(Route(c, "c", kShards) == 3 && Route(d, "d", kShards) == 5);
  p.Local(2, {Op::Create, a, "a"});
  p.Local(2, {Op::Create, a, "sibling", 0, "live"});
  const auto other = p.Local(3, {Op::Create, c, "c", 0, "other"}).entries.at(0).inode;
  p.after = [&](uint16_t id, const Request& req) {
    if (id == 4 && req.limit == unsigned(Phase::Release)) p.offline = id;
  };
  CHECK(p.Edit({Op::Rename, a, "a", b, "b"}).code == KYTESTORE_OUTCOME_UNKNOWN);
  p.after = {};
  p.Restart(0);
  p.Restart(2);
  CHECK(p.Local(2, {Op::Read, a, "sibling"}).data == "live");
  for (auto op : {Op::Rename, Op::Replace, Op::Link}) {
    CHECK(p.Edit({op, c, "c", d, "d"}).code == KYTESTORE_UNAVAILABLE);
    CHECK(!p.independent_calls);
    p.Local(5, {Op::Lookup, d, "d"}, KYTESTORE_NOT_FOUND);
    CHECK(p.Local(3, {Op::Read, c, "c"}).data == "other");
  }
  p.offline = kShards;
  OK(p.Recover());
  OK(p.Edit({Op::Rename, c, "c", d, "d"}));
  CHECK(p.Local(5, {Op::Lookup, d, "d"}).entries.at(0).inode == other);
}

// A lost Apply response may be returned while finishing the old
// decision on behalf of another caller. The caller's operation never
// reached either of its participants. Do not silently interpret this as
// an ambiguous decision about the new operation.
void LostRepeatedApply() {
  Owners p;
  const auto src = Name(2, "original"), dst = Name(4, "moved"), x = Name(3, "outside"), y = Name(5, "other");
  const auto inode = p.Local(2, {Op::Create, kRoot, src, 0, "bytes"}).entries.at(0).inode;
  p.Local(3, {Op::Create, kRoot, x, 0, "untouched"});
  unsigned losses = 0;
  p.after = [&](uint16_t id, const Request& req) {
    if (id == 4 && req.limit == unsigned(Phase::Apply)) {
      ++losses;
      p.offline = id;
    }
  };
  CHECK(p.Edit({Op::Rename, kRoot, src, kRoot, dst}).code == KYTESTORE_OUTCOME_UNKNOWN);
  p.offline = kShards;
  const Request unrelated{Op::Rename, kRoot, x, kRoot, y};
  auto second = p.Edit(unrelated);
  p.offline = kShards;
  CHECK(losses == 2 && p.independent_calls == 0);
  // Same source, distinct destination. This proposal also never ran.
  CHECK(p.Edit({Op::Rename, kRoot, src, kRoot, y}).code == KYTESTORE_BUSY);
  p.offline = kShards;
  p.after = {};
  CHECK(losses == 3 && p.independent_calls == 0);
  CHECK(second.code == KYTESTORE_BUSY);
  std::fprintf(stderr, "Repeated Apply receipt lost. New request status=%s, new participant calls=%u\n",
               kytestore_status_label(second.code), p.independent_calls);
  p.Restart(0);
  OK(p.Recover());
  p.Local(2, {Op::Lookup, kRoot, src}, KYTESTORE_NOT_FOUND);
  CHECK(p.Local(4, {Op::Read, kRoot, dst}).entries.at(0).inode == inode);
  Request read{Op::Read, inode, dst};
  read.direct = true;
  CHECK(p.Local(2, read).data == "bytes");
  CHECK(p.Local(3, {Op::Read, kRoot, x}).data == "untouched");
  p.Local(5, {Op::Lookup, kRoot, y}, KYTESTORE_NOT_FOUND);
  OK(p.Edit(unrelated));
}

// A coordinator can be ready before either participant has refreshed
// its local route. Keep the request and files identical across the two
// attempts. Never allow a mismatched grant to change participant state.
void HandoffProbe() {
  Owners p;
  const auto src = Name(2, "probe"), dst = Name(4, "exists");
  p.Local(2, {Op::Create, kRoot, src, 0, "first"});
  p.Local(4, {Op::Create, kRoot, dst, 0, "second"});
  const Request collision{Op::Rename, kRoot, src, kRoot, dst};
  CHECK(p.Edit(collision).code == KYTESTORE_ALREADY_EXISTS);
  for (uint16_t id : {2, 4}) {
    p.stale = id;
    auto s = p.Edit(collision);
    std::fprintf(stderr, "Unrecognized coordinator at participant %u. Inspect status=%s\n", id,
                 kytestore_status_label(s.code));
    CHECK(s.code == KYTESTORE_UNAVAILABLE);
    p.stale = kShards;
    CHECK(p.Edit(collision).code == KYTESTORE_ALREADY_EXISTS);
    CHECK(p.Local(2, {Op::Read, kRoot, src}).data == "first");
    CHECK(p.Local(4, {Op::Read, kRoot, dst}).data == "second");
  }
}

void IndependentRemoval() {
  Owners p;
  auto a = Name(2, "link"), b = Name(4, "remote"), c = Name(3, "pending"), d = Name(5, "new");
  p.Local(2, {Op::Create, kRoot, a, 0, "payload"});
  OK(p.Edit({Op::Link, kRoot, a, kRoot, b}));
  p.Local(3, {Op::Create, kRoot, c});
  p.after = [&](uint16_t id, const Request& r) {
    if (id == 5 && r.limit == unsigned(Phase::Apply)) p.offline = id;
  };
  CHECK(p.Edit({Op::Rename, kRoot, c, kRoot, d}).code == KYTESTORE_OUTCOME_UNKNOWN);
  p.after = {};
  p.Restart(0);
  CHECK(p.Recover().code == KYTESTORE_UNAVAILABLE);
  OK(p.Edit({Op::Unlink, kRoot, b}));
  CHECK(p.Local(2, {Op::Lookup, kRoot, a}).entries.at(0).nlink == 1);
  p.Local(4, {Op::Lookup, kRoot, b}, KYTESTORE_NOT_FOUND);
  p.offline = kShards;
  OK(p.Recover());
  p.Local(5, {Op::Lookup, kRoot, d});
}
}  // namespace
// A single observer first looks up the removed binding, then the
// surviving inode. BUSY is safe during the transition. NOT_FOUND
// followed by the original link count has no consistent ordering.
bool UnlinkVisibility() {
  Owners p;
  const auto a = Name(2, "live"), b = Name(4, "alias");
  const auto inode = p.Local(2, {Op::Create, kRoot, a, 0, "kept"}).entries.at(0).inode;
  OK(p.Edit({Op::Link, kRoot, a, kRoot, b}));
  CHECK(p.Local(2, {Op::Lookup, kRoot, a}).entries.at(0).nlink == 2);
  const auto sibling = Name(4, "neighbor");
  p.Local(4, {Op::Create, kRoot, sibling, 0, "other"});
  bool observed = false, consistent = true;
  p.after = [&](uint16_t id, const Request& req) {
    if (id != 4 || req.limit != unsigned(Phase::Apply)) return;
    CHECK(!std::exchange(observed, true));
    // A name lookup, grouped read and directory listing must agree.
    // Unrelated rows in the same batch must still be usable.
    p.Local(4, {Op::List, kRoot, "", 0, "", 8}, KYTESTORE_BUSY);
    p.Local(4, {Op::Read, kRoot, b}, KYTESTORE_BUSY);
    p.Local(4, {Op::OpenFile, kRoot, b, 0, "", kOpenReader}, KYTESTORE_BUSY);
    for (auto op : {Op::Lookup, Op::Read}) {
      Request group{op, kRoot};
      group.batch = {{b}, {sibling}};
      auto rows = p.Local(4, group).results;
      CHECK(rows.size() == 2 && rows[0].status.code == KYTESTORE_BUSY && rows[1].status.ok());
      if (op == Op::Read) CHECK(rows[1].data == "other");
    }
    Request ranges{Op::ReadRanges, kRoot};
    ranges.batch = {{b, RangeSpec(0, 2)}, {sibling, RangeSpec(1, 2)}};
    auto rows = p.Local(4, ranges).results;
    CHECK(rows.size() == 2 && rows[0].status.code == KYTESTORE_BUSY && rows[1].status.ok());
    CHECK(rows[1].data == "th");
    Reply removed, surviving;
    auto missing = p.Invoke(4, {Op::Lookup, kRoot, b}, removed);
    auto remaining = p.Invoke(2, {Op::Lookup, kRoot, a}, surviving);
    auto transient = [](const auto& s) { return s.code == KYTESTORE_BUSY || s.code == KYTESTORE_UNAVAILABLE; };
    CHECK(missing.code == KYTESTORE_NOT_FOUND || transient(missing));
    CHECK(remaining.ok() || transient(remaining));
    if (!remaining.ok()) return;
    const auto& e = surviving.entries.at(0);
    CHECK(e.inode == inode && (e.nlink == 1 || e.nlink == 2));
    consistent = missing.code != KYTESTORE_NOT_FOUND || e.nlink == 1;
    std::fprintf(stderr, "After name Apply, before inode Apply. Removed lookup=%s, surviving nlink=%u\n",
                 kytestore_status_label(missing.code), e.nlink);
  };
  OK(p.Edit({Op::Unlink, kRoot, b}));
  p.after = {};
  CHECK(observed);
  for (auto id : {0, 2, 4}) p.Restart(id);
  OK(p.Recover());
  p.Local(4, {Op::Lookup, kRoot, b}, KYTESTORE_NOT_FOUND);
  CHECK(p.Local(2, {Op::Lookup, kRoot, a}).entries.at(0).nlink == 1);
  CHECK(p.Local(2, {Op::Read, kRoot, a}).data == "kept");
  return consistent;
}

// An OK result must survive every restart order, even if a later transaction
// reuses its slot and a peer redelivers all old messages in reverse order.
static void Acknowledged() {
  std::array<uint16_t, 3> order{0, 2, 4};
  do {
    Owners p;
    const auto a = Name(2, "first"), b = Name(4, "second");
    const std::string payload(4096, 'A'), replacement(4096, 'B');
    auto first = p.Local(2, {Op::Create, kRoot, a, 0, payload}).entries.at(0).inode;
    std::vector<std::pair<uint16_t, Request>> old;
    p.after = [&](uint16_t id, const Request& cmd) {
      if (cmd.limit >= unsigned(Phase::Prepare) && cmd.limit <= unsigned(Phase::Release)) old.emplace_back(id, cmd);
    };
    auto restart = [&] {
      for (auto id : order) p.Restart(id);
      OK(p.Recover());
      OK(p.Recover());
    };
    OK(p.Edit({Op::Link, kRoot, a, kRoot, b}));
    restart();
    CHECK(p.Local(4, {Op::Lookup, kRoot, b}).entries.at(0).inode == first);
    CHECK(p.Local(2, {Op::Lookup, kRoot, a}).entries.at(0).nlink == 2);
    OK(p.Edit({Op::Unlink, kRoot, b}));
    p.after = {};
    restart();
    p.Local(4, {Op::Lookup, kRoot, b}, KYTESTORE_NOT_FOUND);
    CHECK(p.Local(2, {Op::Lookup, kRoot, a}).entries.at(0).nlink == 1);
    CHECK(p.Local(2, {Op::Read, kRoot, a}).data == payload);
    const auto second = p.Local(4, {Op::Create, kRoot, b, 0, replacement}).entries.at(0).inode;
    OK(p.Edit({Op::Replace, kRoot, b, kRoot, a}));
    restart();
    CHECK(old.size() == 12);
    for (auto it = old.rbegin(); it != old.rend(); ++it) {
      Reply out;
      auto s = p.Invoke(it->first, it->second, out);
      CHECK(s.ok() || s.code == KYTESTORE_CONFLICT);
    }
    restart();
    p.Local(4, {Op::Lookup, kRoot, b}, KYTESTORE_NOT_FOUND);
    CHECK(p.Local(2, {Op::Lookup, kRoot, a}).entries.at(0).inode == second);
    Request read{Op::Read, second, a};
    read.direct = true;
    auto r = p.Local(4, read);
    CHECK(r.data == replacement);
    read.op = Op::Lookup;
    auto stat = p.Local(4, read);
    CHECK(stat.entries.size() == 1 && stat.entries[0].nlink == 1 && stat.entries[0].size == replacement.size());
  } while (std::next_permutation(order.begin(), order.end()));
}

void Transactions() {
  Acknowledged();
  for (auto op : {Op::Rename, Op::Replace, Op::Link})
    for (auto cut : {Phase::Prepare, Phase::Apply, Phase::Release})
      for (uint16_t lost : {2, 4}) Interrupted(cut, lost, op);
  DistinctParents();
  HandoffProbe();
  LostRepeatedApply();
  IndependentRemoval();
  PendingRemoval();
  Scope();
  LostDecision(false);
  LostDecision(true);
}
}  // namespace neofs::test
int main(int argc, char** argv) {
  if (argc == 2 && std::string_view(argv[1]) == "--visibility") return neofs::test::UnlinkVisibility() ? 0 : 1;
  CHECK(argc == 1);
  neofs::test::Transactions();
}
