#pragma once

#include <array>
#include <unordered_set>

#include "sdk/io/batch.h"

namespace neofs::sdk::internal {
// Names remain caller-owned. Only one wire slice per active worker copies names.
inline constexpr size_t kRenameItemBytes = 384;
struct RenameRoute {
  uint16_t owner;  // Owner of the source name.
  bool crosses;    // The destination name belongs to another owner.
};
static_assert(sizeof(BatchResult) + sizeof(Status) + sizeof(Plan::Part) + sizeof(RenameRoute) + 144 <=
              kRenameItemBytes);

// Same-parent no-replace edits execute in order inside one private edit. For
// other modes the owner may redirect an individual pair after returning the
// rest of the batch. Drain such a request before reusing either of its names.
inline size_t IndependentPrefix(std::span<const size_t> indices, std::span<const RenameInput> moves) {
  std::unordered_set<std::string_view> seen;
  for (size_t i = 0; i < indices.size(); ++i) {
    const auto& move = moves[indices[i]];
    if (seen.contains(move.name) || seen.contains(move.target)) return i;
    seen.insert(move.name);
    seen.insert(move.target);
  }
  return indices.size();
}

// A mixed window has an ordering boundary at every cross-owner pair. A
// completely local window can still run different owners concurrently, but
// slices for the same owner must never race, even at a wire limit boundary.
inline Status RenameMany(Dispatcher& dispatcher, Op op, Inode parent, Inode dest, uint16_t shards,
                         std::span<const RenameInput> moves, std::vector<BatchResult>& out, auto call) {
  if (!IsRename(op) || !shards || moves.empty() || moves.size() > kMaxRenameBatch || !ValidDirectory(parent, shards) ||
      !ValidDirectory(dest, shards))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  std::vector<RenameRoute> routes;
  routes.reserve(moves.size());
  bool mixed = false;
  for (const auto& move : moves) {
    if (!ValidName(move.name) || !ValidName(move.target)) return Error(KYTESTORE_INVALID_ARGUMENT);
    auto owner = Route(parent, move.name, shards);
    routes.push_back({owner, owner != Route(dest, move.target, shards)});
    mixed |= routes.back().crosses;
  }

  // The SDK knows name placement but not the source type. A directory
  // changing parents may need shard zero after the local reply. Keep any
  // dependent pair in a later request so that redirect finishes first.
  auto slice_size = [&](std::span<const size_t> indices) {
    if (indices.size() < 2 || (op == Op::Rename && parent == dest)) return indices.size();
    return IndependentPrefix(indices, moves);
  };
  std::vector<BatchResult> ordered(moves.size());
  auto issue = [&](const Plan::Part& part) {
    Request req{op, parent, {}, dest};
    req.batch.reserve(part.indices.size());
    for (auto i : part.indices) req.batch.emplace_back(moves[i].name, moves[i].target);
    Reply reply;
    auto s = call(part.key, req, reply);
    if (s.code == KYTESTORE_PROTOCOL_ERROR) s = Error(KYTESTORE_OUTCOME_UNKNOWN);
    return Scatter(op, part, std::move(s), reply, ordered,
                   [&](size_t j) -> BatchItem&& { return std::move(req.batch[j]); });
  };
  Status status;
  if (mixed) {
    // Preserve the mixed-call contract: even a failed RPC is reported in its
    // original slots. Never replay a successful prefix or an ambiguous edit.
    std::array<size_t, kMaxBatch> run;
    for (size_t i = 0; i < moves.size();) {
      const auto [owner, crosses] = routes[i];
      size_t n = 1;
      run[0] = i;
      if (op == Op::Rename && !crosses) {
        while (n < run.size() && i + n < moves.size() && !routes[i + n].crosses && routes[i + n].owner == owner) {
          run[n] = i + n;
          ++n;
        }
        n = slice_size(std::span(run).first(n));
      }
      if (n == 1) {
        Reply reply;
        ordered[i].status = call(owner, Request{op, parent, moves[i].name, dest, moves[i].target}, reply);
      } else {
        issue({owner, std::span(run).first(n)});
      }
      i += n;
    }
  } else {
    Plan plan;
    for (size_t i = 0; i < routes.size(); ++i) plan.Add(routes[i].owner, i);
    auto owners = plan.Split(moves.size());
    status = dispatcher.Run(owners, [&](const Plan::Part& part) {
      Status first;
      auto remaining = part.indices;
      while (!remaining.empty()) {
        auto slice = remaining.first(std::min<size_t>(remaining.size(), kMaxBatch));
        slice = slice.first(slice_size(slice));
        auto s = issue({part.key, slice});
        if (!s.ok() && first.ok()) first = std::move(s);
        remaining = remaining.subspan(slice.size());
      }
      return first;
    });
  }
  out = std::move(ordered);
  return status;
}
}  // namespace neofs::sdk::internal
