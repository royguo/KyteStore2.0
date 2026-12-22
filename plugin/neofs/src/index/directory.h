#pragma once

#include <span>

#include "storage/journal.h"

namespace neofs {
// The sequencer owns the index and journal. The service serializes access to remote confirmations.
class Directory {
 public:
  Directory(const Config& config, Backend& backend, components::Fanout helpers = {})
      : config_(config), journal_(config, backend, std::move(helpers)), parents_(config.shard) {}
  bool Local(Inode id) const { return static_cast<uint16_t>(id) == config_.shard; }
  PublishedPrefix Prefix() const { return journal_.Prefix(); }
  // The service mutex serializes confirmation, invalidation and cache insertion.
  bool Confirmed(Inode id) { return parents_.Confirmed(id); }
  void Forget(Inode id) { parents_.Forget(id); }
  void Remember(Inode id) { parents_.Remember(id); }
  // The service verifies both remote anchors before enqueueing a request.
  void Attach(const Request& r) { parents_.Attach(r.parent, r.destination); }
  // Only whole-file reads have a tunable group size. Lookup and range gathers keep their own bounds.
  static constexpr size_t kMaxLookupItems = 2 * kMaxBatch;
  static constexpr size_t kMaxRangeItems = kMaxReadRpcItems;
  static constexpr size_t GroupLimit(Op op, uint32_t read_group_items) {
    if (op == Op::ReadRanges || op == Op::PRead) return kMaxRangeItems;
    return op == Op::Read ? read_group_items : kMaxLookupItems;
  }
  static Status GatherNames(const Config&, const Parents&, std::span<const Request* const>, std::vector<PageKey>&);
  Status ReadGroup(std::span<const Request* const> requests, Reply& reply);
  Status Commit(uint32_t mutations) { return journal_.Commit(mutations); }
  CacheUsage Usage() const { return journal_.Usage(); }
  const Stats& Counters() const { return journal_.Counters(); }

 protected:
  Status List(const Request& req, Reply& reply);
  Status RequireEmpty(Inode dir) const;
  Config config_;    // Shard and namespace identity used for admission and inode allocation.
  Journal journal_;  // Staged edits are private until Commit completes.
  Parents parents_;  // Directory inode to parent for existence checks and rename cycle prevention.
};
}  // namespace neofs
