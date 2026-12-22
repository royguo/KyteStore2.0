#pragma once
#include "index/directory.h"
#include "raw/journal.h"

namespace neofs::test {
// Exercise the generic journal, range splits, foreign payloads and delta
// replay directly. This fixture is never linked into an owner or SDK.
class RawIndex final {
 public:
  RawIndex(const Config& config, Backend& backend, components::Fanout helpers = {})
      : config_(config), journal_(config, backend, std::move(helpers)), parents_(config.shard) {}
  bool Local(Inode id) const { return static_cast<uint16_t>(id) == config_.shard; }
  Status Open(PublishedPrefix expected = {}) { return journal_.Recover(parents_, expected); }
  PublishedPrefix Prefix() const { return journal_.Prefix(); }
  // The service mutex serializes confirmation, invalidation and cache insertion.
  bool Confirmed(Inode id) { return parents_.Confirmed(id); }
  void Forget(Inode id) { parents_.Forget(id); }
  void Remember(Inode id) { parents_.Remember(id); }
  // The service verifies both remote anchors before enqueueing a request.
  void Attach(const Request& r) { parents_.Attach(r.parent, r.destination); }
  Status ReadGroup(std::span<const Request* const> requests, Reply& reply);
  Status Commit(uint32_t mutations) { return journal_.Commit(mutations); }
  CacheUsage Usage() const { return journal_.Usage(); }
  const Stats& Counters() const { return journal_.Counters(); }

  Status Apply(const Request& req, Reply& reply);
  PageKey Locate(Inode dir, const Position& pos) const;
  Status Load(const PageKey& key, Page& page, const Changes* prefetched = nullptr);
  Status MutateMany(const Request& request, Reply& reply);
  Status Rename(const Request& req, const Changes* prefetched = nullptr);
  Status RenameMany(const Request& req, Reply& reply);

 private:
  Status List(const Request&, Reply&);
  bool Empty(Inode dir) const;
  Config config_;
  RawJournal journal_;
  Parents parents_;
};
}  // namespace neofs::test
