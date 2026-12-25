#pragma once
#include <atomic>
#include <memory>

#include "format/open_layout.h"
#include "kytestore/cpp/runtime.h"
#include "sdk/io/extent_cache.h"
#include "sdk/lease/reader_releases.h"
#include "shard_routes.h"

namespace neofs::sdk::internal {
// Only this object polls NM. The peer supplies routing from its CO
// heartbeat. No foreground cache lookup contacts either control plane.
class ClientTokens {
 public:
  ClientTokens(const kytestore::BlobSdkRuntime& runtime, kytestore::PeerConnection& peer, const ShardRoutes& routes,
               uint64_t budget, TokenRenewal::Dispatch dispatch)
      : runtime_(runtime),
        peer_(peer),
        routes_(routes),
        cache_(std::make_shared<ExtentCache>(budget)),
        enabled_(budget != 0),
        renewal_([this](auto shard, auto handles, auto codes) { return Sync(shard, handles, codes); },
                 TokenRenewal::Milliseconds(kFileLeaseMs / 3), std::move(dispatch), TokenRenewal::kPoll,
                 [cache = enabled_ ? cache_ : nullptr](OpenToken key) {
                   if (cache) cache->Release(key);
                 }),
        releases_(runtime, [this](uint16_t shard, auto handles) { return CloseReaders(shard, handles); }) {}
  bool ReleaseReader(OpenToken key) { return releases_.Submit(key); }
  TokenRenewal& Opens() { return renewal_; }
  bool Live(OpenToken key) const { return renewal_.Live(key); }
  Status Start() { return renewal_.Start(runtime_); }
  uint64_t BeginOpen(uint16_t shard, uint64_t epoch) { return cache_->BeginOpen(shard, epoch); }
  void InstallOpen(uint64_t epoch, uint64_t generation, OpenToken key, const Entry& info, const OpenLayout& hint,
                   ExtentCache::Time sent, bool reopen) {
    const auto shard = static_cast<uint16_t>(key.inode);
    if (!routes_.Matches(shard, epoch)) return Forget(shard);
    cache_->InstallOpen(epoch, generation, key, info, hint, renewal_, sent, reopen);
  }
  ExtentTicket Probe(uint16_t shard, uint64_t owner, const Request&, Reply&, MissingRanges* = nullptr);
  void Learn(uint16_t shard, ExtentTicket ticket, const Request& r, const Reply& reply, uint64_t segment_bytes,
             std::span<const uint16_t> fetched) {
    cache_->Learn(shard, ticket, r, reply, segment_bytes, renewal_, fetched);
  }
  void FailedRead(uint16_t shard, const Request& r, std::span<const ReadExtent> failed) {
    if (enabled_) cache_->FailedRead(shard, r, failed);
  }
  void Reopen(Inode id) {
    if (enabled_) cache_->Edited(static_cast<uint16_t>(id), {&id, 1});
  }
  void Forget(uint16_t shard) {
    if (enabled_) cache_->Forget(shard);
  }
  struct Edit {
    uint32_t flags = 0;              // Open flags distinguish a new pin from a replacement.
    bool directory_only = false;     // Coordinator edit known not to affect regular files.
    std::span<const Inode> files{};  // Complete affected set, borrowed until Send returns.
  };
  void Edited(uint16_t shard, Op op, Edit edit, bool confirmed);
  void Statistics(ClientStats& out) const;

 private:
  Status CloseReaders(uint16_t shard, std::span<const OpenToken>);
  Status Sync(uint16_t shard, std::span<const OpenToken>, std::span<kytestore_status_t>);
  const kytestore::BlobSdkRuntime& runtime_;  // Renewal slices can execute on the shared pool.
  kytestore::PeerConnection& peer_;           // Borrowed from the enclosing SDK.
  const ShardRoutes& routes_;                 // Renewal and foreground requests must agree on the serving NM.
  std::shared_ptr<ExtentCache> cache_;        // A concurrent close can outlive the renewal worker.
  const bool enabled_;                        // False keeps descriptor renewal but disables reader polling.
  std::atomic<uint64_t> heartbeats_{0};       // All background attempts, including route failures.
  std::atomic<uint64_t> renewal_batches_{0};  // Attempts carrying descriptor tokens.
  std::atomic<uint64_t> failures_{0};         // Failed exchanges, excluding per-file results.
  TokenRenewal renewal_;                      // Joined before the grants, counters and peer disappear.
  ReaderReleases releases_;                   // Drain background closes before releasing the peer.
};
}  // namespace neofs::sdk::internal
