#pragma once
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>

#include "kytestore/cpp/sdk.h"
#include "protocol.h"
#include "shard_routes.h"

namespace neofs::sdk::internal {
// Synchronous callers retain their bytes until the shared append, MS sync and
// NM publication finish. No caller can observe just a transport completion.
class DataWriter {
 public:
  using Send = std::function<Status(uint16_t, const Request&, Reply&)>;
  DataWriter(const kytestore::Sdk& sdk, const FilesystemInfo& fs, const ShardRoutes& routes, Send send);
  ~DataWriter();
  static bool External(const Request&);
  Status Write(uint16_t shard, const Request&, Reply&, std::span<const Inode> targets = {});
  void Statistics(ClientStats&) const;

 private:
  struct Stream;
  struct Job;
  struct Lane;
  Status Submit(uint16_t, Lane&, std::span<Job*>, bool inspect);
  Status Start(uint16_t, Lane&, uint64_t owner);
  void Release(uint16_t, Stream&);
  const kytestore::Sdk& sdk_;                                  // Same namespace and resource budget as reads.
  const FilesystemInfo& fs_;                                   // Verified superblock, immutable.
  const ShardRoutes& routes_;                                  // Cached owner only, no additional CO RPC.
  Send send_;                                                  // Metadata-only RPC through the existing peer pool.
  std::mutex mutex_;                                           // Only guards the lane map.
  std::unordered_map<uint16_t, std::shared_ptr<Lane>> lanes_;  // One FIFO per active shard.
  std::atomic<uint64_t> bytes_{0}, appends_{0}, syncs_{0}, commits_{0},
      errors_{0};  // Physical record bytes and operation counts.
  std::atomic<uint64_t> append_us_{0}, sync_us_{0}, publish_us_{0},
      metadata_{0};  // Cumulative microseconds and control bytes.
};
}  // namespace neofs::sdk::internal
