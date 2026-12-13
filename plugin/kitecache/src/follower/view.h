#pragma once

#include <shared_mutex>
#include <string>
#include <string_view>

#include "bucket/files.h"
#include "follower/follower.h"

namespace kytestore::kitecache {
// One Data CF secondary per published bucket. The shard worker is its only MANIFEST publisher.
class PublishedView final : public Follower::View {
 public:
  PublishedView(const Sdk&, const KiteCacheOptions&, const std::string& identity, uint32_t bucket,
                const BucketResources&);
  Status Open(BlobId head);
  Status CatchUp(BlobId head) override;
  Status Get(std::string_view key, std::string& value) const override;
  Status Exist(std::string_view key, bool& found) const override;

 private:
  Status Read(std::string_view key, std::string* value) const;
  const BucketResources& resources_;  // Instance-wide caches shared by all secondary instances.
  RemoteFiles files_;                 // Owns the native bindings for this private memory filesystem.
  BucketStore store_{0};              // No admission capacity or Policy CF.
  std::string current_;               // Basename of the MANIFEST being tailed by RocksDB.
  mutable std::shared_mutex gate_;    // Readers never wait for a remote catch-up or partial validation.
  bool ready_ = false;                // Only the complete confirmed Data CF may serve reads.
};
}  // namespace kytestore::kitecache
