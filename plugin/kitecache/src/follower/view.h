#pragma once

#include <string>
#include <string_view>

#include "bucket/store.h"
#include "follower/follower.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore::kitecache {
// One immutable bucket head. Call Open once before sharing the view with concurrent readers.
// A refresh opens another view. Existing calls keep the old DB alive but cannot prevent remote GC.
class PublishedView final : public Follower::View {
 public:
  PublishedView(const Sdk&, const KiteCacheOptions&, const std::string& identity, uint32_t bucket,
                const BucketResources&);
  Status Open(BlobId head);
  Status Get(std::string_view key, std::string& value) const override;
  Status Exist(std::string_view key, bool& found) const override;

 private:
  const Sdk& sdk_;                    // Borrowed through destruction of this view and its native readers.
  const KiteCacheOptions options_;    // Snapshot of the instance layout and local engine settings.
  const std::string identity_;        // Formatted descriptor ID followed by a slash and the bucket number.
  const uint32_t bucket_;             // Zero-based bucket within the descriptor.
  const BucketResources& resources_;  // Instance-wide block and separated value cache, shared across refreshes.
  BucketStore store_{0};              // Read-only DB with a private Env. No admission capacity or policy CF.
};
}  // namespace kytestore::kitecache
