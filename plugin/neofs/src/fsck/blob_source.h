#pragma once

#include "fsck/check.h"
#include "kytestore/cpp/sdk.h"

namespace neofs::fsck {
class BlobSource final : public Source {
 public:
  BlobSource(const kytestore::Sdk& sdk, const FilesystemInfo& info) : sdk_(sdk), info_(info) {}
  Status Inspect(uint16_t shard, Anchor& out) override;
  Status Inventory(uint16_t shard, std::set<SegmentId>& out) override;
  Status Open(SegmentId id, std::unique_ptr<Segment>& reader) override;

 private:
  Status Stat(SegmentId id, uint64_t& size);
  const kytestore::Sdk& sdk_;
  const FilesystemInfo& info_;
};
}  // namespace neofs::fsck
