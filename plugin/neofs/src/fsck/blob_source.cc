#include "fsck/blob_source.h"

#include "format/superblock.h"
#include "protocol.h"
#include "storage/shard_names.h"

namespace neofs::fsck {
namespace {
// No append handle, even during KyteTree replay. The source must be usable
// while all owners are stopped without fencing or advancing any stream.
class Reader final : public Segment {
 public:
  Reader(const kytestore::Sdk& sdk, SegmentId id, uint64_t size) : sdk_(sdk), id_(id), size_(size) {}
  ~Reader() override {
    if (opened_) handle_.Close();
  }
  SegmentId Id() const override { return id_; }
  uint64_t Size() const override { return size_; }
  Status Append(std::string_view) override { return Error(KYTESTORE_UNSUPPORTED); }
  Status Sync() override { return Error(KYTESTORE_UNSUPPORTED); }
  Status ReadOnce(uint64_t offset, size_t n, std::string& bytes) override {
    if (!opened_) {
      auto s = sdk_.OpenBlob({id_.high, id_.low}, kytestore::BlobOpenMode::ReadOnly, handle_);
      if (!s.ok()) return s;
      opened_ = true;
    }
    bytes.resize(n);
    size_t got = 0;
    auto s = handle_.PRead(offset, bytes.data(), n, got);
    if (!s.ok()) return s;
    return got == n ? Status{} : Corrupt();
  }

 private:
  const kytestore::Sdk& sdk_;
  SegmentId id_;
  uint64_t size_;
  kytestore::BlobHandle handle_;
  bool opened_ = false;
};
}  // namespace

Status BlobSource::Stat(SegmentId id, uint64_t& size) {
  if (id.high != info_.cluster_id || kytestore_blob_namespace_id({id.high, id.low}) != info_.namespace_id)
    return Corrupt();
  kytestore::BlobStat st;
  auto s = sdk_.StatBlob({id.high, id.low}, st);
  if (!s.ok()) return s;
  if (st.capacity_bytes != info_.segment_bytes || st.replica_count != format::kReplicas || st.first_valid_offset ||
      st.used_size_bytes > st.capacity_bytes)
    return Corrupt();
  size = st.used_size_bytes;
  return {};
}

Status BlobSource::Inspect(uint16_t shard, Anchor& out) {
  kytestore_lease_state_t state{};
  auto s = sdk_.InspectLease(info_.namespace_id, ShardResource(shard), state);
  if (!s.ok()) return s;
  if (state.owner) return {KYTESTORE_BUSY, "stop all NeoFS owners before inspecting published heads"};
  out = {state.fence, {state.head.high, state.head.low}, 0};
  return out.head.low ? Stat(out.head, out.length) : Error(KYTESTORE_NOT_FOUND);
}

Status BlobSource::Inventory(uint16_t shard, std::set<SegmentId>& out) {
  const auto prefix = SegmentPrefix(shard);
  std::string after;
  for (;;) {
    kytestore::BlobListPage page;
    auto s = sdk_.ListBlobs(prefix, after, 128, page, info_.namespace_id);
    if (!s.ok()) return s;
    for (auto& entry : page.entries) {
      if (!entry.name.starts_with(prefix) || entry.name <= after) return Error(KYTESTORE_PROTOCOL_ERROR);
      after = entry.name;
      out.insert({entry.id.high, entry.id.low});
    }
    if (!page.has_more) return {};
    if (page.entries.empty()) return Error(KYTESTORE_PROTOCOL_ERROR);
  }
}

Status BlobSource::Open(SegmentId id, std::unique_ptr<Segment>& reader) {
  uint64_t size = 0;
  if (auto s = Stat(id, size); !s.ok()) return s;
  reader = std::make_unique<Reader>(sdk_, id, size);
  return {};
}
}  // namespace neofs::fsck
