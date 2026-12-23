#include "storage.h"

#include "kytestore/cpp/runtime.h"
#include "protocol.h"

namespace neofs::bench {
using direct::AlignedBatch;

struct MemoryStorage::Object {
  static constexpr size_t kChunk = 1 << 20;
  SegmentId id;                     // Stable across a close and reopen.
  bool data;                        // True for aligned data records, false for the journal.
  uint64_t committed = 0;           // Absolute EOF visible to a new handle.
  std::vector<std::string> chunks;  // Fixed-size slabs avoid recopying the whole journal at capacity growth.
  std::string headers;              // Encoded reverse headers in append order, payload bytes are zero.
};

class MemoryStorage::Handle final : public Segment {
 public:
  Handle(std::shared_ptr<Object> object, MemoryStorage& backend)
      : object_(std::move(object)), backend_(backend), size_(object_->committed) {}
  SegmentId Id() const override { return object_->id; }
  uint64_t Size() const override { return size_; }
  Status Append(std::string_view bytes) override {
    if (object_->data) {
      if (bytes.size() % AlignedBatch::kStride) return Error(KYTESTORE_INVALID_ARGUMENT);
      object_->headers.resize(size_ / AlignedBatch::kStride * kDataHeader);
      while (!bytes.empty()) {
        object_->headers.append(bytes.substr(0, kDataHeader));
        size_ += AlignedBatch::kStride;
        bytes.remove_prefix(AlignedBatch::kStride);
      }
      return {};
    }
    Delay(backend_.delay_.append_us);
    if (backend_.fault_ == Fault::Append) {
      backend_.fault_ = Fault::None;
      return Error(KYTESTORE_IO_ERROR);
    }
    while (!bytes.empty()) {
      const size_t i = size_ / Object::kChunk, offset = size_ % Object::kChunk;
      if (i == object_->chunks.size()) object_->chunks.emplace_back().reserve(Object::kChunk);
      auto& chunk = object_->chunks.at(i);
      chunk.resize(offset);
      auto part = bytes.substr(0, Object::kChunk - offset);
      chunk.append(part);
      bytes.remove_prefix(part.size());
      size_ += part.size();
    }
    return {};
  }
  Status Sync() override {
    if (!object_->data) Delay(backend_.delay_.sync_us);
    object_->committed = size_;
    if (!object_->data && backend_.fault_ == Fault::LostSync) {
      backend_.fault_ = Fault::None;
      return Error(KYTESTORE_OUTCOME_UNKNOWN);
    }
    return {};
  }
  Status ReadOnce(uint64_t offset, size_t length, std::string& out) override {
    if (offset > object_->committed || length > object_->committed - offset) return Error(KYTESTORE_IO_ERROR);
    out.clear();
    out.reserve(length);
    const auto stride = object_->data ? AlignedBatch::kStride : Object::kChunk;
    while (length) {
      const auto i = offset / stride, within = offset % stride;
      const auto n = std::min<size_t>(length, stride - within);
      if (object_->data) {
        const size_t header = within < kDataHeader ? std::min<size_t>(n, kDataHeader - within) : 0;
        if (header) out.append(object_->headers, i * kDataHeader + within, header);
        out.append(n - header, '\0');
      } else {
        out.append(object_->chunks.at(i), within, n);
      }
      offset += n;
      length -= n;
    }
    return {};
  }

 private:
  static void Delay(uint32_t us) {
    if (us && kytestore::BlobSdkEvent{}.WaitFor(std::chrono::microseconds(us)).code != KYTESTORE_DEADLINE_EXCEEDED)
      throw std::runtime_error("delay timer failed");
  }
  std::shared_ptr<Object> object_;  // Pinned across head replacement.
  MemoryStorage& backend_;          // Owned by the per-shard backend.
  uint64_t size_;                   // Local EOF, including pending appends.
};

Status MemoryStorage::Open(SegmentId id, std::unique_ptr<Segment>& out) {
  auto it = objects_.find(id);
  if (it == objects_.end()) return Error(KYTESTORE_NOT_FOUND);
  out = std::make_unique<Handle>(it->second, *this);
  return {};
}
Status MemoryStorage::Previous(std::unique_ptr<Segment>& out) { return head_.low ? Open(head_, out) : Status{}; }
Status MemoryStorage::New(bool data, std::unique_ptr<Segment>& out) {
  auto object = std::make_shared<Object>();
  object->id = {1, (uint64_t(shard_) << 48) | ++next_};
  object->data = data;
  objects_[object->id] = object;
  return Open(object->id, out);
}
Status MemoryStorage::Create(std::unique_ptr<Segment>& out) { return New(false, out); }
Status MemoryStorage::CreateData(std::unique_ptr<Segment>& out) { return New(true, out); }
Status MemoryStorage::PublishHead(Segment& candidate, const std::set<SegmentId>& keep) {
  head_ = candidate.Id();
  std::erase_if(objects_, [&](const auto& item) { return item.first != head_ && !keep.contains(item.first); });
  return {};
}
}  // namespace neofs::bench
