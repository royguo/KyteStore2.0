#include "blob_read_batch.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include <cassert>

#include "protocol/read_sources.h"
#include "protocol/uaw_tail.h"

namespace kytestore::blob {
void BlobReadBatch::Add(const kyte::meta::ReadSlice& slice, BlobRecoveryReadPlanner::Source range) {
  const auto source = slice.Source(range.slot);
  inputs_.push_back({range, source.target, source.endpoint, source.id, source.uid, charge_.Sibling()});
}
unsigned BlobReadBatch::SubmitPreferred(uint64_t choices) {
  const auto first = inputs_.begin() + preferred_;
  const auto source = std::find_if(first, inputs_.end(), [choices](const Input& input) {
    return choices & kyte::protocol::ReadSources::Bit(input.slot);
  });
  assert(source != inputs_.end());
  if (source == first) ++preferred_;
  Submit(source - inputs_.begin());
  return source->slot;
}
void BlobReadBatch::Submit(size_t i) {
  auto& input = inputs_[i];
  const auto packet = tail_ ? ec_.stripe_size_bytes / ec_.data_units : 0;
  if (!input.charge.TryGrow(128 + input.length + 2ULL * packet)) {
    Complete({i, {KYTESTORE_OUT_OF_MEMORY, {}}, {}});
    return;
  }
  auto code = BlobExecutor::Units().Post(runtime_, [self = shared_from_this(), i](bool started) {
    if (started)
      self->Run(i);
    else
      self->Complete({i, {KYTESTORE_OUT_OF_MEMORY, {}}, {}});
  });
  if (code) Complete({i, {code, "cannot schedule shard read"}, {}});
}
void BlobReadBatch::Run(size_t i) {
  Reply reply{i, {}, {}};
  try {
    const size_t waves = (inputs_.size() + BlobExecutor::kMaxParallelUnits - 1) / BlobExecutor::kMaxParallelUnits;
    BlobDeadline scope(deadline_.Capped(deadline_.Remaining() / waves));
    BlobRpcSlots::Permit permit(slots_.get());
    {
      std::lock_guard lock(mutex_);
      if (finished_) return;
    }
    reply.status = permit.Expired() ? Status{KYTESTORE_DEADLINE_EXCEEDED, "donor read window deadline", KYTESTORE_BUSY}
                                    : Fetch(inputs_[i], reply.bytes, reply.cooling);
  } catch (const std::bad_alloc&) {
    reply.status.code = KYTESTORE_OUT_OF_MEMORY;
  } catch (...) {
    reply.status.code = KYTESTORE_INTERNAL;
  }
  Complete(std::move(reply));
}
Status BlobReadBatch::Fetch(const Input& input, std::string& bytes, bool& cooling) {
  if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
  bytes.resize(input.length);
  const kyte::meta::ReadSlice::Unit source{input.target, input.endpoint, input.chunk,
                                           input.uid,    group_,         static_cast<uint16_t>(input.slot)};
  auto status = runtime_->disks.Read(blob_, source, input.offset, bytes.data(), bytes.size(), probe_, cooling);
  if (!status.ok()) return status;
  if (input.redo) {
    std::string parity;
    if (!kyte::protocol::UawTail::Parity(bytes, *tail_, group_, ec_, input.row - ec_.data_units, parity)) {
      runtime_->disks.RejectRedoRange(source, input.offset, input.length);
      return {KYTESTORE_CRC_FAILED, "redo differs from published tail"};
    }
    bytes = std::move(parity);
  } else if (tail_) {
    bytes.resize(ec_.stripe_size_bytes / ec_.data_units, 0);
  }
  return {};
}
void BlobReadBatch::Complete(Reply reply) {
  std::lock_guard lock(mutex_);
  if (finished_) return;
  replies_[written_++] = std::move(reply);
  ready_.notify_one();
}
bool BlobReadBatch::Next(Reply& reply, uint64_t max_wait_us) {
  const auto wait = std::min(deadline_.Remaining(), max_wait_us);
  std::unique_lock lock(mutex_);
  if (!ready_.wait_for(lock, std::chrono::microseconds(wait), [&] { return read_ < written_; })) return false;
  reply = std::move(replies_[read_++]);
  return true;
}
void BlobReadBatch::Finish() {
  std::lock_guard lock(mutex_);
  finished_ = true;
}
}  // namespace kytestore::blob
#endif
