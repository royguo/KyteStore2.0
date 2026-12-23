#pragma once

#include <array>
#include <mutex>
#include <span>

#include "kytestore/cpp/runtime.h"
#include "protocol.h"
#include "storage/append.h"

namespace neofs::sdk::internal {
// One caller owns the outputs and waits on its current Photon worker.
// A rejected submit has no callback. An accepted one may complete inline.
// Drain even when a later submission throws, before releasing borrowed memory.
class BlobIo final : public kytestore::BlobCompletion {
 public:
  ~BlobIo() override {
    if (accepted_) Wait();
  }
  bool Start(auto submit) {
    auto s = submit(static_cast<kytestore::BlobCompletion&>(*this));
    accepted_ = s.ok();
    if (!accepted_) status_ = std::move(s);
    return accepted_;
  }
  Status Wait() {
    if (accepted_) {
      std::unique_lock lock(mutex_);
      ready_.wait(lock, [&] { return done_; });
      accepted_ = false;
    }
    return std::move(status_);
  }

 private:
  void Done(Status s) noexcept override {
    std::lock_guard lock(mutex_);
    status_ = std::move(s);
    done_ = true;
    ready_.notify_all();
  }
  std::mutex mutex_;                   // Protect callback state through the last notification.
  kytestore::BlobSdkCondition ready_;  // Suspend a coroutine, never the runtime thread.
  bool accepted_ = false;              // Set and consumed only by the submitting coroutine.
  bool done_ = false;                  // Both inline and delayed completions set this once.
  Status status_;                      // Immediate rejection or final IO status.
};

// A dispatcher lane owns the output and yields until the callback. Blob
// admission still applies to every physical CS RPC, including split reads.
inline Status ReadRangesAsync(auto& handle, std::span<kytestore::BlobReadRange> ranges) {
  if (ranges.empty() || ranges.size() > KYTESTORE_BLOB_MAX_READ_RANGES) return Error(KYTESTORE_INVALID_ARGUMENT);
  BlobIo io;
  io.Start([&](auto& done) {
    if (ranges.size() != 1) return handle.MultiPReadAsync(ranges.data(), ranges.size(), done);
    auto& r = ranges.front();
    return handle.PReadAsync(r.offset, r.buffer, r.length, r.bytes_read, done);
  });
  return io.Wait();
}

// Only the ordinary copy-on-write path can replan a rejected append.
// A closed cached Blob says nothing about the file token. No PublishData
// has run, so the existing conflict loop may discard this handle and
// re-inspect the inode once. Never translate an NM or durable-stream error.
inline Status OrdinaryAppendStatus(Status status, uint64_t begin, bool replanned) {
  if (status.code == KYTESTORE_CLOSED && status.cause_code == KYTESTORE_OK && begin && !replanned)
    return {KYTESTORE_CONFLICT, "cached Data Blob writer closed before publication", KYTESTORE_CLOSED};
  return status;
}

// All slices refer to complete ordered writes to one handle. Only an
// isolated first append may retry a definitive placement failure. Replaying
// any part of a window could put a later record before its predecessor.
inline constexpr size_t kAppendWindow = 4;
inline Status AppendOrdered(uint64_t begin, std::span<const std::string_view> slices, auto submit) {
  if (slices.empty() || slices.size() > kAppendWindow) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (slices.size() == 1) {
    return AppendAt(begin, slices.front().size(), [&](auto& out) {
      BlobIo io;
      io.Start([&](auto& done) { return submit(slices.front(), out, done); });
      return io.Wait();
    });
  }
  std::array<kytestore::BlobAppendResult, kAppendWindow> results{};
  std::array<BlobIo, kAppendWindow> io;
  size_t n = 0;
  while (n < slices.size()) {
    const auto i = n++;
    if (!io[i].Start([&](auto& done) { return submit(slices[i], results[i], done); })) break;
  }
  Status first;
  bool appended = false;
  for (size_t i = 0; i < n; ++i) {
    auto s = io[i].Wait();
    if (s.ok() && (results[i].offset != begin || results[i].length != slices[i].size()))
      s = Error(KYTESTORE_OFFSET_MISMATCH);
    appended |= s.ok();
    if (first.ok() && !s.ok()) first = std::move(s);
    begin += slices[i].size();
  }
  // A rejection of just the tail is not a rejection of the window.
  // Preserve the cause, but prevent callers from treating it as retryable.
  if (appended && !first.ok() && first.code != KYTESTORE_OUTCOME_UNKNOWN)
    return {KYTESTORE_OUTCOME_UNKNOWN, {}, first.code};
  return first;
}
}  // namespace neofs::sdk::internal
