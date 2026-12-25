#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <tuple>

#include "kytestore/cpp/runtime.h"
#include "protocol.h"

namespace neofs::sdk::internal {
// An admitted caller keeps its own SDK budget until its reply is consumed.
// Only requests queued before the runtime starts the send may share a frame.
// Never join an in-flight query, including a second query for the same name.
class StatWindow {
  // A nested runtime job belongs to its submitting worker. Native callers
  // have no worker affinity and share only the separate kAnyWorker lane.
  using Key = std::tuple<Inode, uint16_t, uint32_t>;
  struct Frame {
    explicit Frame(Inode parent) : request{Op::StatNode, parent} {}
    Request request;               // Owned names, one parent and one target shard.
    Reply reply;                   // Each caller consumes exactly one distinct row.
    Status status;                 // Frame status, independent of per-name errors.
    kytestore::BlobSdkEvent done;  // Published after detaching and validating the whole frame.
  };

 public:
  class Slot {
   public:
    // A failed post or a rejected batch can fall back to a point request.
    // A dispatched singleton has already used the scalar wire format.
    std::optional<Status> Finish(Reply& reply) {
      frame_->done.Wait();
      if (frame_->request.batch.empty()) {
        reply = std::move(frame_->reply);
        return std::move(frame_->status);
      }
      if (frame_->status.code == KYTESTORE_INVALID_ARGUMENT || frame_->status.code == KYTESTORE_UNSUPPORTED)
        return std::nullopt;
      if (!frame_->status.ok()) return frame_->status;
      auto& row = frame_->reply.results[index_];
      if (!row.status.ok()) return std::move(row.status);
      row.entry.name = std::move(frame_->request.batch[index_].name);
      reply.entries.push_back(std::move(row.entry));
      reply.data = std::move(row.data);
      return Status{};
    }

   private:
    friend class StatWindow;
    Slot(std::shared_ptr<Frame> frame, size_t i) : frame_(std::move(frame)), index_(i) {}
    std::shared_ptr<Frame> frame_;  // Retained through completion, including rejected submissions.
    size_t index_;                  // Stable ordinal even when a name occurs more than once.
  };

  Slot Start(uint16_t shard, const Request& point, size_t limit, const auto& runtime, uint32_t worker, auto send) {
    const Key key{point.parent, shard, worker};
    std::shared_ptr<Frame> frame;
    {
      std::lock_guard lock(mutex_);
      auto it = pending_.find(key);
      if (it != pending_.end()) {
        auto& current = *it->second;
        current.request.batch.emplace_back(point.name);
        const auto count = current.request.batch.size();
        Slot slot(it->second, count - 1);
        if (count == limit) pending_.erase(it);
        return slot;
      }
      frame = std::make_shared<Frame>(point.parent);
      frame->request.batch.emplace_back(point.name);
      pending_.emplace(key, frame);
    }
    auto run = [this, frame, key, send](auto code) noexcept {
      {
        std::lock_guard lock(mutex_);
        auto it = pending_.find(key);
        if (it != pending_.end() && it->second == frame) pending_.erase(it);
      }
      try {
        if (code) {
          // No wire request was attempted. Reuse each caller's own lane.
          frame->status.code = KYTESTORE_UNSUPPORTED;
        } else {
          // Issue a lone name directly here. Waking the original caller
          // only to send the same point request adds another scheduling hop.
          auto& request = frame->request;
          if (request.batch.size() == 1) {
            request.name = std::move(request.batch.front().name);
            request.batch.clear();
          }
          frame->status = send(std::get<1>(key), request, frame->reply);
          if (frame->status.ok() && request.batch.size() != frame->reply.results.size())
            frame->status.code = KYTESTORE_PROTOCOL_ERROR;
        }
      } catch (const std::bad_alloc&) {
        frame->status.code = KYTESTORE_OUT_OF_MEMORY;
      } catch (...) {
        frame->status.code = KYTESTORE_INTERNAL;
      }
      frame->done.Signal();
    };
    // Admission may already have published this frame to other callers.
    // If allocating the runtime job fails before handoff, wake them too.
    try {
      auto posted = runtime.Post(run, worker);
      if (!posted.ok()) run(posted.code);
    } catch (...) {
      run(KYTESTORE_OUT_OF_MEMORY);
    }
    return Slot(std::move(frame), 0);
  }

 private:
  std::mutex mutex_;                               // Only protects unsent frames. Never held over IO or a post.
  std::map<Key, std::shared_ptr<Frame>> pending_;  // Only one pending frame per parent, shard and worker.
};
}  // namespace neofs::sdk::internal
