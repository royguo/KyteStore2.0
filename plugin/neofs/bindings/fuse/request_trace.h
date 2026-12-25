#pragma once

#include <fuse_lowlevel.h>

#include <cstdint>
#include <cstdio>
#include <vector>

namespace neofs::mount {
// Optional per-mount capture. Only the dispatcher reserves entries. Their
// addresses stay fixed until unmount has drained metadata and data callbacks.
// No file names, user buffers or payloads enter the capture.
class RequestTrace {
 public:
  using Tick = uint64_t;  // CLOCK_MONOTONIC nanoseconds on the client.
  static constexpr uint32_t kMaxRequests = 65536;
  struct Request {
    uint64_t unique = 0;           // Kernel request ID within the FUSE connection.
    uint64_t inode = 0;            // Parent inode for LOOKUP, target for OPEN and READ.
    uint32_t tid = 0;              // Calling Linux thread, possibly zero for kernel-initiated IO.
    uint32_t opcode = 0;           // Linux FUSE opcode.
    Tick received = 0;             // After receive_buf, before libfuse dispatch.
    Tick processed = 0;            // After process_buf, independent of asynchronous completion.
    Tick submit = 0;               // Entered the metadata window or issued ReadAsync.
    Tick post = 0;                 // Submitted to the runtime, metadata only.
    Tick start = 0;                // Metadata worker started.
    Tick ready = 0;                // Metadata result published or read callback entered.
    Tick retire = 0;               // Dispatcher began installing a metadata result.
    Tick end = 0;                  // After replying, zero for inline or merged requests.
    Tick ordered = 0;              // Proven predecessor delay included in ready-to-retire.
    uint32_t worker = UINT32_MAX;  // Metadata Worker, or unknown.
  };
  explicit RequestTrace(uint32_t count) : requests_(count), pauses_(count) {}
  void Receive(const fuse_buf& buffer, Tick received) noexcept;
  Request* Current() const noexcept { return current_; }
  void Processed(Tick end) noexcept {
    if (current_) current_->processed = end;
    current_ = nullptr;
  }
  void Pause(Tick begin, Tick end) noexcept;
  void Report(FILE* out) const noexcept;

 private:
  struct PauseRange {
    Tick begin;  // Start of poll with device reception disabled.
    Tick end;    // End of the same poll.
  };
  std::vector<Request> requests_;   // Preallocated once before receiving requests.
  std::vector<PauseRange> pauses_;  // Independently bounded capacity waits.
  Request* current_ = nullptr;      // Valid only inside process_buf on the dispatcher.
  size_t count_ = 0;                // Used request slots.
  size_t pauses_used_ = 0;          // Used wait slots.
  uint64_t lost_ = 0;               // Overflow or unavailable input header invalidates a trace.
};
}  // namespace neofs::mount
