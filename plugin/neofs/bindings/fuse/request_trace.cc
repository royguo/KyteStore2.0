#include "request_trace.h"

#include <linux/fuse.h>

#include <cinttypes>
#include <cstring>

namespace neofs::mount {
void RequestTrace::Receive(const fuse_buf& buffer, Tick received) noexcept {
  current_ = nullptr;
  // Read only the public wire header. A splice pipe must remain untouched
  // for libfuse. Never rely on the private representation of fuse_req_t.
  if ((buffer.flags & FUSE_BUF_IS_FD) || !buffer.mem || buffer.size < sizeof(fuse_in_header)) {
    ++lost_;
    return;
  }
  fuse_in_header header;
  std::memcpy(&header, buffer.mem, sizeof(header));
  if (header.opcode != FUSE_LOOKUP && header.opcode != FUSE_OPEN && header.opcode != FUSE_GETATTR &&
      header.opcode != FUSE_READ && header.opcode != FUSE_FLUSH)
    return;
  if (count_ == requests_.size()) {
    ++lost_;
    return;
  }
  current_ = &requests_[count_++];
  *current_ = {header.unique, header.nodeid, header.pid, header.opcode, received};
}

void RequestTrace::Pause(Tick begin, Tick end) noexcept {
  if (pauses_used_ == pauses_.size())
    ++lost_;
  else
    pauses_[pauses_used_++] = {begin, end};
}

void RequestTrace::Report(FILE* out) const noexcept {
  for (size_t i = 0; i < count_; ++i) {
    const auto& r = requests_[i];
    std::fprintf(out,
                 "NeoFS request %" PRIu64 " %" PRIu64 " %u %u %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64
                 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %u\n",
                 r.unique, r.inode, r.tid, r.opcode, r.received, r.processed, r.submit, r.post, r.start, r.ready,
                 r.retire, r.end, r.ordered, r.worker);
  }
  for (size_t i = 0; i < pauses_used_; ++i)
    std::fprintf(out, "NeoFS pause %" PRIu64 " %" PRIu64 "\n", pauses_[i].begin, pauses_[i].end);
  std::fprintf(out, "NeoFS trace v1 requests=%zu pauses=%zu lost=%" PRIu64 "\n", count_, pauses_used_, lost_);
}
}  // namespace neofs::mount
