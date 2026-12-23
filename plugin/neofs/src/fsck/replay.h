#pragma once

#include "fsck/check.h"
#include "protocol.h"

namespace neofs::fsck {
// Only reads cross the source boundary. Any KyteTree spill during replay
// goes to local, unlinked scratch files. No durable head can be published.
class ReplayBackend final : public Backend {
 public:
  ReplayBackend(Source& src, Anchor head, Report& out) : source_(src), head_(head), out_(out) {}
  Status Previous(std::unique_ptr<Segment>& out) override { return Open(head_.head, out); }
  Status Open(SegmentId, std::unique_ptr<Segment>&) override;
  Status Create(std::unique_ptr<Segment>&) override;
  Status CreateData(std::unique_ptr<Segment>&) override { return Error(KYTESTORE_UNSUPPORTED); }
  Status Publish(Segment&, const std::set<SegmentId>&) override { return Error(KYTESTORE_UNSUPPORTED); }
  std::set<SegmentId> inventory;  // Erase exactly once for every reachable original segment.

 private:
  Source& source_;
  Anchor head_;
  Report& out_;
};
}  // namespace neofs::fsck
