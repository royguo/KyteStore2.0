#pragma once

#include "node.h"

namespace neofs::bench {
// A stream issues at most one PublishData at a time. The SDK may have multiple
// CS appends in flight but it orders acknowledgements of one Data Blob.
class Stream {
 public:
  Stream(Node& node, const Settings& options, unsigned lane);
  void Prepare();
  void ReplayTree(std::vector<std::string>& rows) const;
  void Issue(size_t begin, size_t end);
  void Finish();
  size_t Verify();
  std::vector<uint64_t> latency_ns;  // One sample per external NM request, excluding client decoding.
  uint64_t request_bytes = 0;        // Wire bytes in this interval, excluding internal transaction messages.

 private:
  std::string Name(size_t index, bool target = false) const;
  Request Handle(Op op, uint64_t block = 0) const;
  void PrepareNames();
  void PrepareData(bool seed);
  void Release(SegmentId id);
  void Renew();
  Reply Send(const Request& req, kytestore_status_t expected = KYTESTORE_OK);
  uint16_t Count() const { return options_.config.options.shard_count; }
  uint16_t Target() const { return (shard_ + (options_.workload == "move")) % Count(); }
  Node& node_;                       // Group of independent mounted shards.
  const Settings& options_;          // Fixed workload geometry.
  uint64_t seed_;                    // Start at the same base seed as neofs_trial and advance once per lane.
  uint64_t peer_;                    // Synthetic authenticated sender, distinct from the transaction coordinator.
  uint16_t shard_;                   // Owner of the source file or namespace entries.
  OpenToken handle_{};               // Obtained through OpenFile, never fabricated.
  SegmentId initial_, writes_;       // Distinct sequential seed and overwrite Blobs.
  std::vector<uint32_t> latest_;     // Last physical record ordinal plus one per logical block, zero denotes seed data.
  std::vector<std::string> frames_;  // Pre-encoded requests. Ordered within a stream.
  Clock::time_point renew_{};        // Next time to renew the exclusive writer outside the timed request.
};
}  // namespace neofs::bench
