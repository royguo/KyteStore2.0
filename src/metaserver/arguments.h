#pragma once

#include <string_view>

#include "metaserver/maintenance.h"

namespace kyte::meta {
// Canonical length-prefixed business arguments. Transport budgets and tracing are excluded.
class Arguments {
 public:
  static Arguments Rename(BlobId, std::string_view from, std::string_view to, RenameMode);
  static Arguments Truncate(BlobId, uint64_t end, const WriterProgress*, TailCutGuard);
  static Arguments Removal(BlobId, std::optional<std::string_view> name);
  Arguments& Add(uint64_t);
  Arguments& Add(std::string_view);
  Arguments& Add(BlobId);
  Arguments& Add(const kytestore::BlobCreateOptions&);
  Arguments& Add(const CommitChunkGroupRequest&);
  Arguments& Add(const ChunkKey&);
  Arguments& Add(const std::optional<ChunkKey>&);
  Arguments& Add(const WriterPosition&);
  Arguments& Add(const WriterProgress&);
  Arguments& Add(const UawProgress&);
  Arguments& Add(const ReplicaObservation&);
  Arguments& Add(std::span<const BlobRange> ranges) {
    Add(ranges.size());
    for (auto r : ranges) Add(r.offset).Add(r.length);
    return *this;
  }
  Arguments& Add(std::span<const DiscardedPages>);
  Digest Hash() const;

 private:
  Arguments& Add(const Digest&);
  Arguments& Add(const TailProgress&);
  std::string bytes_;
};
}  // namespace kyte::meta
