#pragma once

#include "format/reader_proof.h"
#include "index/extent.h"
#include "kytestore/c/blob.h"

namespace neofs {
// Optional OPEN data already resident in the inode. No remote content
// fetch, extent-tree walk or unbounded list is needed to fill it.
struct OpenLayout {
  ReaderProof proof;  // Shard read grant. Independent of the per-inode page revision.
  std::string small;  // Whole inline payload, empty for external data and empty files.
  FileExtent first;   // Logical block zero and contiguous successors, if present.

  // A leading hole has neither payload. The regular read path resolves it.
  static std::string Encode(std::string_view content, const FileExtent& run) {
    Encoder e;
    e.U8(run.length ? 2 : content.empty() ? 0 : 1);
    if (run.length)
      e.String(run.Encode());
    else if (!content.empty())
      e.String(content);
    return std::move(e.bytes);
  }
  bool Decode(Decoder& d, uint64_t size) {
    switch (d.U8()) {
      case 0:
        return true;
      case 1:
        small = d.String(kMaxInlinedFileSize);
        return !small.empty() && small.size() == size;
      case 2:
        return first.Decode(0, d.String(3 * sizeof(uint64_t) + 10)) && first.Fits(size);
      default:
        return false;
    }
  }
  bool Fits(const FilesystemInfo& fs) const {
    if (!first.length) return true;
    const auto id = first.segment;
    return id.high == fs.cluster_id && id.low != fs.filesystem_id &&
           kytestore_blob_namespace_id({id.high, id.low}) == fs.namespace_id &&
           first.offset - kDataHeader <= fs.segment_bytes &&
           first.Stored() <= fs.segment_bytes - (first.offset - kDataHeader);
  }
};
}  // namespace neofs
