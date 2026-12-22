#pragma once
#include "page/page.h"

namespace kytestore::tree::detail {
inline constexpr uint32_t kHeaderBytes = 24;     // Type, version, payload length and two checksums.
inline constexpr uint32_t kRowPrefixBytes = 12;  // Logical page ID or LSN, then row count.
inline constexpr uint32_t kPageOverhead = kHeaderBytes + kRowPrefixBytes;
inline constexpr uint32_t kMaxDeltas = 16;
inline constexpr uint32_t kMaxFrame = 64u << 20;  // Batch payload cap, bytes.
// One protected manifest at offset zero. The remaining bytes use the ordinary WAL format.
std::string BlobHead(std::string_view manifest);
Status SplitBlobHead(std::string_view bytes, std::string& manifest, std::string& wal);
std::string PageFrame(const Image&, uint64_t id, bool delta);
Status DecodePage(std::string_view bytes, uint64_t id, bool delta, Pin& out);
std::string WalFrame(uint64_t lsn, const Rows& edits);
Status NextBatch(std::string_view& input, uint64_t& lsn, Rows& edits, bool& torn);
std::string Manifest(const Root& root, uint32_t page_size);
using Segments = std::map<uint64_t, std::weak_ptr<const uint64_t>>;
Status DecodeManifest(std::string_view bytes, uint32_t page_size, Segments& segments, Root& root);
}  // namespace kytestore::tree::detail
