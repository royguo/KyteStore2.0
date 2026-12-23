#include "format/aligned_batch.h"
#include "fsck/scan.h"
#include "gc/cleaner.h"
#include "index/lease_record.h"
#include "storage/usage.h"

namespace neofs::fsck {
namespace {
// Read bounded windows, including the payload so Blob CRC covers every
// live byte. Validate each reverse header even inside a merged extent.
Status ReadRecords(Segment& reader, uint64_t begin, uint64_t length, Report& out, auto visit) {
  out.blob = reader.Id();
  while (length) {
    const auto bytes = std::min<uint64_t>(length, kMaxBatch * direct::AlignedBatch::kStride);
    std::string window;
    out.offset = begin;
    if (auto s = reader.Read(begin, bytes, window); !s.ok()) return s;
    std::string_view rest(window);
    while (!rest.empty()) {
      BackPointer ref;
      if (!ref.Decode(rest.substr(0, kDataHeader)) || kDataHeader + ref.length > rest.size()) return Corrupt();
      if (auto s = visit(ref); !s.ok()) return s;
      rest.remove_prefix(kDataHeader + ref.length);
      out.offset += kDataHeader + ref.length;
    }
    begin += bytes;
    length -= bytes;
  }
  out.blob = {};
  out.offset = 0;
  return {};
}

// Inspect only the published suffix. NM will fence the prior SDK and
// discover any additional, unpublished bytes on the next real mount.
Status Tail(Journal& journal, Segment& reader, uint64_t end, uint64_t peer, Report& out) {
  ++out.streams;
  out.stage = "writing_tail";
  const auto bytes = reader.Size() - end;
  if (bytes % direct::AlignedBatch::kStride) return Corrupt();
  return ReadRecords(reader, end, bytes, out, [&](const BackPointer& ref) {
    out.inode = ref.inode;
    if (!ref.grant || static_cast<uint16_t>(ref.inode) != out.shard) return Corrupt();
    Record row;
    auto s = journal.Rows().Lookup(kOpenFiles, NumberKey(ref.inode, kSingleWriterToken | ref.grant), row);
    if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Corrupt() : s;
    uint64_t deadline = 0, owner = 0;
    if (!Expiration(row.data, deadline, false, &owner).ok() || owner != peer) return Corrupt();
    ++out.unpublished_records;
    return Status{};
  });
}
}  // namespace

Status VerifyData(Source& src, ReplayBackend& backend, Journal& journal, const Config& config, Report& out) {
  out.stage = "gc_catalog";
  const auto original = journal.inodes;
  if (auto s = gc::VerifyCatalog(journal, config); !s.ok()) return s;
  if (journal.inodes.files != original.files || journal.inodes.bytes != original.bytes) ++out.counter_drift;
  auto& streams = journal.blobs.writing;
  auto open = [&](SegmentId id, uint64_t end) {
    out.stage = "data_size";
    std::unique_ptr<Segment> reader;
    if (auto s = backend.Open(id, reader); !s.ok()) return s;
    out.blob = id;
    if (reader->Size() < end || reader->Size() > config.capacity) return Corrupt();
    ++out.data_blobs;
    if (auto stream = streams.find(id); stream != streams.end()) {
      if (auto s = Tail(journal, *reader, end, stream->second.peer, out); !s.ok()) return s;
    }
    out.blob = {};
    out.inode = 0;
    return Status{};
  };
  auto s = Scan(journal, kDataCatalog, [&](uint64_t low, uint64_t high, std::string_view bytes) {
    UsageRecord usage;
    if (!usage.Decode(bytes)) return Corrupt();
    return open({high, low}, usage.end);
  });
  if (!s.ok()) return s;
  for (auto& [id, grant] : streams) {
    // A grant with no committed entries has no catalog row yet.
    if (!grant.end) {
      if (auto status = open(id, 0); !status.ok()) return status;
    }
  }

  out.stage = "back_pointer";
  std::unique_ptr<Segment> current;
  for (auto table : {kInodes, kExtents}) {
    auto inspect = [&](Inode inode, uint64_t sub, std::string_view bytes) {
      out.inode = inode;
      FileExtent p;
      if (table == kInodes) {
        FileView f;
        if (!f.Decode(bytes)) return Corrupt();
        if (!f.first.length) return Status{};
        p = f.first;
      } else if (!p.Decode(sub, bytes)) {
        return Corrupt();
      }
      ++out.extents;
      out.blob = p.segment;
      if (!current || current->Id() != p.segment) {
        current.reset();
        if (auto status = src.Open(p.segment, current); !status.ok()) return status;
        if (!current || current->Id() != p.segment) return Corrupt();
      }
      auto block = p.block;
      return ReadRecords(*current, p.offset - kDataHeader, p.Stored(), out, [&](const BackPointer& ref) {
        if (ref.inode != inode || block >= p.End() || ref.index != block || ref.length != p.At(block).length)
          return Status{KYTESTORE_CORRUPTION, "extent and Data Blob back pointer disagree"};
        ++out.records;
        ++block;
        return Status{};
      });
    };
    if (auto status = Scan(journal, table, inspect); !status.ok()) return status;
  }
  return {};
}
}  // namespace neofs::fsck
