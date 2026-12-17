#pragma once

#include "storage/data.h"

namespace neofs {
bool DecodeAddress(std::string_view bytes, Payload& p);

// The first mapping stays in the inode. Further records use (inode, block)
// order, so a sparse write allocates no metadata for the intervening hole.
template <class Bytes>
struct BasicFile {
  uint64_t size = 0;      // Logical EOF in bytes, bounded by INT64_MAX.
  Bytes small;            // Inode-resident content when nonempty.
  Payload first{};        // Block zero. A missing address denotes a hole.
  bool unlinked = false;  // Name removed while an open file still exists.
  std::string Encode() const;
  bool Decode(std::string_view bytes);
};
using File = BasicFile<std::string>;
using FileView = BasicFile<std::string_view>;
class Files {
 public:
  Files(Tables& t, DataLog& log, uint32_t limit) : t_(t), log_(log), limit_(limit) {}
  Status Load(Inode inode, File& out);
  Status Store(Inode inode, const File& f);
  Status Read(Inode inode, const File& f, uint64_t offset, size_t n, std::string& out);
  Status PlanRead(Inode inode, const File& f, uint64_t offset, size_t n, std::string& out,
                  std::vector<ContentRead>& reads);
  struct Contents {
    Inode inode;             // Unique within the admitted edit.
    std::string_view bytes;  // Owned by the caller until Assign returns.
  };
  Status Assign(std::span<const Contents> input, Op operation);
  Status Write(Inode inode, File& f, uint64_t offset, std::string_view data);
  Status Resize(Inode inode, File& f, uint64_t size);
  Status Remove(Inode inode, File& f);
  Status Reap(Inode inode, File& f, size_t limit, bool& complete);
  Status Block(Inode inode, const File& f, uint64_t index, Payload& ref);
  // Relocate only records whose complete immutable addresses were just rechecked under the owner FIFO.
  Status Relocate(std::span<const Payload> old, std::span<const DataLog::Pending> writes);

 private:
  Status Place(std::span<const DataLog::Pending> blocks);
  Status Change(Inode inode, File& f, uint64_t index, const Payload& old, std::string_view data);
  Status WriteBlocks(Inode inode, File& f, uint64_t offset, std::string_view bytes);
  Status EraseTail(Inode inode, uint64_t from, size_t limit = SIZE_MAX, size_t* erased = nullptr);
  Tables& t_;       // One private edit across all affected page domains.
  DataLog& log_;    // Owner of uncommitted bytes.
  uint32_t limit_;  // Inline threshold, independent of the on-disk format limit.
};
}  // namespace neofs
