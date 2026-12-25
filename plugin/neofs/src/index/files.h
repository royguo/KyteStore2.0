#pragma once

#include "components/write_plan.h"
#include "index/times.h"
#include "storage/data.h"

namespace neofs {
// The first mapping stays in the inode. Further records use (inode, block)
// order, so a sparse write allocates no metadata for the intervening hole.
template <class Bytes>
struct BasicFile {
  uint64_t size = 0;           // Logical EOF in bytes, bounded by INT64_MAX.
  Times times{};               // Shared by all names of this inode.
  Bytes small;                 // Inode-resident content when nonempty.
  FileExtent first{};          // Contiguous range starting at block zero. Empty for inline files or leading holes.
  uint32_t nlink = 1;          // Visible names. Zero while uploading, open after unlink, or awaiting bounded deletion.
  bool symlink = false;        // Type 3. The immutable target is always in small, regardless of the file inline limit.
  sdk::SpecialNode special{};  // Non-data inode. It has no extents, inline bytes or file handles.
  bool NonData() const { return symlink || special.kind != sdk::NodeKind::kNone; }
  uint64_t Blocks() const { return (size + kMaxFileBytes - 1) / kMaxFileBytes; }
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
  Status Read(Inode inode, const File& f, uint64_t offset, size_t n, std::string& out, Reply* locate = nullptr);
  Status PlanRead(Inode inode, const File& f, uint64_t offset, size_t n, std::string& out,
                  std::vector<ContentRead>& reads, Reply* locate = nullptr, uint16_t row = 0);
  struct Contents {
    Inode inode;             // Unique within the admitted edit.
    std::string_view bytes;  // Owned by the caller until Assign returns.
  };
  Status Install(Inode, File&, std::span<const DataLog::Pending>, uint64_t end, bool replace,
                 std::optional<uint64_t> append_begin = {});
  // Validate each name before grouping overwrites. The returned metadata
  // borrows its contents from the edit, only until Assign replaces that row.
  Status PrepareReplacement(Inode id, FileView& image);
  Status Assign(std::span<const Contents> input, Op operation, std::span<FileView> originals = {});
  Status Write(Inode inode, File& f, uint64_t offset, std::string_view data);
  Status WriteMany(Inode inode, File& f, std::span<const BatchItem> ranges);
  Status WriteAligned(Inode inode, File& f, const components::WritePlan& plan);
  Status Resize(Inode inode, File& f, uint64_t size);
  Status AllocateRange(Inode inode, File& f, uint64_t offset, uint64_t length, sdk::RangeMode mode);
  Status Remove(Inode inode, File& f);
  Status Reap(Inode inode, File& f, size_t limit, bool& complete);
  Status Block(Inode inode, const File& f, uint64_t index, Payload& ref);
  // Relocate only records whose complete immutable addresses were just rechecked under the owner FIFO.
  Status Relocate(std::span<const Payload> old, std::span<const DataLog::Pending> writes);

 private:
  Status Place(File& file, std::span<const DataLog::Pending> blocks, std::optional<uint64_t> append_begin = {});
  Status CutWrites(Inode inode, File& file, std::span<const DataLog::Pending> writes, std::vector<FileExtent>& retired);
  Status ReleaseWrites(std::span<FileExtent> retired);
  Status Discard(Inode inode, File& file, uint64_t begin, uint64_t end);
  Status WriteBlocks(Inode inode, File& f, uint64_t offset, std::string_view bytes);
  Tables& t_;       // One private edit across all affected page domains.
  DataLog& log_;    // Owner of uncommitted bytes.
  uint32_t limit_;  // Inline threshold, independent of the on-disk format limit.
};
}  // namespace neofs
