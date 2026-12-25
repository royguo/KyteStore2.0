#pragma once
#include <chrono>
#include <memory>
#include <optional>
#include <span>

#include "format/open.h"
#include "index/placement.h"
#include "kytestore/cpp/runtime.h"
#include "neofs/sdk/advisory_lock.h"
#include "neofs/sdk/attributes.h"
#include "neofs/sdk/batch.h"

namespace neofs::components {
class Admission;
}
namespace neofs {
struct Reply;
struct Request;
struct ReaderProof;
struct WriterLease;
}  // namespace neofs
namespace neofs::sdk::internal {
struct ReadRpc;
// Only an explicit reader output may acquire a lease. Name-only probes
// (including FUSE LOOKUP) never pin a file that might not be opened.
struct FileQuery {
  Entry* info = nullptr;                     // File identity and stat fields for the resolved name.
  InodeAttributes* attributes = nullptr;     // Optional POSIX header, without xattrs.
  OpenToken* reader = nullptr;               // Read-only lease on the resolved regular file.
  ReaderProof* revision = nullptr;           // Optional content revision for validating kernel pages.
  std::shared_ptr<void>* renewal = nullptr;  // Registration of the granted reader, shared by Dup.
  bool reopen = false;                       // Fence older descriptions before exposing pages on this mount.
};
// RPC boundary. Each name is a single component under an already resolved parent.
// The installed SDK resolves paths and checks filesystem identity before entering this layer.
class InodeClient {
 public:
  InodeClient();
  ~InodeClient();
  InodeClient(const InodeClient&) = delete;
  InodeClient& operator=(const InodeClient&) = delete;
  Status Open(const Options& options);
  // Prepare acquires admission and checks the local mapping. Complete
  // hits on the caller's coroutine. Only a miss needs a ready callback
  // and StartRead on the exact owner selected by PrepareRead.
  Status PrepareRead(ReadRpc& rpc, uint64_t bytes, uint64_t& owner) const;
  Status StartRead(ReadRpc& rpc, uint64_t owner) const;
  Status FinishRead(ReadRpc& rpc, Reply& reply, std::span<const RangeInput> ranges) const;
  Status GetFilesystemInfo(FilesystemInfo& out) const;
  Status FileLock(OpenToken h, const sdk::AdvisoryLock&, sdk::AdvisoryLock*) const;
  Status GetAttributes(Inode id, sdk::InodeAttributes& out) const;
  Status SetAttributes(Inode id, const sdk::AttributeChange& change) const;
  Status GetSpaceUsage(SpaceUsage& out, uint32_t max_age_ms) const;
  Status SyncDir(Inode directory) const;

  Status Mkdir(Inode parent, std::string_view name, Entry& out, DirectoryOptions options = {}) const;
  Status Mkdir(Inode parent, std::string_view name, Entry& out, DirectoryLayout layout) const;
  Status GetDirectoryShards(Inode parent, std::vector<uint16_t>& out) const;
  Status MakeNode(Inode parent, std::string_view name, sdk::SpecialNode node, sdk::CreationAttributes owner,
                  Entry& out) const;
  Status Symlink(Inode parent, std::string_view name, std::string_view target, Entry& out,
                 sdk::CreationAttributes owner = {}) const;
  Status ReadLink(Inode parent, std::string_view name, std::string& target, Inode expected) const;
  Status CreateFile(Inode parent, std::string_view name, Entry& out, std::string_view data = {}) const;
  Status ShardFor(Inode parent, std::string_view name, uint16_t& shard) const;
  Status ResolveName(Inode parent, std::string_view name, Entry& out) const;
  Status ResolveFile(Inode parent, std::string_view name, FileQuery query) const;
  Status ReadFile(Inode parent, std::string_view name, std::string& data) const;
  Status WriteFile(Inode parent, std::string_view name, std::string_view data) const;
  Status PRead(Inode parent, std::string_view name, uint64_t offset, uint32_t length, std::string& out) const;
  Status MultiPRead(Inode parent, const std::vector<RangeInput>& ranges, std::vector<BatchResult>& out) const;
  Status PWrite(Inode parent, std::string_view name, uint64_t offset, std::string_view bytes) const;
  Status Append(Inode parent, std::string_view name, std::string_view bytes, uint64_t& offset) const;
  Status SetTimes(Inode parent, std::string_view name, uint64_t modified) const;
  Status SetModificationTime(Inode file, uint64_t modified) const;
  Status Truncate(Inode parent, std::string_view name, uint64_t size, bool shrink_only = false) const;
  Status GetWriterLease(Inode parent, std::string_view name, WriterLease& out) const;
  Status RecoverLease(Inode parent, std::string_view name, Inode inode, uint64_t grant) const;
  Status OpenFile(Inode parent, std::string_view name, OpenToken& out, OpenOptions options = {}, bool replace = false,
                  uint64_t* eof = nullptr, ReaderProof* revision = nullptr, bool write_pin = false) const;
  Status AcquireWriter(OpenToken pin, sdk::WriterMode mode, OpenToken& out) const;
  Status SeekExtent(OpenToken handle, uint64_t offset, SeekWhence whence, uint64_t& result) const;
  Status FStat(OpenToken handle, FileInfo& out, sdk::InodeAttributes* fields = nullptr) const;
  Status RenewFile(OpenToken handle) const;
  std::shared_ptr<void> Track(OpenToken key, std::chrono::steady_clock::time_point sent) const;
  bool ReaderClosed(OpenToken handle) const;
  Status Flush(OpenToken handle) const;
  Status CloseFile(OpenToken handle) const;
  bool ReleaseReader(OpenToken handle) const;  // Unlocked FUSE releases only. False leaves the pin with the caller.
  Status PRead(OpenToken handle, uint64_t offset, uint32_t length, std::string& out) const;
  // Local READY grant, or zero while the inode shard has no usable owner.
  uint64_t ReadFence(Inode inode) const;
  Status ReadStream(OpenToken handle, uint64_t start, size_t length, std::string& out, uint32_t limit) const;
  Status ReadRanges(OpenToken handle, std::span<const ReadRange> ranges, std::vector<std::string>& out) const;
  Status PWrite(OpenToken handle, uint64_t offset, std::string_view data, bool more = false) const;
  // Only independently submitted writes may share a deferred metadata
  // window. Public MultiPWrite remains one synchronous, atomic edit.
  std::optional<Status> TryAppend(std::span<const Request> rows) const;
  Status MultiPWrite(OpenToken handle, std::span<const WriteRange> ranges, bool grouped = false) const;
  Status Append(OpenToken handle, std::string_view data, uint64_t& offset) const;
  Status Truncate(OpenToken handle, uint64_t size) const;
  Status AllocateRange(OpenToken handle, uint64_t offset, uint64_t length, sdk::RangeMode mode) const;
  Status FreezeDirectory(Inode parent, const Entry& child) const;
  Status RemoveChecked(Inode parent, const Entry& child, bool frozen = false) const;
  Status UnlinkChecked(Inode parent, std::span<const Entry> entries) const;
  Status Unlink(Inode parent, std::string_view name) const;
  Status Rmdir(Inode parent, std::string_view name) const;
  Status Link(Inode parent, std::string_view name, Inode new_parent, std::string_view new_name,
              Inode expected = 0) const;
  Status Rename(Inode parent, std::string_view name, Inode new_parent, std::string_view new_name,
                RenameMode mode = RenameMode::kNoReplace) const;
  std::string CursorAfter(Inode dir, std::string_view name) const;
  Status ListFiles(Inode directory, std::string_view cursor, uint32_t limit, Listing& out,
                   std::vector<std::optional<sdk::InodeAttributes>>* headers = nullptr) const;
  Status ListShard(Inode directory, uint16_t shard, std::string_view cursor, uint32_t limit, Listing& out) const;
  Status LookupMany(Inode parent, const std::vector<std::string>& names, std::vector<BatchResult>& out,
                    ReadOrder order = ReadOrder::kInput) const;
  Status PRead(Inode parent, const std::vector<std::string>& names, std::vector<BatchResult>& out,
               ReadOrder order = ReadOrder::kInput) const;
  Status CreateFiles(Inode parent, const std::vector<FileInput>& files, std::vector<BatchResult>& out) const;
  Status IngestFiles(Inode parent, const std::vector<std::string>& paths, std::vector<BatchResult>& out,
                     IngestOptions options = {}) const;
  Status IngestFiles(Inode parent, const std::vector<FileSource>& files, std::vector<BatchResult>& out,
                     IngestOptions options = {}) const;
  Status WriteFiles(Inode parent, const std::vector<FileInput>& files, std::vector<BatchResult>& out) const;
  Status UnlinkMany(Inode parent, const std::vector<std::string>& names, std::vector<BatchResult>& out) const;
  Status RenameMany(Inode parent, Inode new_parent, const std::vector<RenameInput>& moves,
                    std::vector<BatchResult>& out, RenameMode mode = RenameMode::kNoReplace) const;
  Status GetStats(uint16_t shard, Stats& out) const;
  components::Admission& WorkBudget();  // Only after a successful Open.
  uint64_t PeerId() const;
  // Take a copy when constructing a component. All copies retain the same SDK pool.
  // Linux can refill the same page through any open description after a
  // reopen. Fence older mapping replies for this inode across all aliases.
  void Reopen(Inode id) const;
  kytestore::BlobSdkRuntime Runtime() const;
  ClientStats GetClientStats() const;  // Local snapshot, all zeros before Open. No network traffic.

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace neofs::sdk::internal
