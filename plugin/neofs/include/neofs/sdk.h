#pragma once

#include <sys/uio.h>

#include <future>
#include <memory>
#include <span>
#include <variant>

#include "neofs/types.h"

namespace neofs {
// An immutable directory identity for repeated calls, including from other SDKs on this filesystem.
// Follows renames. Does not pin a deleted directory, hold a lease or require a close operation.
class DirectoryHandle {
 public:
  bool operator==(const DirectoryHandle&) const = default;
  DirectoryHandle() = default;  // Invalid until OpenDir succeeds.

 private:
  friend class Sdk;
  uint64_t cluster_ = 0;     // Cluster half of the superblock identity.
  uint64_t filesystem_ = 0;  // Filesystem half. Reformatting invalidates old handles.
  Inode directory_ = 0;      // Resolved directory, independent of its current path.
};

// Accept either a path (borrowed for this call only) or an OpenDir result.
using DirectoryRef = std::variant<std::string_view, DirectoryHandle>;

// A bookmark from TellDir, valid only on its original open stream.
// It retains a single listing cursor, independent of page size.
class DirectoryPosition {
 private:
  friend class Sdk;
  uint64_t stream_ = 0;  // Identity of the open stream. Zero is invalid.
  std::string next_;     // Empty at the beginning and at EOF.
  bool end_ = false;     // Distinguishes EOF from a rewind.
};

// A caller-owned, paginated walk. Serialize use of one stream. Separate
// streams can walk the same directory concurrently without server state.
class DirectoryStream {
 public:
  DirectoryStream() = default;
  DirectoryStream(const DirectoryStream&) = delete;
  DirectoryStream& operator=(const DirectoryStream&) = delete;

 private:
  friend class Sdk;
  uint64_t identity_ = 0;      // Changed by every successful OpenDir and cleared on close.
  DirectoryHandle directory_;  // Stable identity resolved by OpenDir.
  uint32_t limit_ = 0;         // Maximum entries per fetch. Zero denotes a closed stream.
  Listing page_;               // Current page and opaque cursor to the next page.
  size_t offset_ = 0;          // Next unread entry in the current page.
  bool end_ = false;           // Last page fetched. Buffered entries may remain.
};

// Open once, then share among threads. Stop callers before destruction.
// Paths can be absolute, relative to this SDK, or qualified with GetUri().
// Parent/name overloads always require one raw name, 1..255 bytes without NUL or slash.
// A path walk observes each directory in turn. There is no snapshot across RPCs.
// Transport failures after submission can return OUTCOME_UNKNOWN. Reconcile via Stat or ReadFile.
class Sdk {
 public:
  Sdk();
  ~Sdk();
  Sdk(const Sdk&) = delete;
  Sdk& operator=(const Sdk&) = delete;
  // Filesystem identity, path resolution and capacity.
  Status Open(const Options& options);
  Status GetUri(std::string& out) const;
  Status GetWorkingDirectory(std::string& out) const;
  // Local only. The path can be selected before a directory exists.
  Status SetWorkingDirectory(std::string_view path);
  Status ResolvePath(std::string_view path, std::string& absolute) const;
  Status MakeQualified(std::string_view path, std::string& uri) const;
  uint64_t GetDefaultBlockSize() const { return kDefaultBlockSize; }
  uint16_t GetDefaultReplication() const { return kDefaultReplication; }
  Status GetStatus(FilesystemStatus& out) const;
  Status GetContentSummary(std::string_view path, ContentSummary& out) const;
  Status GetFilesystemInfo(FilesystemInfo& out) const;  // Cached at Open.

  // Explicit paginated catalog query. Usage is approximate and may span concurrent commits.
  Status StatFS(FilesystemUsage& out) const;
  Status FStatFS(const FileHandle& handle, FilesystemUsage& out) const;  // Verify the lease before querying usage.

  // Directory handles and streaming iteration.
  // "/" resolves locally. Reopen a path to follow its current binding after a rename or replacement.
  Status OpenDir(std::string_view path, DirectoryHandle& out) const;
  Status OpenDir(std::string_view path, DirectoryStream& out, uint32_t page_size = 128) const;
  // Start an independent walk from a previously resolved directory.
  Status OpenDir(const DirectoryHandle& directory, DirectoryStream& out, uint32_t page_size = 128) const;
  Status GetDirHandle(const DirectoryStream& stream, DirectoryHandle& out) const;
  // Success with an empty entry denotes EOF. Failure preserves the cursor and output.
  Status ReadDir(DirectoryStream& stream, std::optional<FileInfo>& entry) const;
  // Bookmarks survive rewind and pagination but not close or another open.
  Status TellDir(const DirectoryStream& stream, DirectoryPosition& out) const;
  Status SeekDir(DirectoryStream& stream, const DirectoryPosition& position) const;
  Status RewindDir(DirectoryStream& stream) const;
  Status CloseDir(DirectoryStream& stream) const;

  // File status and attributes. A time of -1 leaves that field unchanged.
  // Access times are unsupported. A request to set both fails without changing either.
  Status SetTimes(std::string_view path, int64_t mtime_ms, int64_t atime_ms = kTimeUnavailable) const;
  Status Stat(std::string_view path, FileInfo& out) const;
  Status Exists(std::string_view path, bool& found) const;  // Only NOT_FOUND means a confirmed absence.
  // Create local parents as needed. Options apply only to a newly created leaf.
  // Concurrent creators may win a component. A failure leaves completed parents in place.
  Status MkdirAll(std::string_view path, DirectoryOptions options = {}) const;
  Status Remove(std::string_view path) const;  // A regular file or an empty removable directory.
  Status Stat(DirectoryRef parent, std::string_view name, FileInfo& out) const;
  // Resolve the parent once. Duplicate names share one result. Inspect each status in input order.
  // Hash ordering improves page reuse across large random windows without changing result order.
  Status StatMany(DirectoryRef parent, const std::vector<std::string>& names, std::vector<StatResult>& out,
                  ReadOrder order = ReadOrder::kDirectoryHash) const;

  // Directory mutation, listing and shard placement.
  // The layout is immutable. kStriped selects all formatted shards even on a single-shard filesystem.
  Status Mkdir(std::string_view path, Entry& out, DirectoryOptions options = {}) const;
  Status Mkdir(std::string_view path, Entry& out, DirectoryLayout layout) const;
  Status Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryOptions options = {}) const;
  Status Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryLayout layout) const;
  Status Rmdir(std::string_view path) const;
  Status Rmdir(DirectoryRef parent, std::string_view name) const;
  // ListStatus visits direct children (or the named file). The recursive
  // overload of ListFiles visits only files. Paths are absolute. Returning
  // an error stops the walk. References are valid only for this callback.
  using Visitor = std::function<Status(std::string_view, const FileInfo&)>;
  Status ListStatus(std::string_view path, const Visitor& visit) const;
  Status ListFiles(std::string_view path, bool recursive, const Visitor& visit) const;
  // Pass an empty cursor initially, then the last successful next. Stop when next is empty.
  Status ListFiles(DirectoryRef directory, std::string_view cursor, uint32_t limit, Listing& out) const;
  // Independent cursors for parallel enumeration. Placement is computed locally for a handle.
  Status ListShard(DirectoryRef directory, uint16_t shard, std::string_view cursor, uint32_t limit, Listing& out) const;
  Status GetDirectoryShards(DirectoryRef directory, std::vector<uint16_t>& out) const;
  Status ShardFor(DirectoryRef parent, std::string_view name, uint16_t& shard) const;

  // Whole-file IO up to kMaxFileBytes. Create is exclusive. Write replaces an existing regular file.
  Status CreateFile(std::string_view path, Entry& out, std::string_view data = {}) const;
  Status CreateFile(DirectoryRef parent, std::string_view name, Entry& out, std::string_view data = {}) const;
  Status ReadFile(std::string_view path, std::string& data) const;
  Status ReadFile(DirectoryRef parent, std::string_view name, std::string& data) const;
  // Async reads own their inputs and results. Submission does no filesystem I/O.
  // Inspect future.get().status, including BUSY on local saturation. Destruction drains accepted work.
  // Wait for completion before issuing dependent writes, renames or CloseFile. Dropping a future never cancels work.
  std::future<ReadResult> ReadFileAsync(std::string_view path) const;
  std::future<ReadResult> ReadFileAsync(DirectoryRef parent, std::string_view name) const;
  Status WriteFile(std::string_view path, std::string_view data) const;
  Status WriteFile(DirectoryRef parent, std::string_view name, std::string_view data) const;
  // Atomically add a name for a regular file in this filesystem. Never replace a target.
  // All names share writes. After OUTCOME_UNKNOWN compare source and target identities before retrying.
  Status Link(std::string_view existing_path, std::string_view new_path) const;
  Status Link(DirectoryRef parent, std::string_view name, DirectoryRef new_parent, std::string_view new_name) const;
  Status Unlink(std::string_view path) const;
  Status Unlink(DirectoryRef parent, std::string_view name) const;

  // Replace the final XXXXXX with a random suffix and create exclusively.
  // On OUTCOME_UNKNOWN inspect the returned candidate before retrying.
  // NeoFS has no permission model. These names do not provide access control.
  Status Mkstemp(std::string& path_template, FileHandle& out) const;
  Status Mkdtemp(std::string& path_template) const;

  // Open file descriptions, renewal and synchronization.
  // Automatic renewal lasts while the opening SDK and a descriptor are alive.
  // With auto_renew_files=false call RenewFile before kFileLeaseMs.
  // Creation or truncation and lease acquisition share one owner edit. The default
  // opens an existing file for reading and writing. Each successful open starts at zero.
  Status OpenFile(std::string_view path, FileHandle& out, OpenOptions options = {}) const;
  Status OpenFile(DirectoryRef parent, std::string_view name, FileHandle& out, OpenOptions options = {}) const;
  // Dup shares one lease, position and append flag but closes independently.
  // Supply an unopened or closed output. Ordinary C++ copies still close together.
  Status Dup(const FileHandle& source, FileHandle& out) const;
  Status GetFileFlags(const FileHandle& handle, FileFlags& out) const;
  Status SetAppend(const FileHandle& handle, bool enabled) const;  // Writable opens only.
  Status RenewFile(const FileHandle& handle) const;
  Status CloseFile(const FileHandle& handle) const;
  // The open inode may no longer have a name. FStat leaves name empty.
  Status FStat(const FileHandle& handle, FileInfo& out) const;
  // Successful writes already wait for data and metadata durability. Both calls
  // establish a barrier on the inode owner and verify that the lease is still live.
  Status FSync(const FileHandle& handle) const;
  Status FDataSync(const FileHandle& handle) const;
  // Check the directory inode and every placement shard after completed edits.
  // This does not snapshot the directory or recursively flush open children.
  Status FSync(const DirectoryHandle& directory) const;
  // Sequential and vectored IO.
  // Copies of a handle share one serialized position. Separate opens have
  // independent positions. A request transfers at most kMaxRangeBytes.
  // Read is short at EOF. Write accepts the entire buffer or reports an error.
  // On OUTCOME_UNKNOWN reconcile the write before proceeding or retrying.
  Status Read(const FileHandle& handle, uint32_t length, std::string& out) const;
  // Positioned, exact-length read across RPC boundaries. READ_PAST_END
  // leaves the result and sequential position unchanged.
  Status ReadFully(const FileHandle& handle, uint64_t offset, size_t length, std::string& out) const;
  Status Write(const FileHandle& handle, std::string_view data) const;
  // kData and kHole take an absolute offset. NOT_FOUND means at/past EOF
  // or no later data. EOF is an implicit hole when starting before EOF.
  Status Seek(const FileHandle& handle, int64_t displacement, SeekWhence whence, uint64_t& position) const;
  Status Tell(const FileHandle& handle, uint64_t& position) const;
  // One contiguous file range per vector, up to 1024 slices and kMaxRangeBytes total.
  // Reads return the byte count. Writes accept every byte on success. Empty slices are allowed.
  Status ReadV(const FileHandle& handle, std::span<const iovec> buffers, uint32_t& bytes_read) const;
  Status WriteV(const FileHandle& handle, std::span<const iovec> buffers) const;
  Status PReadV(const FileHandle& handle, uint64_t offset, std::span<const iovec> buffers, uint32_t& bytes_read) const;
  Status PWriteV(const FileHandle& handle, uint64_t offset, std::span<const iovec> buffers) const;
  // Explicit offsets. Copies in bounded chunks until count or EOF. On error, copied
  // counts acknowledged bytes only. Reconcile an ambiguous final write before retry.
  Status CopyFileRange(const FileHandle& source, uint64_t from, const FileHandle& target, uint64_t to, uint64_t count,
                       uint64_t& copied) const;
  // Positioned IO, explicit Append and Truncate leave the sequential position unchanged.
  // Offsets and lengths are bytes, at most kMaxRangeBytes per IO. Short reads at EOF succeed.
  // Unwritten ranges read as zero. Append returns the offset assigned by the inode owner.
  Status PRead(std::string_view path, uint64_t offset, uint32_t length, std::string& out) const;
  Status PRead(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length, std::string& out) const;
  Status PRead(const FileHandle& handle, uint64_t offset, uint32_t length, std::string& out) const;
  std::future<ReadResult> PReadAsync(std::string_view path, uint64_t offset, uint32_t length) const;
  std::future<ReadResult> PReadAsync(DirectoryRef parent, std::string_view name, uint64_t offset,
                                     uint32_t length) const;
  std::future<ReadResult> PReadAsync(const FileHandle& handle, uint64_t offset, uint32_t length) const;
  Status PWrite(std::string_view path, uint64_t offset, std::string_view data) const;
  Status PWrite(DirectoryRef parent, std::string_view name, uint64_t offset, std::string_view data) const;
  Status PWrite(const FileHandle& handle, uint64_t offset, std::string_view data) const;
  // One atomic edit on a single open file. Supply 1..kMaxBatch nonempty ranges,
  // at most kMaxRangeBytes total. Later ranges win overlaps. No cursor movement.
  // An uncertain reply applies to the whole edit.
  Status MultiPWrite(const FileHandle& handle, std::span<const WriteRange> ranges) const;
  Status Append(std::string_view path, std::string_view data, uint64_t& offset) const;
  Status Append(DirectoryRef parent, std::string_view name, std::string_view data, uint64_t& offset) const;
  Status Append(const FileHandle& handle, std::string_view data, uint64_t& offset) const;
  Status Truncate(std::string_view path, uint64_t size) const;
  Status Truncate(DirectoryRef parent, std::string_view name, uint64_t size) const;
  Status Truncate(const FileHandle& handle, uint64_t size) const;

  // Namespace changes and bulk operations.
  // Atomic per pair, including cross-owner moves. Replace accepts a regular file or an empty local
  // directory of matching type. Replacing another name of the same inode leaves both names intact.
  // A prepared participant can temporarily return BUSY.
  Status Rename(std::string_view path, std::string_view target, RenameMode mode = RenameMode::kNoReplace) const;
  Status Rename(DirectoryRef parent, std::string_view name, DirectoryRef new_parent, std::string_view new_name,
                RenameMode mode = RenameMode::kNoReplace) const;
  // Validate before dispatch. Reads accept 1..kMaxReadBatch names. Equal names share one result.
  // Multiple requests can execute concurrently, without a cross-request snapshot. CreateFiles, WriteFiles
  // and UnlinkMany accept 1..kMaxBatch items. Results have input order. Always check individual statuses.
  // On a failed dispatch, other shards may succeed. Reconcile uncertain writes before retrying.
  // The name-list overload reads complete files up to kMaxFileBytes, failing larger items without truncation.
  // For a window created with IngestFiles, kDirectoryHash groups adjacent file extents together.
  Status PRead(DirectoryRef parent, const std::vector<std::string>& names, std::vector<BatchResult>& out,
               ReadOrder order = ReadOrder::kInput) const;
  std::future<ReadBatchResult> PReadAsync(DirectoryRef parent, const std::vector<std::string>& names,
                                          ReadOrder order = ReadOrder::kInput) const;
  // Up to kMaxReadBatch named ranges, each <= kMaxRangeBytes, 16 MiB total. Misses are per item.
  Status MultiPRead(DirectoryRef parent, const std::vector<RangeInput>& ranges, std::vector<BatchResult>& out) const;
  std::future<ReadBatchResult> MultiPReadAsync(DirectoryRef parent, const std::vector<RangeInput>& ranges) const;
  Status CreateFiles(DirectoryRef parent, const std::vector<FileInput>& files, std::vector<BatchResult>& out) const;
  // Create 1..kMaxIngestBatch distinct files in one parent. Bad inputs (including duplicate names)
  // leave out unchanged and send no mutation. Existing names return ALREADY_EXISTS per item.
  // Requests commit independently, even on one shard. After dispatch, out has one slot per input in
  // input order. A call error does not roll back other requests. OK can still include item errors.
  // Use a fresh out per call. Verify OUTCOME_UNKNOWN with PRead or MultiPRead before retrying missing names.
  // Local regular files use their basenames. Keep paths and contents stable until return.
  // A missing path, symlink or non-regular file fails preflight. Later I/O errors are per item.
  Status IngestFiles(DirectoryRef parent, const std::vector<std::string>& paths, std::vector<BatchResult>& out,
                     IngestOptions options = {}) const;
  // Each callback fills exactly the requested length (at most kMaxRangeBytes).
  // A short read fails that item. Partial files have no directory entry and expire after inactivity.
  Status IngestFiles(DirectoryRef parent, const std::vector<FileSource>& files, std::vector<BatchResult>& out,
                     IngestOptions options = {}) const;
  Status WriteFiles(DirectoryRef parent, const std::vector<FileInput>& files, std::vector<BatchResult>& out) const;
  Status UnlinkMany(DirectoryRef parent, const std::vector<std::string>& names, std::vector<BatchResult>& out) const;
  // Validate 1..kMaxRenameBatch pairs before dispatch. Owner-local requests run in order per shard.
  // A mixed window preserves input order around each individually coordinated cross-shard pair.
  // Atomic per pair. Check every status in input order and reconcile uncertain outcomes before retrying.
  Status RenameMany(DirectoryRef parent, DirectoryRef new_parent, const std::vector<RenameInput>& moves,
                    std::vector<BatchResult>& out, RenameMode mode = RenameMode::kNoReplace) const;
  // Diagnostics.
  Status GetStats(uint16_t shard, Stats& out) const;
  ClientStats GetClientStats() const;  // Local snapshot, all zeros before Open. No network traffic.

 private:
  Status Walk(std::string_view path, bool recursive, bool files_only, const Visitor& visit,
              ContentSummary* counts) const;
  class Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace neofs
