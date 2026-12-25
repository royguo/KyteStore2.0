#pragma once

#include <sys/uio.h>

#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <span>

#include "neofs/sdk/advisory_lock.h"
#include "neofs/sdk/attributes.h"
#include "neofs/sdk/batch.h"
#include "neofs/sdk/directory.h"
#include "neofs/sdk/file.h"
#include "neofs/sdk/options.h"
#include "neofs/sdk/statistics.h"

namespace neofs {
struct ReaderProof;
}
namespace neofs::sdk {
namespace posix {
class File;
}
// Open once, then share among threads. Stop callers before destruction.
// Paths can be absolute, relative to this SDK, or qualified with GetUri().
// Parent/name overloads always require one raw name, 1..255 bytes without NUL or slash.
// A path walk observes each directory in turn. There is no snapshot across RPCs.
// Coordinate writes with readers of the same file, including outstanding futures.
// Reads that overlap a write or truncate are best effort. They can fail or return
// stale or mixed versions. A handle pins the inode, not its contents.
// Transport failures after submission can return OUTCOME_UNKNOWN. Reconcile via Stat or ReadFile.
class Client {
 public:
  Client();
  ~Client();
  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;
  // Filesystem identity, path resolution and capacity.
  Status Open(const Options& options);
  Status GetScheme(std::string& out) const;
  Status GetUri(std::string& out) const;
  Status GetWorkingDirectory(std::string& out) const;
  // Local only. The path can be selected before a directory exists.
  Status SetWorkingDirectory(std::string_view path);
  Status ResolvePath(std::string_view path, std::string& absolute) const;
  Status ResolveExistingPath(std::string_view path, std::string& absolute) const;
  // Local feature discovery, including for paths that do not exist yet.
  Status HasPathCapability(std::string_view path, std::string_view capability, bool& supported) const;
  Status MakeQualified(std::string_view path, std::string& uri) const;
  uint64_t GetDefaultBlockSize() const { return kDefaultBlockSize; }
  uint16_t GetDefaultReplication() const { return kDefaultReplication; }
  // Cached for up to 30s. A zero max age forces an aggregate query, never a directory or Blob listing.
  Status GetSpaceUsage(SpaceUsage& out, uint32_t max_age_ms = 30000) const;
  Status GetStatus(FilesystemStatus& out) const;
  Status GetContentSummary(std::string_view path, ContentSummary& out) const;
  Status GetFilesystemInfo(FilesystemInfo& out) const;  // Cached at Open.
  // Explicit metadata operations use the inode home even for a remote hard link.
  // A non-null conflict queries the first blocker without changing state.
  // Otherwise try once. CONFLICT means another descriptor holds an incompatible lock.
  Status FileLock(const FileHandle& file, const AdvisoryLock& request, AdvisoryLock* conflict = nullptr) const;
  Status GetAttributes(Inode id, InodeAttributes& out) const;
  Status SetAttributes(Inode id, const AttributeChange& change) const;

  // Query shard zero without the SDK cache. Return reachable Meta and Data Blob bytes
  // after confirmed discards. Missing or stale shard reports return UNAVAILABLE.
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
  // Bind a listed child directory from this exact page without resolving the name again.
  // Files, symlinks and EOF clear child on success.
  // Optional fields contain stat metadata, excluding extended attributes.
  Status ReadDir(DirectoryStream& stream, std::optional<FileInfo>& entry, DirectoryHandle& child,
                 InodeAttributes* fields = nullptr) const;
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
  // A missing entry or a different type yields false. Other failures preserve the output.
  Status IsFile(std::string_view path, bool& found) const;
  Status IsDirectory(std::string_view path, bool& found) const;
  // Create local parents as needed. Options apply only to a newly created leaf.
  // Concurrent creators may win a component. A failure leaves completed parents in place.
  Status MkdirAll(std::string_view path, DirectoryOptions options = {}) const;
  Status Remove(std::string_view path) const;  // A regular file or an empty removable directory.
  // Remove a file or a local or striped tree, children first. Root cannot be removed.
  // Each directory freezes before enumeration. Failure can leave a partially deleted,
  // frozen tree. Check the original inode before retrying the same path.
  Status RemoveTree(std::string_view path) const;
  // An initially absent path succeeds with removed=false. Walk failures remain errors.
  Status RemoveTree(std::string_view path, bool& removed) const;
  // One working-directory snapshot. Group names under each parent and keep
  // caller order and duplicates. Any error leaves the output unchanged.
  Status StatPaths(std::span<const std::string> paths, std::vector<PathInfo>& out) const;
  Status Stat(DirectoryRef parent, std::string_view name, FileInfo& out) const;
  // Also return a directory handle bound to the same lookup, or an empty handle for a file.
  Status Stat(DirectoryRef parent, std::string_view name, FileInfo& out, DirectoryHandle& child,
              InodeAttributes* fields = nullptr) const;
  // Resolve the parent once. Duplicate names share one result. Inspect each status in input order.
  // Hash ordering improves page reuse across large random windows without changing result order.
  Status StatMany(DirectoryRef parent, const std::vector<std::string>& names, std::vector<StatResult>& out,
                  ReadOrder order = ReadOrder::kDirectoryHash) const;

  // Directory mutation, listing and shard placement.
  // A new directory defaults to the distinct NM count from the local CO snapshot.
  // The layout is immutable. kStriped selects all formatted shards even on a single-shard filesystem.
  // Ensure the final component is a directory. The parent must already exist.
  // Overloads returning an Entry retain exclusive creation semantics.
  Status Mkdir(std::string_view path) const;
  Status Mkdir(std::string_view path, Entry& out, DirectoryOptions options = {}) const;
  Status Mkdir(std::string_view path, Entry& out, DirectoryLayout layout) const;
  Status Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryOptions options = {}) const;
  Status Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryLayout layout) const;
  // Bind the new directory directly from its create reply, even if the name is moved immediately.
  Status Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryHandle& child,
               DirectoryOptions options = {}) const;
  Status Rmdir(std::string_view path) const;
  Status Rmdir(DirectoryRef parent, std::string_view name) const;
  // ListStatus visits direct children (or the named file). The recursive
  // overload of ListFiles visits only files. Paths are absolute. Returning
  // an error stops the walk. References are valid only for this callback.
  using Visitor = std::function<Status(std::string_view, const FileInfo&)>;

  Status ListStatusIterator(std::string_view path, StatusIterator& out, uint32_t page_size = 64, bool recursive = false,
                            bool files_only = false) const;
  Status ListStatus(std::string_view path, const Visitor& visit) const;
  // Match path components, returning absolute paths in byte order. No match for a pattern is OK.
  Status GlobStatus(std::string_view pattern, const Visitor& visit) const;
  // Logical splits only. No physical host or storage affinity is implied.
  Status GetFileBlocks(std::string_view path, uint64_t start, uint64_t length, BlockList& blocks) const;
  Status ListFiles(std::string_view path, bool recursive, const Visitor& visit) const;
  // Pass an empty cursor initially, then the last successful next. Stop when next is empty.
  Status ListFiles(DirectoryRef directory, std::string_view cursor, uint32_t limit, Listing& out) const;
  // Independent cursors for parallel enumeration. Placement is computed locally for a handle.
  Status ListShard(DirectoryRef directory, uint16_t shard, std::string_view cursor, uint32_t limit, Listing& out) const;
  Status GetDirectoryShards(DirectoryRef directory, std::vector<uint16_t>& out) const;
  Status ShardFor(DirectoryRef parent, std::string_view name, uint16_t& shard) const;

  // Symbolic links. Stat and listings describe the link itself. Native paths
  // never follow links. The OS resolves them when accessing the FUSE mount.
  // Create a metadata-only FIFO, Unix socket or device entry. Native data IO is unsupported.
  Status MakeNode(DirectoryRef parent, std::string_view name, SpecialNode node, CreationAttributes owner,
                  Entry& out) const;
  // Store the target verbatim (1..kMaxSymlinkBytes bytes, no NUL), even if
  // it does not exist. A nonzero expected inode rejects a replaced link.
  Status Symlink(std::string_view target, std::string_view path, FileInfo& out) const;
  Status Symlink(std::string_view target, DirectoryRef parent, std::string_view name, FileInfo& out,
                 CreationAttributes owner = {}) const;
  Status ReadLink(std::string_view path, std::string& target) const;
  Status ReadLink(DirectoryRef parent, std::string_view name, std::string& target, Inode expected = 0) const;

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
  // Refuse a link if the previously resolved source has been replaced.
  Status Link(DirectoryRef parent, std::string_view name, DirectoryRef new_parent, std::string_view new_name,
              Inode expected) const;
  Status Unlink(std::string_view path) const;
  Status Unlink(DirectoryRef parent, std::string_view name) const;

  // Replace the final XXXXXX with a random suffix and create exclusively.
  // On OUTCOME_UNKNOWN inspect the returned candidate before retrying.
  // NeoFS has no permission model. These names do not provide access control.
  Status Mkstemp(std::string& path_template, FileHandle& out) const;
  Status Mkdtemp(std::string& path_template) const;

  // Inspect and explicitly revoke a writer. Recovery preserves published data and
  // readers, and never opens a replacement writer. Shared writers return BUSY.
  Status GetWriterLease(std::string_view path, WriterLeaseInfo& out) const;
  Status IsFileClosed(std::string_view path, bool& closed) const;
  // Reuse the same ID after an uncertain result. A changed inode or writer returns CONFLICT.
  Status RecoverLease(std::string_view path, const WriterLeaseId& expected) const;
  // Inspect then recover. Retry an uncertain call on this client with the same absolute path.
  Status RecoverLease(std::string_view path, bool& recovered) const;

  // Open file descriptions, renewal and synchronization.
  // Automatic renewal lasts while the opening SDK and a descriptor are alive.
  // With auto_renew_files=false call RenewFile before kFileLeaseMs.
  // Creation or truncation and lease acquisition share one owner edit. The default
  // opens an existing file for reading and writing. Each successful open starts at zero.
  // kExclusive conflicts with every other writable open and with writes by name (BUSY).
  // Readers may coexist. The final duplicate close or owner-side expiry releases the lease.
  Status OpenFile(std::string_view path, FileHandle& out, OpenOptions options = {}) const;
  Status OpenFile(DirectoryRef parent, std::string_view name, FileHandle& out, OpenOptions options = {}) const;
  // Open an existing regular file for reading. Return stat fields from the
  // same inode grant. Optional POSIX headers require inode_attributes and
  // exclude xattrs. The caller closes the returned handle as for OpenFile.
  Status OpenRead(std::string_view path, FileHandle& out, FileInfo& info, InodeAttributes* fields = nullptr) const;
  Status OpenRead(DirectoryRef parent, std::string_view name, FileHandle& out, FileInfo& info,
                  InodeAttributes* fields = nullptr) const;
  // Exclusive streams. Missing parents are optional. Empty creation returns false on an existing name.
  Status CreateStream(std::string_view path, FileHandle& out, bool overwrite, bool create_parents) const;
  Status CreateEmptyFile(std::string_view path, bool& created) const;
  // Replace the binding with a fresh inode. Open readers and aliases retain the old one.
  Status CreateOrReplace(std::string_view path, FileHandle& out, WriterMode mode = WriterMode::kShared) const;
  // Open an existing file for sequential append. The initial position is the observed EOF.
  Status OpenAppend(std::string_view path, FileHandle& out, WriterMode mode = WriterMode::kShared) const;
  // Dup shares one lease, position and append flag but closes independently.
  // Supply an unopened or closed output. Ordinary C++ copies still close together.
  Status Dup(const FileHandle& source, FileHandle& out) const;
  Status GetFileFlags(const FileHandle& handle, FileFlags& out) const;
  Status SetAppend(const FileHandle& handle, bool enabled) const;  // Writable opens only.
  Status RenewFile(const FileHandle& handle) const;
  Status CloseFile(const FileHandle& handle) const;
  // The open inode may no longer have a name. FStat leaves name empty.
  Status FStat(const FileHandle& handle, FileInfo& out, InodeAttributes* fields = nullptr) const;
  // Set the mtime of the open file by its stable identity. The file must still have a name.
  Status SetModificationTime(const FileHandle& handle, int64_t mtime_ms) const;
  // Wait for pending metadata on this writable descriptor. May perform IO.
  Status Flush(const FileHandle& handle) const;
  // Both calls drain the descriptor batch, wait for durable publication
  // and verify that the lease is still live on the inode owner.
  Status FSync(const FileHandle& handle) const;
  Status FDataSync(const FileHandle& handle) const;
  // Check the directory inode and every placement shard after completed edits.
  // This does not snapshot the directory or recursively flush open children.
  Status FSync(const DirectoryHandle& directory) const;
  // Sequential and vectored IO.
  // Copies of a handle share one serialized position. Separate opens have
  // independent positions. Ordinary calls transfer up to kMaxRangeBytes.
  // ReadStream and progress-reporting Write keep one lock across fragments.
  Status ReadStream(const FileHandle& handle, uint32_t length, std::string& out,
                    uint32_t buffer_bytes = kMaxRangeBytes) const;
  Status PReadStream(const FileHandle& handle, uint64_t offset, uint32_t length, std::string& out,
                     uint32_t buffer_bytes = kMaxRangeBytes) const;
  // Read is short at EOF. Write accepts the entire buffer or reports an error.
  // On OUTCOME_UNKNOWN reconcile the write before proceeding or retrying.
  Status Read(const FileHandle& handle, uint32_t length, std::string& out) const;
  // Positioned, exact-length read across RPC boundaries. READ_PAST_END
  // leaves the result and sequential position unchanged.
  Status ReadFully(const FileHandle& handle, uint64_t offset, size_t length, std::string& out) const;
  Status Write(const FileHandle& handle, std::string_view data) const;
  // Bytes confirmed before an error. A lost reply can leave one more fragment committed.
  Status Write(const FileHandle& handle, std::string_view data, size_t& confirmed) const;
  // kData and kHole take an absolute offset. NOT_FOUND means at/past EOF
  // or no later data. EOF is an implicit hole when starting before EOF.
  Status Seek(const FileHandle& handle, int64_t displacement, SeekWhence whence, uint64_t& position) const;
  Status Tell(const FileHandle& handle, uint64_t& position) const;
  // Query bytes to EOF or advance by up to count bytes. Skip never moves a cursor back from past EOF.
  Status Available(const FileHandle& handle, uint64_t& bytes) const;
  Status Skip(const FileHandle& handle, int64_t count, uint64_t& skipped) const;
  // Independent, non-overlapping exact reads against a single lease, in caller order.
  // 1..4096 nonempty ranges, at most 16 MiB total. Failure leaves the output and cursor unchanged.
  Status ReadRanges(const FileHandle& handle, std::span<const ReadRange> ranges, std::vector<std::string>& out) const;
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
  // Individual requests transfer at most kMaxRangeBytes. Short reads at EOF succeed.
  // Unwritten ranges read as zero. Append returns the offset assigned by the inode owner.
  Status PRead(std::string_view path, uint64_t offset, uint32_t length, std::string& out) const;
  Status PRead(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length, std::string& out) const;
  Status PRead(const FileHandle& handle, uint64_t offset, uint32_t length, std::string& out) const;
  std::future<ReadResult> PReadAsync(std::string_view path, uint64_t offset, uint32_t length) const;
  std::future<ReadResult> PReadAsync(DirectoryRef parent, std::string_view name, uint64_t offset,
                                     uint32_t length) const;
  std::future<ReadResult> PReadAsync(const FileHandle& handle, uint64_t offset, uint32_t length) const;
  // A successful submission invokes done exactly once, possibly inline on
  // overload. Other submissions return an error without invoking done.
  // Keep the handle open until completion. Never block or reenter the SDK in done.
  using ReadCallback = std::function<void(ReadResult)>;
  Status PReadAsync(const FileHandle& handle, uint64_t offset, uint32_t length, ReadCallback done) const;
  Status PWrite(std::string_view path, uint64_t offset, std::string_view data) const;
  Status PWrite(DirectoryRef parent, std::string_view name, uint64_t offset, std::string_view data) const;
  // An aligned write through an automatically renewed exclusive handle may
  // return after the CS append. Use FSync or CloseFile to observe metadata
  // failures and require publication. Other readers can lag before the barrier.
  Status PWrite(const FileHandle& handle, uint64_t offset, std::string_view data) const;
  // Copies data before returning. Accepted async writes to a handle run
  // in submission order. The future has PWrite semantics. Always check it.
  // Flush, FSync and CloseFile wait for earlier submissions, even if the
  // caller drops the future. BUSY at admission leaves no pending work.
  std::future<Status> PWriteAsync(const FileHandle& handle, uint64_t offset, std::string_view data) const;
  // One atomic edit on a single open file. Supply 1..kMaxBatch nonempty ranges,
  // at most kMaxRangeBytes total. Later ranges win overlaps. No cursor movement.
  // An uncertain reply applies to the whole edit.
  Status MultiPWrite(const FileHandle& handle, std::span<const WriteRange> ranges) const;
  Status Append(std::string_view path, std::string_view data, uint64_t& offset) const;
  Status Append(DirectoryRef parent, std::string_view name, std::string_view data, uint64_t& offset) const;
  Status Append(const FileHandle& handle, std::string_view data, uint64_t& offset) const;
  // Like Truncate but never extend. The inode owner checks the live size in the same edit.
  Status Shrink(std::string_view path, uint64_t size) const;
  Status Truncate(std::string_view path, uint64_t size) const;
  Status Truncate(DirectoryRef parent, std::string_view name, uint64_t size) const;
  Status Truncate(const FileHandle& handle, uint64_t size) const;
  // A single inode edit. Full zeroed blocks become holes, with no physical reservation.
  Status AllocateRange(const FileHandle& handle, uint64_t offset, uint64_t length, RangeMode mode) const;

  // Namespace changes and bulk operations.
  // An existing directory receives the original basename. Resolve both paths against one cwd.
  // The final owner edit never replaces an existing name. The path walk has no snapshot.
  Status Move(std::string_view path, std::string_view target) const;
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
  // Immutable configuration and budget decisions for the local SDK. No RPC.
  Status GetConfigJson(std::string& text) const;
  // Local OpenMetrics document. No listener, metadata call or directory scan.
  Status GetMetricsText(std::string& text) const;
  Status GetStats(uint16_t shard, Stats& out) const;
  ClientStats GetClientStats() const;  // Local snapshot, all zeros before Open. No network traffic.

 private:
  friend class FileStream;
  friend class posix::File;
  Status HasType(std::string_view path, std::optional<bool> directory, bool& found) const;
  Status ReadNext(DirectoryStream& stream, std::optional<FileInfo>& entry, InodeAttributes* fields) const;
  void BindDirectory(Inode id, DirectoryHandle& out) const;
  enum class OpenMode { Standard, Replace, Append, WritePin, MountRead };
  // Mounts retain independent open descriptions. A live writable pin can
  // acquire a data lease without resolving the name a second time.
  Status AcquireWriter(const FileHandle& pin, WriterMode mode, FileHandle& out) const;
  Status OpenAt(DirectoryRef parent, std::string_view name, FileHandle& out, OpenOptions options, OpenMode mode,
                ReaderProof* revision = nullptr, FileInfo* info = nullptr, InodeAttributes* fields = nullptr) const;
  Status Walk(std::string_view path, bool recursive, bool files_only, const Visitor& visit,
              ContentSummary* counts) const;
  class Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace neofs::sdk
