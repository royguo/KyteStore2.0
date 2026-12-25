#pragma once

#include <array>
#include <functional>

#include "components/overlap.h"
#include "neofs/sdk.h"
#include "sdk/io/read_queue.h"
#include "sdk/io/stream_buffer.h"
#include "sdk/io/write_queue.h"
#include "sdk/lease/open_file.h"
#include "sdk/lease/recovery.h"
#include "sdk/path/path.h"
#include "sdk/path/paths.h"
#include "sdk/rpc/inode_client.h"

namespace neofs::sdk {
class Client::Impl {
 public:
  internal::StreamBudget input_budget;   // All retained read-ahead windows for this client.
  internal::StreamBudget output_budget;  // All unsubmitted sequential buffers for this client.
  internal::InodeClient ops;             // Owns the peer, cached format and admission budget.
  Options requested;    // This instance only. Compare caller overrides with the effective resource plan on demand.
  FilesystemInfo info;  // Immutable identity, published only after a successful Open.

  internal::RecoveryAttempts recoveries;  // Shared by native and HDFS views of this client.
  internal::Paths paths;                  // Local URI and working directory, isolated from other SDKs.
  // Whole-file and partial reads have distinct RPCs. Handle ranges may
  // share one RPC across files, so they use a single independent counter.
  std::array<components::Overlap<256>, 2> directory_readers;  // Indexed by whole-file mode, then parent hash.
  components::Overlap<1> handle_readers;                      // One group for positioned reads through handles.
  bool batch_handles = false;                  // Respect explicit single-item or single-slot read configurations.
  std::unique_ptr<internal::ReadQueue> reads;  // Destroy and drain before releasing the peer or format.

  std::unique_ptr<internal::WriteQueue> writes;  // Join accepted writes before shutting down ops.

  Status Open(const Options& options) {
    auto s = ops.Open(options);
    if (s.ok()) s = ops.GetFilesystemInfo(info);
    if (s.ok()) {
      requested = options;
      paths.Open(info);
      const auto limits = ops.GetClientStats();
      input_budget.Configure(limits.settings.streams.read_budget_bytes.value(),
                             limits.settings.streams.read_ahead_bytes, ops.WorkBudget());
      output_budget.Configure(limits.settings.streams.write_budget_bytes.value(),
                              limits.settings.streams.write_buffer_bytes, ops.WorkBudget());
      writes = std::make_unique<internal::WriteQueue>(
          ops.Runtime(), limits,
          [this](OpenToken file, std::span<const WriteRange> ranges) {
            if (ranges.size() == 1) return ops.PWrite(file, ranges.front().offset, ranges.front().data);
            return ops.MultiPWrite(file, ranges, true);
          },
          [this](std::span<const Request> rows) { return ops.TryAppend(rows); });
      batch_handles = limits.settings.max_reads_per_rpc > 1 && limits.settings.async_read_depth > 1;
      reads = std::make_unique<internal::ReadQueue>(ops.Runtime(), ops, limits, info.shard_count,
                                                    [this](DirectoryRef ref, Inode& id) { return Resolve(ref, id); });
    }
    return s;
  }
  enum class Use { Metadata, Read, Write, Close };
  Status Check(const FileHandle& h, Use use = Use::Metadata) const {
    if (!info.filesystem_id) return Error(KYTESTORE_CLOSED);
    const auto& state = h.state_;
    if (!state || state->file->cluster != info.cluster_id || state->file->filesystem != info.filesystem_id ||
        state->file->key.inode != h.inode || state->file->key.token != h.token)
      return {KYTESTORE_INVALID_ARGUMENT, "invalid file handle for this filesystem"};
    if (state->closed || (use != Use::Close && ops.ReaderClosed(state->file->key))) return Error(KYTESTORE_CLOSED);
    if ((use == Use::Write && state->file->access == FileAccess::kReadOnly) ||
        (use == Use::Read && state->file->access == FileAccess::kWriteOnly))
      return {KYTESTORE_INVALID_ARGUMENT, "operation conflicts with file access mode"};
    return {};
  }
  auto LookupDirectory() const {
    return [this](Inode id, std::string_view name, Entry& out) { return ops.ResolveName(id, name, out); };
  }
  bool Normalize(DirectoryRef& ref, std::string& storage) const {
    auto* path = std::get_if<std::string_view>(&ref);
    return !path || paths.Normalize(*path, storage);
  }

  // Return the exact directory reached by this operation, including a racing mkdir winner.
  Status EnsureDirectory(std::string_view absolute, DirectoryOptions options, DirectoryHandle* parent) const;

  Status Resolve(DirectoryRef ref, Inode& id) const {
    if (!info.filesystem_id) return Error(KYTESTORE_CLOSED);
    std::string storage;
    if (!Normalize(ref, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (auto* path = std::get_if<std::string_view>(&ref))
      return internal::PathResolver::Resolve(*path, id, LookupDirectory());
    const auto& handle = std::get<DirectoryHandle>(ref);
    if (!handle.directory_ || handle.cluster_ != info.cluster_id || handle.filesystem_ != info.filesystem_id)
      return {KYTESTORE_INVALID_ARGUMENT, "invalid directory handle for this filesystem"};
    id = handle.directory_;
    return {};
  }

  Status At(DirectoryRef ref, auto apply) const {
    Inode id;
    auto s = Resolve(ref, id);
    return s.ok() ? apply(id) : s;
  }

  // The first caller goes straight to the owner. Overlapping reads can
  // reuse the existing async queue with no new timer or worker pool.
  Status Concurrent(const auto& ticket, std::string& out, auto direct, auto queued) {
    if (!reads) return Error(KYTESTORE_CLOSED);
    if (!ticket.Shared()) return direct();
    auto result = queued();
    if (result.status.ok()) out = std::move(result.data);
    return std::move(result.status);
  }

  Status Point(DirectoryRef ref, std::string_view name, uint64_t offset, uint32_t length, bool whole,
               std::string& out) {
    std::string storage;
    if (!Normalize(ref, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
    // A global reader count made completely independent directories wait
    // on the same workers. Hash only local identities, without resolving
    // paths early or retaining the caller's path beyond this operation.
    uint64_t key;
    if (auto* path = std::get_if<std::string_view>(&ref)) {
      key = std::hash<std::string_view>{}(*path);
    } else {
      const auto id = std::get<DirectoryHandle>(ref).directory_;
      key = (id ^ (id >> 16)) * 0x9e3779b97f4a7c15ULL;
      key ^= key >> 32;
    }
    return Concurrent(
        directory_readers[whole].Track(key), out,
        [&] {
          return At(ref, [&](Inode id) {
            return whole ? ops.ReadFile(id, name, out) : ops.PRead(id, name, offset, length, out);
          });
        },
        [&] { return reads->WaitPoint(ref, name, offset, length, whole); });
  }

  Status ReadAt(OpenToken key, uint64_t offset, uint32_t length, std::string& out) {
    auto direct = [&] { return ops.PRead(key, offset, length, out); };
    // Keep large reads off the shared queue. One buffered response may
    // otherwise fill an entire small-file window.
    if (!batch_handles || length > kMaxFileBytes) return direct();
    return Concurrent(handle_readers.Track(0), out, direct, [&] { return reads->WaitHandle(key, offset, length); });
  }

  Status Parents(DirectoryRef from, DirectoryRef to, auto apply) const {
    if (!info.filesystem_id) return Error(KYTESTORE_CLOSED);
    Inode first, second;
    Status s;
    auto* a = std::get_if<std::string_view>(&from);
    auto* b = std::get_if<std::string_view>(&to);
    if (a && b) {
      std::string left, right;
      const auto base = a->starts_with('/') && b->starts_with('/') ? std::string{} : paths.Get();
      if (!paths.Normalize(*a, left, base) || !paths.Normalize(*b, right, base))
        return Error(KYTESTORE_INVALID_ARGUMENT);
      s = internal::PathResolver::Pair(*a, *b, first, second, LookupDirectory());
    } else {
      s = Resolve(from, first);
      if (s.ok()) s = Resolve(to, second);
    }
    return s.ok() ? apply(first, second) : s;
  }
};

}  // namespace neofs::sdk
