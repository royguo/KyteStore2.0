#pragma once

#include <cstring>
#include <utility>

#include "neofs/c/types.h"
#include "neofs/sdk.h"

struct neofs_client {
  // A C stream can retain the same client while its opaque wrapper is released.
  std::shared_ptr<neofs::sdk::Client> sdk = std::make_shared<neofs::sdk::Client>();
};
struct neofs_file {
  neofs::sdk::FileHandle value;  // A descriptor, explicitly closed before release.
};
struct neofs_dir {
  neofs::sdk::DirectoryHandle value;  // Resolved, immutable identity.
};
struct neofs_stream {
  neofs::sdk::DirectoryStream value;  // Serialized by the caller.
};
struct neofs_position {
  neofs::sdk::DirectoryPosition value;  // Opaque, scoped to one directory stream.
};
struct neofs_listing {
  neofs::sdk::Listing value;  // Owns the binary continuation cursor.
};
struct neofs_batch {
  std::vector<neofs::sdk::BatchResult> rows;  // Owns all returned payloads.
};
struct neofs_future {
  std::variant<std::future<neofs::sdk::Status>, std::future<neofs::sdk::ReadResult>,
               std::future<neofs::sdk::ReadBatchResult>>
      result;  // Single consumption.
};

namespace neofs::c_api {
using sdk::DirectoryRef;
using sdk::FileAccess;
using sdk::FileInfo;
using sdk::OpenOptions;
using sdk::Status;
// Convert exceptions at the ABI boundary, including allocation failures
// while preparing input. Validate every output before a mutating call.
struct Invalid {};
inline void Require(bool valid) {
  if (!valid) throw Invalid{};
}
inline Status Error(kytestore_status_t code) { return {code, {}}; }
neofs_status_t Report(const Status& status) noexcept;
template <typename Fn>
neofs_status_t Call(Fn&& fn) noexcept {
  try {
    return Report(fn());
  } catch (const Invalid&) {
    return Report(Error(KYTESTORE_INVALID_ARGUMENT));
  } catch (const std::bad_alloc&) {
    return Report(Error(KYTESTORE_OUT_OF_MEMORY));
  } catch (...) {
    return Report(Error(KYTESTORE_INTERNAL));
  }
}

inline bool Valid(neofs_parent_t ref) { return bool(ref.path) != bool(ref.handle); }
inline DirectoryRef Parent(neofs_parent_t ref) {
  Require(Valid(ref));
  if (ref.handle) return ref.handle->value;
  return std::string_view(ref.path);
}
inline std::string_view Bytes(neofs_bytes_t bytes) {
  Require(!bytes.size || bytes.data);
  return {bytes.data ? static_cast<const char*>(bytes.data) : "", bytes.size};
}
inline neofs_file_info_t Info(const FileInfo& row) {
  neofs_file_info_t out{};
  Require(row.name.size() <= NEOFS_NAME_MAX);
  std::memcpy(out.name, row.name.data(), row.name.size());
  out.inode = row.inode;
  out.size = row.size;
  out.nlink = row.nlink;
  out.directory = row.directory;
  out.striped = row.IsStriped();
  out.creation_time_ms = row.creation_time_ms;
  out.modification_time_ms = row.modification_time_ms;
  out.access_time_ms = row.access_time_ms;
  out.block_size = row.BlockSize();
  out.replication = row.Replication();
  return out;
}
inline OpenOptions Flags(const neofs_open_options_t* opts) {
  if (!opts) return {};
  const auto access = opts->access & ~NEOFS_EXCLUSIVE_WRITER;
  Require(access <= NEOFS_WRITE_ONLY && opts->create <= 1 && opts->exclusive <= 1 && opts->truncate <= 1 &&
          opts->append <= 1);
  return {static_cast<FileAccess>(access),
          bool(opts->create),
          bool(opts->exclusive),
          bool(opts->truncate),
          bool(opts->append),
          (opts->access & NEOFS_EXCLUSIVE_WRITER) ? sdk::WriterMode::kExclusive : sdk::WriterMode::kShared};
}

template <typename Handle, typename Fn>
Status Make(Handle** out, Fn&& fn) {
  Require(out);
  auto item = std::make_unique<Handle>();
  auto s = fn(item->value);
  if (s.ok()) *out = item.release();
  return s;
}
template <typename Fn>
Status Attribute(neofs_file_info_t* out, Fn&& fn) {
  Require(out);
  FileInfo info;
  auto s = fn(info);
  if (s.ok()) *out = Info(info);
  return s;
}
template <typename Fn>
Status Buffer(void* buffer, size_t size, size_t* n, Fn&& fn) {
  Require(n && (!size || buffer));
  std::string data;
  auto s = fn(data);
  if (!s.ok()) return s;
  *n = data.size();
  if (size < data.size()) return Error(KYTESTORE_OUT_OF_RANGE);
  if (!data.empty()) std::memcpy(buffer, data.data(), data.size());
  return {};
}

inline neofs_block_list_t Blocks(const sdk::BlockList& list) {
  return {list.first, list.count, list.file_size, list.block_size};
}

template <typename Fn>
Status ExactRanges(const neofs_read_range_t* ranges, size_t count, Fn&& read) {
  Require(ranges && count && count <= sdk::kMaxReadBatch);
  std::vector<sdk::ReadRange> requests;
  requests.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    Require(ranges[i].buffer && ranges[i].length);
    requests.push_back({ranges[i].offset, ranges[i].length});
  }
  std::vector<std::string> data;
  auto s = read(requests, data);
  if (!s.ok()) return s;
  for (size_t i = 0; i < count; ++i) std::memcpy(ranges[i].buffer, data[i].data(), data[i].size());
  return {};
}

template <typename Fn>
Status Predicate(uint8_t* found, Fn&& query) {
  Require(found);
  bool value;
  auto s = query(value);
  if (s.ok()) *found = value;
  return s;
}

template <typename Fn>
Status Text(char* buffer, size_t capacity, size_t* required, Fn&& fn) {
  return Buffer(buffer, capacity, required, [&](std::string& text) {
    auto s = fn(text);
    if (s.ok()) text.push_back(0);
    return s;
  });
}

template <typename Fn>
Status Submit(neofs_future_t** out, Fn&& fn) {
  Require(out);
  auto future = std::make_unique<neofs_future_t>();
  future->result = fn();
  *out = future.release();
  return {};
}

template <typename Fn>
Status Batch(neofs_batch_t** out, Fn&& fn) {
  Require(out);
  auto batch = std::make_unique<neofs_batch_t>();
  auto s = fn(batch->rows);
  // A transport failure can follow a committed prefix. Never discard
  // per-item outcomes that the application needs for reconciliation.
  if (s.ok() || !batch->rows.empty()) *out = batch.release();
  return s;
}
}  // namespace neofs::c_api
