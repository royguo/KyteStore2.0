#include "neofs/hdfs/filesystem.h"

#include "../bridge.h"
#include "neofs/c/hdfs.h"

namespace neofs::c_api {
namespace hdfs = sdk::hdfs;
static_assert(NEOFS_PATH_MAX == sdk::kMaxPathBytes);

// A percent-encoded URI can exceed the fixed C record even for a legal path.
// Preserve its raw absolute bytes, including for filters and pull iterators.
static hdfs::FileSystem Records(sdk::Client& client) { return hdfs::FileSystem(client, hdfs::PathFormat::kAbsolute); }

static void CopyStatus(const hdfs::FileStatus& src, neofs_hdfs_file_status_t& dst) {
  Require(src.path.size() <= NEOFS_PATH_MAX);
  std::memcpy(dst.path, src.path.c_str(), src.path.size() + 1);
  dst.length = src.length;
  dst.directory = src.directory;
  dst.block_size = src.block_size;
  dst.replication = src.replication;
  dst.modification_time_ms = src.modification_time_ms;
  dst.access_time_ms = src.access_time_ms;
}
static hdfs::FileSystem::Visitor Visitor(neofs_hdfs_visitor_t visit, void* context) {
  Require(visit);
  return [=](const hdfs::FileStatus& row) {
    neofs_hdfs_file_status_t value{};
    CopyStatus(row, value);
    return Error(visit(context, &value));
  };
}
}  // namespace neofs::c_api

using namespace neofs::sdk;
using namespace neofs::c_api;

struct neofs_hdfs_iterator {
  std::shared_ptr<Client> owner;  // Keep the borrowed client alive through EOF.
  hdfs::StatusIterator cursor;    // One bounded native cursor.
};
static hdfs::PathFilter Filter(neofs_hdfs_path_filter_t filter, void* context) {
  if (!filter) return {};
  return [=](std::string_view path) { return filter(context, std::string(path).c_str()) != 0; };
}
static hdfs::FileSystem::LocatedVisitor Located(neofs_hdfs_located_visitor_t visit, void* context) {
  Require(visit);
  return [=](const hdfs::LocatedFileStatus& row) {
    neofs_hdfs_file_status_t status{};
    CopyStatus(row.status, status);
    auto blocks = Blocks(row.blocks);
    return Error(visit(context, &status, &blocks));
  };
}
extern "C" {
neofs_status_t neofs_hdfs_get_scheme(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](auto& x) { return hdfs::FileSystem(*c->sdk).GetScheme(x); });
  });
}
neofs_status_t neofs_hdfs_get_home_directory(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](auto& x) { return hdfs::FileSystem(*c->sdk).GetHomeDirectory(x); });
  });
}
neofs_status_t neofs_hdfs_get_uri(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](auto& x) { return hdfs::FileSystem(*c->sdk).GetUri(x); });
  });
}
neofs_status_t neofs_hdfs_get_working_directory(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](auto& x) { return hdfs::FileSystem(*c->sdk).GetWorkingDirectory(x); });
  });
}
neofs_status_t neofs_hdfs_set_working_directory(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return hdfs::FileSystem(*c->sdk).SetWorkingDirectory(path);
  });
}
neofs_status_t neofs_hdfs_resolve_path(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                       size_t* required) {
  return Call([&]() -> Status {
    Require(c && path);
    return Text(buffer, capacity, required, [&](auto& x) { return hdfs::FileSystem(*c->sdk).ResolvePath(path, x); });
  });
}
neofs_status_t neofs_hdfs_make_qualified(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                         size_t* required) {
  return Call([&]() -> Status {
    Require(c && path);
    return Text(buffer, capacity, required, [&](auto& x) { return hdfs::FileSystem(*c->sdk).MakeQualified(path, x); });
  });
}
neofs_status_t neofs_hdfs_get_default_block_size(neofs_client_t* c, uint64_t* bytes) {
  return Call([&]() -> Status {
    Require(c && bytes);
    *bytes = hdfs::FileSystem(*c->sdk).GetDefaultBlockSize();
    return {};
  });
}
neofs_status_t neofs_hdfs_get_default_replication(neofs_client_t* c, uint16_t* copies) {
  return Call([&]() -> Status {
    Require(c && copies);
    *copies = hdfs::FileSystem(*c->sdk).GetDefaultReplication();
    return {};
  });
}
neofs_status_t neofs_hdfs_get_used(neofs_client_t* c, const char* path, uint64_t* bytes) {
  return Call([&]() -> Status {
    Require(c && path && bytes);
    return hdfs::FileSystem(*c->sdk).GetUsed(path, *bytes);
  });
}
neofs_status_t neofs_hdfs_get_status(neofs_client_t* c, neofs_hdfs_fs_status_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    hdfs::FsStatus x;
    auto s = hdfs::FileSystem(*c->sdk).GetStatus(x);
    if (s.ok()) *out = {x.capacity.value_or(UINT64_MAX), x.used, x.remaining.value_or(UINT64_MAX)};
    return s;
  });
}
neofs_status_t neofs_hdfs_get_file_status(neofs_client_t* c, const char* path, neofs_hdfs_file_status_t* out) {
  return Call([&]() -> Status {
    Require(c && path && out);
    hdfs::FileStatus x;
    auto s = Records(*c->sdk).GetFileStatus(path, x);
    if (s.ok()) CopyStatus(x, *out);
    return s;
  });
}
neofs_status_t neofs_hdfs_exists(neofs_client_t* c, const char* path, uint8_t* found) {
  return Call([&]() -> Status {
    Require(c && path && found);
    bool value;
    auto s = hdfs::FileSystem(*c->sdk).Exists(path, value);
    if (s.ok()) *found = value;
    return s;
  });
}
neofs_status_t neofs_hdfs_set_times(neofs_client_t* c, const char* path, int64_t mtime_ms, int64_t atime_ms) {
  return Call([&]() -> Status {
    Require(c && path);
    return hdfs::FileSystem(*c->sdk).SetTimes(path, mtime_ms, atime_ms);
  });
}
neofs_status_t neofs_hdfs_mkdir(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return hdfs::FileSystem(*c->sdk).Mkdir(path);
  });
}
neofs_status_t neofs_hdfs_mkdirs(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return hdfs::FileSystem(*c->sdk).Mkdirs(path);
  });
}
neofs_status_t neofs_hdfs_get_content_summary(neofs_client_t* c, const char* path, neofs_content_summary_t* out) {
  return Call([&]() -> Status {
    Require(c && path && out);
    ContentSummary x;
    auto s = hdfs::FileSystem(*c->sdk).GetContentSummary(path, x);
    if (s.ok()) *out = {x.file_count, x.directory_count, x.length};
    return s;
  });
}
neofs_status_t neofs_hdfs_get_file_statuses(neofs_client_t* c, const char* const* paths, size_t count,
                                            neofs_hdfs_visitor_t visit, void* context) {
  return Call([&]() -> Status {
    Require(c && (paths || !count));
    auto yield = Visitor(visit, context);
    std::vector<std::string> names;
    names.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      Require(paths[i]);
      names.emplace_back(paths[i]);
    }
    std::vector<hdfs::FileStatus> rows;
    auto s = Records(*c->sdk).GetFileStatuses(names, rows);
    if (!s.ok()) return s;
    for (const auto& row : rows) {
      s = yield(row);
      if (!s.ok()) return s;
    }
    return {};
  });
}
neofs_status_t neofs_hdfs_list_status(neofs_client_t* c, const char* path, neofs_hdfs_visitor_t visit, void* context) {
  return Call([&]() -> Status {
    Require(c && path);
    return Records(*c->sdk).ListStatus(path, Visitor(visit, context));
  });
}
neofs_status_t neofs_hdfs_list_files(neofs_client_t* c, const char* path, uint8_t recursive, neofs_hdfs_visitor_t visit,
                                     void* context) {
  return Call([&]() -> Status {
    Require(c && path && recursive <= 1);
    return Records(*c->sdk).ListFiles(path, recursive, Visitor(visit, context));
  });
}
neofs_status_t neofs_hdfs_is_file_closed(neofs_client_t* c, const char* path, uint8_t* closed) {
  return Call([&]() -> Status {
    Require(c && path);
    return Predicate(closed, [&](bool& value) { return hdfs::FileSystem(*c->sdk).IsFileClosed(path, value); });
  });
}
neofs_status_t neofs_hdfs_recover_lease(neofs_client_t* c, const char* path, uint8_t* recovered) {
  return Call([&]() -> Status {
    Require(c && path);
    return Predicate(recovered, [&](bool& value) { return hdfs::FileSystem(*c->sdk).RecoverLease(path, value); });
  });
}
neofs_status_t neofs_hdfs_is_file(neofs_client_t* c, const char* path, uint8_t* found) {
  return Call([&]() -> Status {
    Require(c && path);
    return Predicate(found, [&](bool& value) { return hdfs::FileSystem(*c->sdk).IsFile(path, value); });
  });
}
neofs_status_t neofs_hdfs_is_directory(neofs_client_t* c, const char* path, uint8_t* found) {
  return Call([&]() -> Status {
    Require(c && path);
    return Predicate(found, [&](bool& value) { return hdfs::FileSystem(*c->sdk).IsDirectory(path, value); });
  });
}
neofs_status_t neofs_hdfs_get_file_block_locations(neofs_client_t* c, const char* path, uint64_t start, uint64_t length,
                                                   neofs_block_list_t* out) {
  return Call([&]() -> Status {
    Require(c && path && out);
    BlockList list;
    auto s = hdfs::FileSystem(*c->sdk).GetFileBlockLocations(path, start, length, list);
    if (s.ok()) *out = Blocks(list);
    return s;
  });
}
neofs_status_t neofs_hdfs_rename_with_result(neofs_client_t* c, const char* source, const char* destination,
                                             uint8_t* renamed) {
  return Call([&]() -> Status {
    Require(c && source && destination);
    return Predicate(renamed,
                     [&](bool& value) { return hdfs::FileSystem(*c->sdk).Rename(source, destination, value); });
  });
}
neofs_status_t neofs_hdfs_rename(neofs_client_t* c, const char* source, const char* destination) {
  return Call([&]() -> Status {
    Require(c && source && destination);
    return hdfs::FileSystem(*c->sdk).Rename(source, destination);
  });
}
neofs_status_t neofs_hdfs_delete_with_result(neofs_client_t* c, const char* path, uint8_t recursive, uint8_t* removed) {
  return Call([&]() -> Status {
    Require(c && path && recursive <= 1);
    return Predicate(removed, [&](bool& value) { return hdfs::FileSystem(*c->sdk).Delete(path, recursive, value); });
  });
}
neofs_status_t neofs_hdfs_delete(neofs_client_t* c, const char* path, uint8_t recursive) {
  return Call([&]() -> Status {
    Require(c && path && recursive <= 1);
    return hdfs::FileSystem(*c->sdk).Delete(path, recursive);
  });
}
neofs_status_t neofs_hdfs_glob_status(neofs_client_t* c, const char* pattern, neofs_hdfs_visitor_t visit,
                                      void* context) {
  return Call([&]() -> Status {
    Require(c && pattern);
    return Records(*c->sdk).GlobStatus(pattern, Visitor(visit, context));
  });
}
neofs_status_t neofs_hdfs_list_located_status(neofs_client_t* c, const char* path, neofs_hdfs_located_visitor_t visit,
                                              void* context) {
  return neofs_hdfs_list_located_status_filtered(c, path, nullptr, visit, context);
}
neofs_status_t neofs_hdfs_create_new_file(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return hdfs::FileSystem(*c->sdk).CreateNewFile(path);
  });
}
neofs_status_t neofs_hdfs_truncate(neofs_client_t* c, const char* path, uint64_t length) {
  return Call([&]() -> Status {
    Require(c && path);
    return hdfs::FileSystem(*c->sdk).Truncate(path, length);
  });
}
neofs_status_t neofs_hdfs_has_path_capability(neofs_client_t* c, const char* path, const char* capability,
                                              uint8_t* supported) {
  return Call([&]() -> Status {
    Require(c && path && capability && supported);
    bool value;
    auto s = hdfs::FileSystem(*c->sdk).HasPathCapability(path, capability, value);
    if (s.ok()) *supported = value;
    return s;
  });
}
neofs_status_t neofs_hdfs_rename_exact(neofs_client_t* c, const char* source, const char* destination,
                                       uint8_t overwrite) {
  return Call([&]() -> Status {
    Require(c && source && destination && overwrite <= 1);
    return hdfs::FileSystem(*c->sdk).Rename(source, destination,
                                            overwrite ? RenameMode::kReplace : RenameMode::kNoReplace);
  });
}
neofs_status_t neofs_hdfs_get_file_block_locations_from_status(const neofs_hdfs_file_status_t* file, uint64_t start,
                                                               uint64_t length, neofs_block_list_t* out) {
  return Call([&]() -> Status {
    Require(file && out && file->directory <= 1 && (file->directory || file->block_size));
    *out = Blocks(BlockList::ForLength(file->length, file->directory ? 0 : file->block_size, start, length));
    return {};
  });
}
neofs_status_t neofs_hdfs_create_if_absent(neofs_client_t* c, const char* path, uint8_t* created) {
  return Call([&]() -> Status {
    Require(c && path && created);
    bool value;
    auto s = hdfs::FileSystem(*c->sdk).CreateNewFile(path, value);
    if (s.ok()) *created = value;
    return s;
  });
}
neofs_status_t neofs_hdfs_list_status_filtered(neofs_client_t* c, const char* const* paths, size_t count,
                                               neofs_hdfs_path_filter_t filter, neofs_hdfs_visitor_t visit,
                                               void* context) {
  return Call([&]() -> Status {
    Require(c && (!count || paths) && visit);
    std::vector<std::string_view> names;
    names.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      Require(paths[i]);
      names.emplace_back(paths[i]);
    }
    return Records(*c->sdk).ListStatus(names, Filter(filter, context), Visitor(visit, context));
  });
}
neofs_status_t neofs_hdfs_glob_status_filtered(neofs_client_t* c, const char* pattern, neofs_hdfs_path_filter_t filter,
                                               neofs_hdfs_visitor_t visit, void* context) {
  return Call([&]() -> Status {
    Require(c && pattern);
    return Records(*c->sdk).GlobStatus(pattern, Filter(filter, context), Visitor(visit, context));
  });
}
neofs_status_t neofs_hdfs_list_located_status_filtered(neofs_client_t* c, const char* path,
                                                       neofs_hdfs_path_filter_t filter,
                                                       neofs_hdfs_located_visitor_t visit, void* context) {
  return Call([&]() -> Status {
    Require(c && path);
    return Records(*c->sdk).ListLocatedStatus(path, Filter(filter, context), Located(visit, context));
  });
}
neofs_status_t neofs_hdfs_list_files_located(neofs_client_t* c, const char* path, uint8_t recursive,
                                             neofs_hdfs_located_visitor_t visit, void* context) {
  return Call([&]() -> Status {
    Require(c && path && recursive <= 1);
    return Records(*c->sdk).ListFilesLocated(path, recursive, Located(visit, context));
  });
}
neofs_status_t neofs_hdfs_list_status_iterator(neofs_client_t* c, const char* path, uint32_t page_size,
                                               neofs_hdfs_iterator_t** out) {
  return Call([&]() -> Status {
    Require(c && path && out && !*out);
    auto it = std::make_unique<neofs_hdfs_iterator>();
    it->owner = c->sdk;
    auto s = Records(*it->owner).ListStatusIterator(path, it->cursor, page_size);
    if (s.ok()) *out = it.release();
    return s;
  });
}
neofs_status_t neofs_hdfs_list_files_iterator(neofs_client_t* c, const char* path, uint8_t recursive,
                                              uint32_t page_size, neofs_hdfs_iterator_t** out) {
  return Call([&]() -> Status {
    Require(c && path && recursive <= 1 && out && !*out);
    auto it = std::make_unique<neofs_hdfs_iterator>();
    it->owner = c->sdk;
    auto s = Records(*it->owner).ListFiles(path, recursive, it->cursor, page_size);
    if (s.ok()) *out = it.release();
    return s;
  });
}
neofs_status_t neofs_hdfs_iterator_next(neofs_hdfs_iterator_t* it, neofs_hdfs_file_status_t* row,
                                        neofs_block_list_t* blocks, uint8_t* present) {
  return Call([&]() -> Status {
    Require(it && row && present);
    std::optional<hdfs::LocatedFileStatus> value;
    auto s = it->cursor.Next(value);
    if (!s.ok()) return s;
    if (value) {
      CopyStatus(value->status, *row);
      if (blocks) *blocks = Blocks(value->blocks);
    }
    *present = value.has_value();
    return {};
  });
}
void neofs_hdfs_iterator_free(neofs_hdfs_iterator_t* it) { delete it; }
}  // extern "C"
