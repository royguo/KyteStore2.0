#include "neofs/hdfs/filesystem.h"

#include "../bridge.h"
#include "neofs/c/hdfs.h"

namespace neofs::c_api {
namespace hdfs = sdk::hdfs;
static_assert(NEOFS_PATH_MAX == sdk::kMaxPathBytes);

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

extern "C" {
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
    auto s = hdfs::FileSystem(*c->sdk).GetFileStatus(path, x);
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
neofs_status_t neofs_hdfs_list_status(neofs_client_t* c, const char* path, neofs_hdfs_visitor_t visit, void* context) {
  return Call([&]() -> Status {
    Require(c && path);
    return hdfs::FileSystem(*c->sdk).ListStatus(path, Visitor(visit, context));
  });
}
neofs_status_t neofs_hdfs_list_files(neofs_client_t* c, const char* path, uint8_t recursive, neofs_hdfs_visitor_t visit,
                                     void* context) {
  return Call([&]() -> Status {
    Require(c && path && recursive <= 1);
    return hdfs::FileSystem(*c->sdk).ListFiles(path, recursive, Visitor(visit, context));
  });
}
}  // extern "C"
