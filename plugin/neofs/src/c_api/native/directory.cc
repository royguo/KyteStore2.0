#include "../bridge.h"
#include "neofs/c/sdk.h"

using namespace neofs::sdk;
using namespace neofs::c_api;

static_assert(NEOFS_AUTO_SHARDS == DirectoryOptions::kAutomatic);
static_assert(NEOFS_ALL_SHARDS == DirectoryOptions::kAllShards);

extern "C" {
neofs_status_t neofs_stat(neofs_client_t* c, const char* path, neofs_file_info_t* out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Attribute(out, [&](FileInfo& info) { return c->sdk->Stat(path, info); });
  });
}
neofs_status_t neofs_stat_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_file_info_t* out) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return Attribute(out, [&](FileInfo& info) { return c->sdk->Stat(Parent(parent), name, info); });
  });
}
neofs_status_t neofs_set_times(neofs_client_t* c, const char* path, int64_t mtime_ms, int64_t atime_ms) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->SetTimes(path, mtime_ms, atime_ms);
  });
}
neofs_status_t neofs_exists(neofs_client_t* c, const char* path, uint8_t* found) {
  return Call([&]() -> Status {
    Require(c && path && found);
    bool value;
    auto s = c->sdk->Exists(path, value);
    if (s.ok()) *found = value;
    return s;
  });
}
neofs_status_t neofs_remove(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->Remove(path);
  });
}
neofs_status_t neofs_ensure_directory(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->Mkdir(path);
  });
}
neofs_status_t neofs_mkdir(neofs_client_t* c, const char* path, uint32_t stripes, neofs_file_info_t* out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Attribute(out, [&](FileInfo& info) { return c->sdk->Mkdir(path, info, DirectoryOptions{stripes}); });
  });
}
neofs_status_t neofs_rmdir(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->Rmdir(path);
  });
}
neofs_status_t neofs_unlink(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->Unlink(path);
  });
}
neofs_status_t neofs_link(neofs_client_t* c, const char* path, const char* target) {
  return Call([&]() -> Status {
    Require(c && path && target);
    return c->sdk->Link(path, target);
  });
}
neofs_status_t neofs_rename(neofs_client_t* c, const char* path, const char* target, uint8_t mode) {
  return Call([&]() -> Status {
    Require(c && path && target && mode <= NEOFS_REPLACE);
    return c->sdk->Rename(path, target, static_cast<RenameMode>(mode));
  });
}
neofs_status_t neofs_mkdir_at(neofs_client_t* c, neofs_parent_t parent, const char* name, uint32_t stripes,
                              neofs_file_info_t* out) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return Attribute(
        out, [&](FileInfo& info) { return c->sdk->Mkdir(Parent(parent), name, info, DirectoryOptions{stripes}); });
  });
}
neofs_status_t neofs_rmdir_at(neofs_client_t* c, neofs_parent_t parent, const char* name) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return c->sdk->Rmdir(Parent(parent), name);
  });
}
neofs_status_t neofs_unlink_at(neofs_client_t* c, neofs_parent_t parent, const char* name) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return c->sdk->Unlink(Parent(parent), name);
  });
}
neofs_status_t neofs_link_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_parent_t destination,
                             const char* target) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent) && target && Valid(destination));
    return c->sdk->Link(Parent(parent), name, Parent(destination), target);
  });
}
neofs_status_t neofs_rename_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_parent_t destination,
                               const char* target, uint8_t mode) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent) && target && Valid(destination) && mode <= NEOFS_REPLACE);
    return c->sdk->Rename(Parent(parent), name, Parent(destination), target, static_cast<RenameMode>(mode));
  });
}
neofs_status_t neofs_mkdir_all(neofs_client_t* c, const char* path, uint32_t stripes) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->MkdirAll(path, {stripes});
  });
}
neofs_status_t neofs_mkdtemp(neofs_client_t* c, char* path_template) {
  return Call([&]() -> Status {
    Require(c && path_template);
    std::string x(path_template);
    auto s = c->sdk->Mkdtemp(x);
    if (s.ok() || s.code == KYTESTORE_OUTCOME_UNKNOWN) std::memcpy(path_template, x.c_str(), x.size() + 1);
    return s;
  });
}
uint64_t neofs_directory_hash(const char* name) { return name ? DirectoryHash(name) : 0; }
neofs_status_t neofs_open_dir(neofs_client_t* c, const char* path, neofs_dir_t** out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Make(out, [&](DirectoryHandle& dir) { return c->sdk->OpenDir(path, dir); });
  });
}
void neofs_dir_free(neofs_dir_t* value) { delete value; }
neofs_status_t neofs_sync_dir(neofs_client_t* c, const neofs_dir_t* dir) {
  return Call([&]() -> Status {
    Require(c && dir);
    return c->sdk->FSync(dir->value);
  });
}
neofs_status_t neofs_get_directory_shards(neofs_client_t* c, neofs_parent_t parent, uint16_t* shards, size_t capacity,
                                          size_t* count) {
  return Call([&]() -> Status {
    Require(c && count && (!capacity || shards));
    std::vector<uint16_t> x;
    auto s = c->sdk->GetDirectoryShards(Parent(parent), x);
    if (!s.ok()) return s;
    *count = x.size();
    if (capacity < x.size()) return Error(KYTESTORE_OUT_OF_RANGE);
    std::copy(x.begin(), x.end(), shards);
    return {};
  });
}
neofs_status_t neofs_shard_for(neofs_client_t* c, neofs_parent_t parent, const char* name, uint16_t* out) {
  return Call([&]() -> Status {
    Require(c && name && out);
    return c->sdk->ShardFor(Parent(parent), name, *out);
  });
}
neofs_status_t neofs_open_stream(neofs_client_t* c, neofs_parent_t parent, uint32_t page_size, neofs_stream_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent));
    return Make(out, [&](DirectoryStream& stream) {
      return parent.path ? c->sdk->OpenDir(parent.path, stream, page_size)
                         : c->sdk->OpenDir(parent.handle->value, stream, page_size);
    });
  });
}
neofs_status_t neofs_get_dir_handle(neofs_client_t* c, const neofs_stream_t* stream, neofs_dir_t** out) {
  return Call([&]() -> Status {
    Require(c && stream);
    return Make(out, [&](DirectoryHandle& dir) { return c->sdk->GetDirHandle(stream->value, dir); });
  });
}
neofs_status_t neofs_read_dir(neofs_client_t* c, neofs_stream_t* stream, neofs_file_info_t* out, uint8_t* eof) {
  return Call([&]() -> Status {
    Require(c && stream && out && eof);
    std::optional<FileInfo> x;
    auto s = c->sdk->ReadDir(stream->value, x);
    if (s.ok()) {
      *eof = !x;
      if (x) *out = Info(*x);
    }
    return s;
  });
}
neofs_status_t neofs_tell_dir(neofs_client_t* c, const neofs_stream_t* stream, neofs_position_t** out) {
  return Call([&]() -> Status {
    Require(c && stream);
    return Make(out, [&](DirectoryPosition& pos) { return c->sdk->TellDir(stream->value, pos); });
  });
}
void neofs_position_free(neofs_position_t* value) { delete value; }
neofs_status_t neofs_seek_dir(neofs_client_t* c, neofs_stream_t* stream, const neofs_position_t* position) {
  return Call([&]() -> Status {
    Require(c && stream && position);
    return c->sdk->SeekDir(stream->value, position->value);
  });
}
neofs_status_t neofs_rewind_dir(neofs_client_t* c, neofs_stream_t* stream) {
  return Call([&]() -> Status {
    Require(c && stream);
    return c->sdk->RewindDir(stream->value);
  });
}
neofs_status_t neofs_close_dir(neofs_client_t* c, neofs_stream_t* stream) {
  return Call([&]() -> Status {
    Require(c && stream);
    return c->sdk->CloseDir(stream->value);
  });
}
void neofs_stream_free(neofs_stream_t* value) { delete value; }
neofs_status_t neofs_list_status(neofs_client_t* c, const char* path, neofs_visitor_t visitor, void* context) {
  return Call([&]() -> Status {
    Require(c && path && visitor);
    auto visit = [&](std::string_view path, const FileInfo& info) {
      auto entry = Info(info);
      return Error(visitor(context, path.data(), &entry));
    };
    return c->sdk->ListStatus(path, visit);
  });
}
neofs_status_t neofs_list_files(neofs_client_t* c, const char* path, uint8_t recursive, neofs_visitor_t visitor,
                                void* context) {
  return Call([&]() -> Status {
    Require(c && path && visitor && recursive <= 1);
    auto visit = [&](std::string_view path, const FileInfo& info) {
      auto entry = Info(info);
      return Error(visitor(context, path.data(), &entry));
    };
    return c->sdk->ListFiles(path, bool(recursive), visit);
  });
}
neofs_status_t neofs_list_page(neofs_client_t* c, neofs_parent_t parent, neofs_bytes_t cursor, uint32_t limit,
                               neofs_listing_t** out) {
  return Call([&]() -> Status {
    Require(c);
    return Make(out, [&](Listing& x) { return c->sdk->ListFiles(Parent(parent), Bytes(cursor), limit, x); });
  });
}
neofs_status_t neofs_list_shard(neofs_client_t* c, neofs_parent_t parent, uint16_t shard, neofs_bytes_t cursor,
                                uint32_t limit, neofs_listing_t** out) {
  return Call([&]() -> Status {
    Require(c);
    return Make(out, [&](Listing& x) { return c->sdk->ListShard(Parent(parent), shard, Bytes(cursor), limit, x); });
  });
}
size_t neofs_listing_size(const neofs_listing_t* x) { return x ? x->value.entries.size() : 0; }
neofs_status_t neofs_listing_get(const neofs_listing_t* x, size_t i, neofs_file_info_t* out) {
  return Call([&]() -> Status {
    Require(x && out);
    if (i >= x->value.entries.size()) return Error(KYTESTORE_OUT_OF_RANGE);
    *out = Info(x->value.entries[i]);
    return {};
  });
}
neofs_bytes_t neofs_listing_next(const neofs_listing_t* x) {
  return x ? neofs_bytes_t{x->value.next.data(), x->value.next.size()} : neofs_bytes_t{};
}
void neofs_listing_free(neofs_listing_t* value) { delete value; }

neofs_status_t neofs_is_file(neofs_client_t* c, const char* path, uint8_t* found) {
  return Call([&]() -> Status {
    Require(c && path);
    return Predicate(found, [&](bool& value) { return (*c->sdk).IsFile(path, value); });
  });
}
neofs_status_t neofs_is_directory(neofs_client_t* c, const char* path, uint8_t* found) {
  return Call([&]() -> Status {
    Require(c && path);
    return Predicate(found, [&](bool& value) { return (*c->sdk).IsDirectory(path, value); });
  });
}
neofs_status_t neofs_get_file_blocks(neofs_client_t* c, const char* path, uint64_t start, uint64_t length,
                                     neofs_block_list_t* out) {
  return Call([&]() -> Status {
    Require(c && path && out);
    BlockList list;
    auto s = (*c->sdk).GetFileBlocks(path, start, length, list);
    if (s.ok()) *out = Blocks(list);
    return s;
  });
}
neofs_status_t neofs_block_at(const neofs_block_list_t* blocks, uint64_t index, uint64_t* offset, uint64_t* length) {
  return Call([&]() -> Status {
    Require(blocks && offset && length);
    BlockList list{blocks->first, blocks->count, blocks->file_size, blocks->block_size};
    auto location = list.At(index);
    if (!location) return Error(KYTESTORE_OUT_OF_RANGE);
    *offset = location->offset;
    *length = location->length;
    return {};
  });
}
neofs_status_t neofs_move(neofs_client_t* c, const char* source, const char* destination) {
  return Call([&]() -> Status {
    Require(c && source && destination);
    return c->sdk->Move(source, destination);
  });
}
neofs_status_t neofs_remove_tree_with_result(neofs_client_t* c, const char* path, uint8_t* removed) {
  return Call([&]() -> Status {
    Require(c && path);
    return Predicate(removed, [&](bool& value) { return c->sdk->RemoveTree(path, value); });
  });
}
neofs_status_t neofs_remove_tree(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->RemoveTree(path);
  });
}
neofs_status_t neofs_glob_status(neofs_client_t* c, const char* pattern, neofs_visitor_t visitor, void* context) {
  return Call([&]() -> Status {
    Require(c && pattern && visitor);
    return c->sdk->GlobStatus(pattern, [&](std::string_view path, const FileInfo& row) {
      auto entry = Info(row);
      return Error(visitor(context, path.data(), &entry));
    });
  });
}
}  // extern "C"
