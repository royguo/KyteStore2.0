#include <bit>

#include "../bridge.h"
#include "neofs/c/sdk.h"

using namespace neofs::sdk;
using namespace neofs::c_api;

extern "C" {
neofs_status_t neofs_create_file(neofs_client_t* c, const char* path, neofs_bytes_t bytes, neofs_file_info_t* out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Attribute(out, [&](FileInfo& info) { return c->sdk->CreateFile(path, info, Bytes(bytes)); });
  });
}
neofs_status_t neofs_read_file(neofs_client_t* c, const char* path, void* buffer, size_t capacity, size_t* size) {
  return Call([&]() -> Status {
    Require(c && path);
    return Buffer(buffer, capacity, size, [&](std::string& value) { return c->sdk->ReadFile(path, value); });
  });
}
neofs_status_t neofs_write_file(neofs_client_t* c, const char* path, neofs_bytes_t bytes) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->WriteFile(path, Bytes(bytes));
  });
}
neofs_status_t neofs_create_file_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_bytes_t bytes,
                                    neofs_file_info_t* out) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return Attribute(out, [&](FileInfo& info) { return c->sdk->CreateFile(Parent(parent), name, info, Bytes(bytes)); });
  });
}
neofs_status_t neofs_read_file_at(neofs_client_t* c, neofs_parent_t parent, const char* name, void* buffer,
                                  size_t capacity, size_t* size) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return Buffer(buffer, capacity, size,
                  [&](std::string& value) { return c->sdk->ReadFile(Parent(parent), name, value); });
  });
}
neofs_status_t neofs_write_file_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_bytes_t bytes) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return c->sdk->WriteFile(Parent(parent), name, Bytes(bytes));
  });
}
neofs_status_t neofs_get_writer_lease(neofs_client_t* c, const char* path, neofs_writer_lease_info_t* out) {
  return Call([&]() -> Status {
    Require(c && path && out);
    WriterLeaseInfo info;
    auto s = c->sdk->GetWriterLease(path, info);
    if (s.ok())
      *out = {info.active, info.exclusive, info.remaining_ms, std::bit_cast<neofs_writer_lease_id_t>(info.lease_id)};
    return s;
  });
}
neofs_status_t neofs_is_file_closed(neofs_client_t* c, const char* path, uint8_t* closed) {
  return Call([&]() -> Status {
    Require(c && path);
    return Predicate(closed, [&](bool& value) { return c->sdk->IsFileClosed(path, value); });
  });
}
neofs_status_t neofs_recover_lease(neofs_client_t* c, const char* path, const neofs_writer_lease_id_t* expected) {
  return Call([&]() -> Status {
    Require(c && path && expected);
    return c->sdk->RecoverLease(path, std::bit_cast<WriterLeaseId>(*expected));
  });
}
neofs_status_t neofs_open_file(neofs_client_t* c, const char* path, const neofs_open_options_t* options,
                               neofs_file_t** out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Make(out, [&](FileHandle& file) { return c->sdk->OpenFile(path, file, Flags(options)); });
  });
}
neofs_status_t neofs_open_file_at(neofs_client_t* c, neofs_parent_t parent, const char* name,
                                  const neofs_open_options_t* options, neofs_file_t** out) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return Make(out, [&](FileHandle& file) { return c->sdk->OpenFile(Parent(parent), name, file, Flags(options)); });
  });
}
neofs_status_t neofs_mkstemp(neofs_client_t* c, char* path_template, neofs_file_t** out) {
  return Call([&]() -> Status {
    Require(c && path_template);
    std::string x(path_template);
    auto s = Make(out, [&](FileHandle& file) { return c->sdk->Mkstemp(x, file); });
    if (s.ok() || s.code == KYTESTORE_OUTCOME_UNKNOWN) std::memcpy(path_template, x.c_str(), x.size() + 1);
    return s;
  });
}
neofs_status_t neofs_dup(neofs_client_t* c, const neofs_file_t* file, neofs_file_t** out) {
  return Call([&]() -> Status {
    Require(c && file);
    return Make(out, [&](FileHandle& copy) { return c->sdk->Dup(file->value, copy); });
  });
}
neofs_status_t neofs_fstat(neofs_client_t* c, const neofs_file_t* file, neofs_file_info_t* out) {
  return Call([&]() -> Status {
    Require(c && file);
    return Attribute(out, [&](FileInfo& info) { return c->sdk->FStat(file->value, info); });
  });
}
neofs_status_t neofs_get_file_flags(neofs_client_t* c, const neofs_file_t* file, neofs_file_flags_t* out) {
  return Call([&]() -> Status {
    Require(c && file && out);
    FileFlags x;
    auto s = c->sdk->GetFileFlags(file->value, x);
    if (s.ok()) {
      auto access = static_cast<uint8_t>(x.access);
      if (x.writer_mode == neofs::sdk::WriterMode::kExclusive) access |= NEOFS_EXCLUSIVE_WRITER;
      *out = {access, uint8_t(x.append)};
    }
    return s;
  });
}
neofs_status_t neofs_set_append(neofs_client_t* c, const neofs_file_t* file, uint8_t enable) {
  return Call([&]() -> Status {
    Require(c && file && enable <= 1);
    return c->sdk->SetAppend(file->value, enable);
  });
}
neofs_status_t neofs_renew_file(neofs_client_t* c, const neofs_file_t* file) {
  return Call([&]() -> Status {
    Require(c && file);
    return c->sdk->RenewFile(file->value);
  });
}
neofs_status_t neofs_flush(neofs_client_t* c, const neofs_file_t* file) {
  return Call([&]() -> Status {
    Require(c && file);
    return c->sdk->Flush(file->value);
  });
}
neofs_status_t neofs_sync(neofs_client_t* c, const neofs_file_t* file) {
  return Call([&]() -> Status {
    Require(c && file);
    return c->sdk->FSync(file->value);
  });
}
neofs_status_t neofs_data_sync(neofs_client_t* c, const neofs_file_t* file) {
  return Call([&]() -> Status {
    Require(c && file);
    return c->sdk->FDataSync(file->value);
  });
}
neofs_status_t neofs_close_file(neofs_client_t* c, const neofs_file_t* file) {
  return Call([&]() -> Status {
    Require(c && file);
    return c->sdk->CloseFile(file->value);
  });
}
void neofs_file_free(neofs_file_t* value) { delete value; }
neofs_status_t neofs_seek(neofs_client_t* c, const neofs_file_t* file, int64_t displacement, uint8_t whence,
                          uint64_t* out) {
  return Call([&]() -> Status {
    Require(c && file && out && whence <= NEOFS_SEEK_HOLE);
    return c->sdk->Seek(file->value, displacement, static_cast<SeekWhence>(whence), *out);
  });
}
neofs_status_t neofs_tell(neofs_client_t* c, const neofs_file_t* file, uint64_t* out) {
  return Call([&]() -> Status {
    Require(c && file && out);
    return c->sdk->Tell(file->value, *out);
  });
}
neofs_status_t neofs_read(neofs_client_t* c, const neofs_file_t* file, void* buffer, uint32_t length, size_t* size) {
  return Call([&]() -> Status {
    Require(c && file);
    return Buffer(buffer, length, size, [&](std::string& x) { return c->sdk->Read(file->value, length, x); });
  });
}
neofs_status_t neofs_write(neofs_client_t* c, const neofs_file_t* file, neofs_bytes_t bytes) {
  return Call([&]() -> Status {
    Require(c && file);
    return c->sdk->Write(file->value, Bytes(bytes));
  });
}
neofs_status_t neofs_read_fully(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, void* buffer,
                                size_t length) {
  return Call([&]() -> Status {
    Require(c && file);
    size_t count;
    return Buffer(buffer, length, &count,
                  [&](std::string& x) { return c->sdk->ReadFully(file->value, offset, length, x); });
  });
}
neofs_status_t neofs_readv(neofs_client_t* c, const neofs_file_t* file, const struct iovec* slices, size_t count,
                           uint32_t* bytes_read) {
  return Call([&]() -> Status {
    Require(c && file && (!count || slices) && count <= 1024 && bytes_read);
    return c->sdk->ReadV(file->value, {slices, count}, *bytes_read);
  });
}
neofs_status_t neofs_writev(neofs_client_t* c, const neofs_file_t* file, const struct iovec* slices, size_t count) {
  return Call([&]() -> Status {
    Require(c && file && (!count || slices) && count <= 1024);
    return c->sdk->WriteV(file->value, {slices, count});
  });
}
neofs_status_t neofs_preadv(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, const struct iovec* slices,
                            size_t count, uint32_t* bytes_read) {
  return Call([&]() -> Status {
    Require(c && file && (!count || slices) && count <= 1024 && bytes_read);
    return c->sdk->PReadV(file->value, offset, {slices, count}, *bytes_read);
  });
}
neofs_status_t neofs_pwritev(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, const struct iovec* slices,
                             size_t count) {
  return Call([&]() -> Status {
    Require(c && file && (!count || slices) && count <= 1024);
    return c->sdk->PWriteV(file->value, offset, {slices, count});
  });
}
neofs_status_t neofs_copy_file_range(neofs_client_t* c, const neofs_file_t* file, uint64_t from,
                                     const neofs_file_t* target, uint64_t to, uint64_t length, uint64_t* copied) {
  return Call([&]() -> Status {
    Require(c && file && target && copied);
    return c->sdk->CopyFileRange(file->value, from, target->value, to, length, *copied);
  });
}
neofs_status_t neofs_pread(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, void* buffer, uint32_t length,
                           size_t* size) {
  return Call([&]() -> Status {
    Require(c && file);
    return Buffer(buffer, length, size, [&](std::string& x) { return c->sdk->PRead(file->value, offset, length, x); });
  });
}
neofs_status_t neofs_pwrite(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, neofs_bytes_t bytes) {
  return Call([&]() -> Status {
    Require(c && file);
    return c->sdk->PWrite(file->value, offset, Bytes(bytes));
  });
}
neofs_status_t neofs_append(neofs_client_t* c, const neofs_file_t* file, neofs_bytes_t bytes, uint64_t* offset) {
  return Call([&]() -> Status {
    Require(c && file && offset);
    return c->sdk->Append(file->value, Bytes(bytes), *offset);
  });
}
neofs_status_t neofs_truncate(neofs_client_t* c, const neofs_file_t* file, uint64_t length) {
  return Call([&]() -> Status {
    Require(c && file);
    return c->sdk->Truncate(file->value, length);
  });
}
neofs_status_t neofs_pread_path(neofs_client_t* c, const char* path, uint64_t offset, void* buffer, uint32_t length,
                                size_t* size) {
  return Call([&]() -> Status {
    Require(c && path);
    return Buffer(buffer, length, size, [&](std::string& x) { return c->sdk->PRead(path, offset, length, x); });
  });
}
neofs_status_t neofs_pwrite_path(neofs_client_t* c, const char* path, uint64_t offset, neofs_bytes_t bytes) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->PWrite(path, offset, Bytes(bytes));
  });
}
neofs_status_t neofs_append_path(neofs_client_t* c, const char* path, neofs_bytes_t bytes, uint64_t* offset) {
  return Call([&]() -> Status {
    Require(c && path && offset);
    return c->sdk->Append(path, Bytes(bytes), *offset);
  });
}
neofs_status_t neofs_truncate_path(neofs_client_t* c, const char* path, uint64_t length) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->Truncate(path, length);
  });
}
neofs_status_t neofs_pread_at(neofs_client_t* c, neofs_parent_t parent, const char* name, uint64_t offset, void* buffer,
                              uint32_t length, size_t* size) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return Buffer(buffer, length, size,
                  [&](std::string& x) { return c->sdk->PRead(Parent(parent), name, offset, length, x); });
  });
}
neofs_status_t neofs_pwrite_at(neofs_client_t* c, neofs_parent_t parent, const char* name, uint64_t offset,
                               neofs_bytes_t bytes) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return c->sdk->PWrite(Parent(parent), name, offset, Bytes(bytes));
  });
}
neofs_status_t neofs_append_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_bytes_t bytes,
                               uint64_t* offset) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent) && offset);
    return c->sdk->Append(Parent(parent), name, Bytes(bytes), *offset);
  });
}
neofs_status_t neofs_truncate_at(neofs_client_t* c, neofs_parent_t parent, const char* name, uint64_t length) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return c->sdk->Truncate(Parent(parent), name, length);
  });
}
neofs_status_t neofs_multi_pwrite(neofs_client_t* c, const neofs_file_t* file, const neofs_write_range_t* ranges,
                                  size_t count) {
  return Call([&]() -> Status {
    Require(c && file && ranges && count && count <= kMaxBatch);
    std::vector<WriteRange> input;
    for (size_t i = 0; i < count; ++i) input.push_back({ranges[i].offset, Bytes(ranges[i].bytes)});
    return c->sdk->MultiPWrite(file->value, input);
  });
}

neofs_status_t neofs_create_or_replace(neofs_client_t* c, const char* path, neofs_file_t** out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Make(out, [&](FileHandle& handle) { return c->sdk->CreateOrReplace(path, handle); });
  });
}
neofs_status_t neofs_open_append(neofs_client_t* c, const char* path, neofs_file_t** out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Make(out, [&](FileHandle& handle) { return c->sdk->OpenAppend(path, handle); });
  });
}
neofs_status_t neofs_available(neofs_client_t* c, const neofs_file_t* file, uint64_t* bytes) {
  return Call([&]() -> Status {
    Require(c && file && bytes);
    return c->sdk->Available(file->value, *bytes);
  });
}
neofs_status_t neofs_skip(neofs_client_t* c, const neofs_file_t* file, int64_t count, uint64_t* skipped) {
  return Call([&]() -> Status {
    Require(c && file && skipped);
    return c->sdk->Skip(file->value, count, *skipped);
  });
}
neofs_status_t neofs_read_ranges(neofs_client_t* c, const neofs_file_t* file, const neofs_read_range_t* ranges,
                                 size_t count) {
  return Call([&]() -> Status {
    Require(c && file);
    return ExactRanges(ranges, count,
                       [&](auto& inputs, auto& data) { return c->sdk->ReadRanges(file->value, inputs, data); });
  });
}
neofs_status_t neofs_shrink(neofs_client_t* c, const char* path, uint64_t length) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->Shrink(path, length);
  });
}
}  // extern "C"
