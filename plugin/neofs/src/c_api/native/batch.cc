#include "../bridge.h"
#include "neofs/c/sdk.h"

namespace neofs::c_api {
using namespace neofs::sdk;
static std::vector<std::string> Names(const char* const* names, size_t count) {
  std::vector<std::string> result;
  result.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    Require(names[i]);
    result.emplace_back(names[i]);
  }
  return result;
}
static std::vector<RangeInput> RangeInputs(const neofs_range_t* ranges, size_t count) {
  std::vector<RangeInput> input;
  input.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    const auto& r = ranges[i];
    Require(r.name);
    input.push_back({r.name, r.offset, r.length});
  }
  return input;
}
static Status FileBatch(const neofs_file_input_t* files, size_t count, neofs_batch_t** out, auto run) {
  std::vector<FileInput> input;
  input.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    Require(files[i].name);
    if (files[i].bytes.size > kMaxFileBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    input.push_back({files[i].name, std::string(Bytes(files[i].bytes))});
  }
  return Batch(out, [&](std::vector<BatchResult>& rows) { return run(input, rows); });
}
static IngestOptions Tuning(const neofs_ingest_options_t* opts) {
  IngestOptions value;
  if (opts && opts->rpc_buffer_bytes) value.rpc_buffer_bytes = opts->rpc_buffer_bytes;
  if (opts && opts->max_files_per_rpc) value.max_files_per_rpc = opts->max_files_per_rpc;
  return value;
}
}  // namespace neofs::c_api

using namespace neofs::sdk;
using namespace neofs::c_api;

extern "C" {
size_t neofs_batch_size(const neofs_batch_t* batch) { return batch ? batch->rows.size() : 0; }
neofs_status_t neofs_batch_get(const neofs_batch_t* batch, size_t index, neofs_result_t* out) {
  return Call([&]() -> Status {
    Require(batch && out);
    if (index >= batch->rows.size()) return Error(KYTESTORE_OUT_OF_RANGE);
    const auto& x = batch->rows[index];
    *out = {x.status.code, Info(x.entry), {x.data.data(), x.data.size()}};
    return {};
  });
}
void neofs_batch_free(neofs_batch_t* value) { delete value; }
neofs_status_t neofs_stat_many(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                               uint8_t order, neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && names && count && count <= kMaxReadBatch && order <= NEOFS_DIRECTORY_HASH);
    return Batch(out, [&](std::vector<BatchResult>& rows) {
      return c->sdk->StatMany(Parent(parent), Names(names, count), rows, static_cast<ReadOrder>(order));
    });
  });
}
neofs_status_t neofs_pread_files(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                                 uint8_t order, neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && names && count && count <= kMaxReadBatch && order <= NEOFS_DIRECTORY_HASH);
    return Batch(out, [&](std::vector<BatchResult>& rows) {
      return c->sdk->PRead(Parent(parent), Names(names, count), rows, static_cast<ReadOrder>(order));
    });
  });
}
neofs_status_t neofs_pread_files_async(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                                       uint8_t order, neofs_future_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && names && count && count <= kMaxReadBatch && order <= NEOFS_DIRECTORY_HASH);
    return Submit(
        out, [&] { return c->sdk->PReadAsync(Parent(parent), Names(names, count), static_cast<ReadOrder>(order)); });
  });
}
neofs_status_t neofs_multi_pread(neofs_client_t* c, neofs_parent_t parent, const neofs_range_t* ranges, size_t count,
                                 neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && ranges && count && count <= kMaxReadBatch);
    auto input = RangeInputs(ranges, count);
    return Batch(out, [&](std::vector<BatchResult>& rows) { return c->sdk->MultiPRead(Parent(parent), input, rows); });
  });
}
neofs_status_t neofs_multi_pread_async(neofs_client_t* c, neofs_parent_t parent, const neofs_range_t* ranges,
                                       size_t count, neofs_future_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && ranges && count && count <= kMaxReadBatch);
    auto input = RangeInputs(ranges, count);
    return Submit(out, [&] { return c->sdk->MultiPReadAsync(Parent(parent), input); });
  });
}
neofs_status_t neofs_create_files(neofs_client_t* c, neofs_parent_t parent, const neofs_file_input_t* files,
                                  size_t count, neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && files && count && count <= kMaxBatch);
    return FileBatch(files, count, out,
                     [&](const auto& input, auto& rows) { return c->sdk->CreateFiles(Parent(parent), input, rows); });
  });
}
neofs_status_t neofs_write_files(neofs_client_t* c, neofs_parent_t parent, const neofs_file_input_t* files,
                                 size_t count, neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && files && count && count <= kMaxBatch);
    return FileBatch(files, count, out,
                     [&](const auto& input, auto& rows) { return c->sdk->WriteFiles(Parent(parent), input, rows); });
  });
}
neofs_status_t neofs_unlink_many(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                                 neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && names && count && count <= kMaxBatch);
    return Batch(out, [&](std::vector<BatchResult>& rows) {
      return c->sdk->UnlinkMany(Parent(parent), Names(names, count), rows);
    });
  });
}
neofs_status_t neofs_rename_many(neofs_client_t* c, neofs_parent_t parent, neofs_parent_t destination,
                                 const neofs_rename_input_t* moves, size_t count, uint8_t mode, neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && moves && count && count <= kMaxRenameBatch && mode <= NEOFS_REPLACE);
    std::vector<RenameInput> input;
    for (size_t i = 0; i < count; ++i) {
      Require(moves[i].name && moves[i].target);
      input.push_back({moves[i].name, moves[i].target});
    }
    return Batch(out, [&](std::vector<BatchResult>& rows) {
      return c->sdk->RenameMany(Parent(parent), Parent(destination), input, rows, static_cast<RenameMode>(mode));
    });
  });
}
neofs_status_t neofs_ingest_paths(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                                  const neofs_ingest_options_t* options, neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && names && count && count <= kMaxIngestBatch);
    return Batch(out, [&](std::vector<BatchResult>& rows) {
      return c->sdk->IngestFiles(Parent(parent), Names(names, count), rows, Tuning(options));
    });
  });
}
neofs_status_t neofs_ingest_files(neofs_client_t* c, neofs_parent_t parent, const neofs_file_source_t* files,
                                  size_t count, const neofs_ingest_options_t* options, neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(c && Valid(parent) && files && count && count <= kMaxIngestBatch);
    std::vector<FileSource> input;
    for (size_t i = 0; i < count; ++i) {
      auto f = files[i];
      Require(f.name && (!f.size || f.read));
      input.push_back({f.name, f.size, [f](uint64_t offset, uint32_t length, std::string& data) {
                         data.resize(length);
                         uint32_t written = 0;
                         auto code = f.read(f.context, offset, data.data(), length, &written);
                         if (code != KYTESTORE_OK) return Error(code);
                         return Error(written == length ? KYTESTORE_OK : KYTESTORE_IO_ERROR);
                       }});
    }
    return Batch(out, [&](std::vector<BatchResult>& rows) {
      return c->sdk->IngestFiles(Parent(parent), input, rows, Tuning(options));
    });
  });
}
neofs_status_t neofs_pwrite_async(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, neofs_bytes_t bytes,
                                  neofs_future_t** out) {
  return Call([&]() -> Status {
    Require(c && file);
    return Submit(out, [&] { return c->sdk->PWriteAsync(file->value, offset, Bytes(bytes)); });
  });
}
neofs_status_t neofs_pread_async(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, uint32_t length,
                                 neofs_future_t** out) {
  return Call([&]() -> Status {
    Require(c && file);
    return Submit(out, [&] { return c->sdk->PReadAsync(file->value, offset, length); });
  });
}
neofs_status_t neofs_pread_path_async(neofs_client_t* c, const char* path, uint64_t offset, uint32_t length,
                                      neofs_future_t** out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Submit(out, [&] { return c->sdk->PReadAsync(path, offset, length); });
  });
}
neofs_status_t neofs_read_file_async(neofs_client_t* c, const char* path, neofs_future_t** out) {
  return Call([&]() -> Status {
    Require(c && path);
    return Submit(out, [&] { return c->sdk->ReadFileAsync(path); });
  });
}
neofs_status_t neofs_pread_at_async(neofs_client_t* c, neofs_parent_t parent, const char* name, uint64_t offset,
                                    uint32_t length, neofs_future_t** out) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return Submit(out, [&] { return c->sdk->PReadAsync(Parent(parent), name, offset, length); });
  });
}
neofs_status_t neofs_read_file_at_async(neofs_client_t* c, neofs_parent_t parent, const char* name,
                                        neofs_future_t** out) {
  return Call([&]() -> Status {
    Require(c && name && Valid(parent));
    return Submit(out, [&] { return c->sdk->ReadFileAsync(Parent(parent), name); });
  });
}
neofs_status_t neofs_future_get(neofs_future_t* future, neofs_batch_t** out) {
  return Call([&]() -> Status {
    Require(future);
    return Batch(out, [&](std::vector<BatchResult>& rows) -> Status {
      if (auto* write = std::get_if<std::future<Status>>(&future->result)) {
        if (!write->valid()) return Error(KYTESTORE_CLOSED);
        auto s = write->get();
        rows.push_back({s, {}, {}});
        return s;
      }
      if (auto* point = std::get_if<std::future<ReadResult>>(&future->result)) {
        if (!point->valid()) return Error(KYTESTORE_CLOSED);
        auto x = point->get();
        rows.push_back({x.status, {}, std::move(x.data)});
        return x.status;
      }
      auto& group = std::get<std::future<ReadBatchResult>>(future->result);
      if (!group.valid()) return Error(KYTESTORE_CLOSED);
      auto x = group.get();
      rows = std::move(x.rows);
      return x.status;
    });
  });
}
void neofs_future_free(neofs_future_t* value) { delete value; }

}  // extern "C"
