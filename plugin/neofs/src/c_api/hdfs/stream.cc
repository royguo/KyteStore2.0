#include "../bridge.h"
#include "neofs/c/hdfs.h"
#include "neofs/hdfs/filesystem.h"

namespace neofs::c_api {
namespace hdfs = sdk::hdfs;
// The stream closes before the final client reference is released. This
// also handles a C caller releasing its client before freeing all streams.
template <class Stream>
struct OwnedStream {
  std::shared_ptr<sdk::Client> owner;  // Shared native client, retained until successful close.
  Stream value;                        // Borrows owner, no second SDK or descriptor.
};
template <class Handle, class Fn>
static neofs_status_t Bind(neofs_client_t* c, const char* path, Handle** out, Fn open) {
  return Call([&]() -> Status {
    Require(c && path && out && !*out);
    auto stream = std::make_unique<Handle>();
    stream->owner = c->sdk;
    auto s = open(hdfs::FileSystem(*stream->owner), path, stream->value);
    if (s.ok()) *out = stream.release();
    return s;
  });
}
static neofs_status_t Close(auto* stream) {
  return Call([&]() -> Status {
    Require(stream);
    auto s = stream->value.Close();
    // A failed buffered write and the owner close can have different
    // outcomes. Keep the client alive while a descriptor still needs it.
    if (!stream->value.IsOpen()) stream->owner.reset();
    return s;
  });
}
static neofs_status_t Position(auto* stream, uint64_t* offset) {
  return Call([&]() -> Status {
    Require(stream && offset);
    return stream->value.GetPos(*offset);
  });
}
}  // namespace neofs::c_api

struct neofs_hdfs_input_stream : neofs::c_api::OwnedStream<neofs::sdk::hdfs::InputStream> {};
struct neofs_hdfs_output_stream : neofs::c_api::OwnedStream<neofs::sdk::hdfs::OutputStream> {};

using namespace neofs::sdk;
using namespace neofs::c_api;
extern "C" {
neofs_status_t neofs_hdfs_open_with_buffer(neofs_client_t* c, const char* path, uint32_t buffer_bytes,
                                           neofs_hdfs_input_stream_t** out) {
  return Bind(c, path, out, [buffer_bytes](const auto& fs, const char* name, auto& stream) {
    return fs.Open(name, buffer_bytes, stream);
  });
}
neofs_status_t neofs_hdfs_open_with_hint(neofs_client_t* c, const char* path, uint32_t initial_bytes,
                                         neofs_hdfs_input_stream_t** out) {
  return Bind(c, path, out, [initial_bytes](const auto& fs, const char* name, auto& stream) {
    return fs.OpenWithHint(name, initial_bytes, stream);
  });
}
neofs_status_t neofs_hdfs_open(neofs_client_t* c, const char* path, neofs_hdfs_input_stream_t** out) {
  return Bind(c, path, out, [](const auto& fs, const char* name, auto& stream) { return fs.Open(name, stream); });
}
neofs_status_t neofs_hdfs_create(neofs_client_t* c, const char* path, neofs_hdfs_output_stream_t** out) {
  return Bind(c, path, out, [](const auto& fs, const char* name, auto& stream) { return fs.Create(name, stream); });
}
neofs_status_t neofs_hdfs_create_with_overwrite(neofs_client_t* c, const char* path, uint8_t overwrite,
                                                neofs_hdfs_output_stream_t** out) {
  return Bind(c, path, out, [overwrite](const auto& fs, const char* name, auto& stream) {
    Require(overwrite <= 1);
    return fs.Create(name, overwrite, stream);
  });
}
neofs_status_t neofs_hdfs_create_non_recursive(neofs_client_t* c, const char* path, uint8_t overwrite,
                                               neofs_hdfs_output_stream_t** out) {
  return Bind(c, path, out, [overwrite](const auto& fs, const char* name, auto& stream) {
    Require(overwrite <= 1);
    return fs.CreateNonRecursive(name, overwrite, stream);
  });
}
neofs_status_t neofs_hdfs_write_progress(neofs_hdfs_output_stream_t* stream, neofs_bytes_t data, size_t* confirmed) {
  return Call([&]() -> Status {
    Require(stream && confirmed);
    return stream->value.Write(Bytes(data), *confirmed);
  });
}
neofs_status_t neofs_hdfs_input_has_capability(neofs_hdfs_input_stream_t* stream, const char* name,
                                               uint8_t* supported) {
  return Call([&]() -> Status {
    Require(stream && name && supported);
    *supported = stream->value.HasCapability(name);
    return {};
  });
}
neofs_status_t neofs_hdfs_output_has_capability(neofs_hdfs_output_stream_t* stream, const char* name,
                                                uint8_t* supported) {
  return Call([&]() -> Status {
    Require(stream && name && supported);
    *supported = stream->value.HasCapability(name);
    return {};
  });
}
neofs_status_t neofs_hdfs_append(neofs_client_t* c, const char* path, neofs_hdfs_output_stream_t** out) {
  return Bind(c, path, out, [](const auto& fs, const char* name, auto& stream) { return fs.Append(name, stream); });
}
neofs_status_t neofs_hdfs_get_visible_length(neofs_hdfs_input_stream_t* stream, uint64_t* bytes) {
  return Call([&]() -> Status {
    Require(stream && bytes);
    return stream->value.GetVisibleLength(*bytes);
  });
}
neofs_status_t neofs_hdfs_available(neofs_hdfs_input_stream_t* stream, uint64_t* bytes) {
  return Call([&]() -> Status {
    Require(stream && bytes);
    return stream->value.Available(*bytes);
  });
}
neofs_status_t neofs_hdfs_skip(neofs_hdfs_input_stream_t* stream, int64_t count, uint64_t* skipped) {
  return Call([&]() -> Status {
    Require(stream && skipped);
    return stream->value.Skip(count, *skipped);
  });
}
neofs_status_t neofs_hdfs_read_vectored(neofs_hdfs_input_stream_t* stream, const neofs_read_range_t* ranges,
                                        size_t count) {
  return Call([&]() -> Status {
    Require(stream);
    return ExactRanges(ranges, count,
                       [&](auto& inputs, auto& data) { return stream->value.ReadVectored(inputs, data); });
  });
}
neofs_status_t neofs_hdfs_read(neofs_hdfs_input_stream_t* stream, void* buffer, uint32_t length, size_t* size) {
  return Call([&]() -> Status {
    Require(stream);
    return Buffer(buffer, length, size, [&](std::string& data) { return stream->value.Read(length, data); });
  });
}
neofs_status_t neofs_hdfs_pread(neofs_hdfs_input_stream_t* stream, uint64_t offset, void* buffer, uint32_t length,
                                size_t* size) {
  return Call([&]() -> Status {
    Require(stream);
    return Buffer(buffer, length, size, [&](std::string& data) { return stream->value.Read(offset, length, data); });
  });
}
neofs_status_t neofs_hdfs_read_fully(neofs_hdfs_input_stream_t* stream, uint64_t offset, void* buffer, size_t length) {
  return Call([&]() -> Status {
    Require(stream);
    size_t count;
    return Buffer(buffer, length, &count,
                  [&](std::string& data) { return stream->value.ReadFully(offset, length, data); });
  });
}
neofs_status_t neofs_hdfs_seek(neofs_hdfs_input_stream_t* stream, int64_t offset) {
  return Call([&]() -> Status {
    Require(stream);
    return stream->value.Seek(offset);
  });
}
neofs_status_t neofs_hdfs_input_get_pos(neofs_hdfs_input_stream_t* stream, uint64_t* offset) {
  return Position(stream, offset);
}
neofs_status_t neofs_hdfs_input_close(neofs_hdfs_input_stream_t* stream) { return Close(stream); }
void neofs_hdfs_input_free(neofs_hdfs_input_stream_t* stream) { delete stream; }
neofs_status_t neofs_hdfs_write_buffered(neofs_hdfs_output_stream_t* stream, neofs_bytes_t data) {
  return Call([&]() -> Status {
    Require(stream);
    return stream->value.WriteBuffered(Bytes(data));
  });
}
neofs_status_t neofs_hdfs_write(neofs_hdfs_output_stream_t* stream, neofs_bytes_t data) {
  return Call([&]() -> Status {
    Require(stream);
    return stream->value.Write(Bytes(data));
  });
}
neofs_status_t neofs_hdfs_flush(neofs_hdfs_output_stream_t* stream) {
  return Call([&]() -> Status {
    Require(stream);
    return stream->value.Flush();
  });
}
neofs_status_t neofs_hdfs_hflush(neofs_hdfs_output_stream_t* stream) {
  return Call([&]() -> Status {
    Require(stream);
    return stream->value.HFlush();
  });
}
neofs_status_t neofs_hdfs_hsync(neofs_hdfs_output_stream_t* stream) {
  return Call([&]() -> Status {
    Require(stream);
    return stream->value.HSync();
  });
}
neofs_status_t neofs_hdfs_output_get_pos(neofs_hdfs_output_stream_t* stream, uint64_t* offset) {
  return Position(stream, offset);
}
neofs_status_t neofs_hdfs_output_close(neofs_hdfs_output_stream_t* stream) { return Close(stream); }
void neofs_hdfs_output_free(neofs_hdfs_output_stream_t* stream) { delete stream; }
}  // extern "C"
