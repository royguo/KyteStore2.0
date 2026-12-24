# Blob SDK examples

These programs use the installed C11 and C++17 interfaces. Each writer publishes a message with `SyncBlobMeta` and reads it through a handle opened before the write. The release smoke test builds the examples and verifies their output against a running cluster. For local cluster setup, see `docs/design/quickstart.md` in the server package. [SDK contract](sdk.md)

## C11

Save the three C blocks below, in order, as `blob.c`. Both modes use a reader opened before the append. Each writes a message, calls SyncBlobMeta and reads the published bytes back through that reader.

**Synchronous Append, SyncBlobMeta and PRead**

```c
#include <kytestore/c/blob.h>

static const char message[] = "hello from C";
static const size_t length = sizeof(message) - 1;

static kytestore_blob_status_t transfer_sync(kytestore_blob_handle_t *writer, kytestore_blob_handle_t *reader,
                                             char *bytes, size_t *count) {
  const kytestore_blob_completion_t blocking = {0};
  kytestore_blob_append_result_t range;
  uint64_t published_end;
  kytestore_blob_status_t s = kytestore_blob_append(writer, message, length, &range, blocking);
  if (!s.code) s = kytestore_blob_sync_meta(writer, &published_end);
  if (!s.code && published_end != range.offset + range.length) s.code = KYTESTORE_PROTOCOL_ERROR;
  if (!s.code) s = kytestore_blob_pread(reader, range.offset, bytes, length, count, blocking);
  return s;
}
```

**Asynchronous Append, metadata publication, PRead and Close**

The callback only records the final status and wakes the application thread. The example waits there because the read needs the offset assigned by the append. Each independently outstanding request needs its own completion and results.

```c
#include <errno.h>
#include <semaphore.h>
#include <stdlib.h>

struct completion {
  sem_t ready;                    // Signals that the callback has stored its result.
  kytestore_blob_status_t final;  // Final I/O status, read after the signal.
};

static void done(void *context, kytestore_blob_status_t final) {
  struct completion *op = context;
  op->final = final;
  sem_post(&op->ready);
}

static kytestore_blob_status_t wait_for(struct completion *op, kytestore_blob_status_t submitted) {
  if (submitted.code) return submitted;
  while (sem_wait(&op->ready) != 0) {
    if (errno != EINTR) abort();
  }
  return op->final;
}

static kytestore_blob_status_t transfer_async(kytestore_blob_handle_t *writer, kytestore_blob_handle_t *reader,
                                              char *bytes, size_t *count) {
  struct completion op;
  if (sem_init(&op.ready, 0, 0) != 0) return (kytestore_blob_status_t){KYTESTORE_IO_ERROR, 0};
  kytestore_blob_completion_t callback = {done, &op};
  kytestore_blob_append_result_t range;
  uint64_t published_end;
  kytestore_blob_status_t s = wait_for(&op, kytestore_blob_append(writer, message, length, &range, callback));
  if (!s.code) s = wait_for(&op, kytestore_blob_sync_meta_async(writer, &published_end, callback));
  if (!s.code && published_end != range.offset + range.length) s.code = KYTESTORE_PROTOCOL_ERROR;
  if (!s.code) s = wait_for(&op, kytestore_blob_pread(reader, range.offset, bytes, length, count, callback));
  if (!s.code) s = wait_for(&op, kytestore_blob_close_async(writer, callback));
  sem_destroy(&op.ready);
  return s;
}
```

<details>
<summary>C program setup, Create, Open and Close</summary>

```c
#include <stdio.h>
#include <string.h>

int main(int argc, char **argv) {
  if (argc != 4 || (strcmp(argv[3], "sync") && strcmp(argv[3], "async"))) {
    fprintf(stderr, "Usage: %s COORDINATOR_HOST:PORT NEW_BLOB_NAME sync|async\n", argv[0]);
    return 2;
  }
  kytestore_blob_client_t *sdk = NULL;
  kytestore_blob_handle_t *writer = NULL, *reader = NULL;
  kytestore_blob_sdk_options_t config = {.coordinator_endpoints = {argv[1], strlen(argv[1])}};
  kytestore_blob_create_options_t spec = {.capacity_bytes = 1U << 20,
                                          .replica_type = KYTESTORE_REPLICA,
                                          .blob_name = {argv[2], strlen(argv[2])},
                                          .replica_count = 1};
  kytestore_blob_id_t id;
  char bytes[sizeof(message)];
  size_t count = 0;

  kytestore_blob_status_t s = kytestore_blob_client_init(config, &sdk);
  if (!s.code) s = kytestore_blob_create(sdk, spec, &id);
  if (!s.code) s = kytestore_blob_open(sdk, id, KYTESTORE_BLOB_APPEND, &writer);
  if (!s.code) s = kytestore_blob_open(sdk, id, KYTESTORE_BLOB_READ_ONLY, &reader);
  if (!s.code)
    s = strcmp(argv[3], "async") == 0 ? transfer_async(writer, reader, bytes, &count)
                                      : transfer_sync(writer, reader, bytes, &count);
  kytestore_blob_status_t w = kytestore_blob_close(writer);
  kytestore_blob_status_t r = kytestore_blob_close(reader);
  if (!s.code) s = w;
  if (!s.code) s = r;
  kytestore_blob_handle_release(reader);
  kytestore_blob_handle_release(writer);
  kytestore_blob_client_release(sdk);
  if (s.code) {
    fprintf(stderr, "SDK: %s (cause %s)\n", kytestore_status_label(s.code), kytestore_status_label(s.cause_code));
    return 1;
  }
  if (count != length || memcmp(bytes, message, count)) return 1;
  printf("%.*s\n", (int)count, bytes);
  return 0;
}
```

</details>

## C++17

Save the three C++ blocks below, in order, as `blob.cc`. The C++ wrapper uses the same SDK and completion guarantees.

**Synchronous Append, SyncBlobMeta and PRead**

```cpp
#include <kytestore/cpp/sdk.h>

#include <string>
#include <string_view>

constexpr std::string_view message = "hello from C++";

kytestore::Status transfer_sync(kytestore::BlobHandle& writer, kytestore::BlobHandle& reader, std::string& bytes,
                                size_t& count) {
  kytestore::BlobAppendResult range{};
  uint64_t published_end;
  auto s = writer.Append(message, range);
  if (s.ok()) s = writer.SyncBlobMeta(published_end);
  if (s.ok() && published_end != range.offset + range.length) s = {KYTESTORE_PROTOCOL_ERROR, "Unexpected EOF"};
  if (s.ok()) s = reader.PRead(range.offset, bytes.data(), bytes.size(), count);
  return s;
}
```

**Asynchronous Append, metadata publication, PRead and Close**

Each completion owns a promise. The application waits on the future only after the SDK accepts the request. The callback can also hand the result to the application's executor.

```cpp
#include <future>
#include <utility>

class Completion final : public kytestore::BlobCompletion {
 public:
  void Done(kytestore::Status final) noexcept override {
    auto signal = std::move(promise_);
    signal.set_value(std::move(final));
  }
  kytestore::Status Wait(kytestore::Status submitted) {
    if (!submitted.ok()) return submitted;
    return result_.get();
  }

 private:
  std::promise<kytestore::Status> promise_;
  std::future<kytestore::Status> result_ = promise_.get_future();
};

kytestore::Status transfer_async(kytestore::BlobHandle& writer, kytestore::BlobHandle& reader, std::string& bytes,
                                 size_t& count) {
  Completion append, publish, read, close;
  kytestore::BlobAppendResult range{};
  uint64_t published_end;
  auto s = append.Wait(writer.AppendAsync(message, range, append));
  if (s.ok()) s = publish.Wait(writer.SyncBlobMetaAsync(published_end, publish));
  if (s.ok() && published_end != range.offset + range.length) s = {KYTESTORE_PROTOCOL_ERROR, "Unexpected EOF"};
  if (s.ok()) s = read.Wait(reader.PReadAsync(range.offset, bytes.data(), bytes.size(), count, read));
  if (s.ok()) s = close.Wait(writer.CloseAsync(close));
  return s;
}
```

<details>
<summary>C++ program setup, Create, Open and Close</summary>

```cpp
#include <iostream>

int main(int argc, char **argv) {
  if (argc != 4 || (std::string_view(argv[3]) != "sync" && std::string_view(argv[3]) != "async")) {
    std::cerr << "Usage: blob_cpp COORDINATOR_HOST:PORT NEW_BLOB_NAME sync|async\n";
    return 2;
  }
  kytestore::Sdk sdk;
  kytestore::BlobCreateOptions spec{1U << 20, kytestore::ReplicaType::Replica, argv[2]};
  spec.replica_count = 1;
  kytestore::BlobId id{};
  kytestore::BlobHandle writer, reader;
  std::string bytes(message.size(), '\0');
  size_t count = 0;

  auto s = sdk.Initialize({argv[1]});
  if (s.ok()) s = sdk.CreateBlob(spec, id);
  if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::Append, writer);
  if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader);
  if (s.ok())
    s = std::string_view(argv[3]) == "async" ? transfer_async(writer, reader, bytes, count)
                                             : transfer_sync(writer, reader, bytes, count);
  auto w = writer.Close();
  auto r = reader.Close();
  if (s.ok()) s = std::move(w);
  if (s.ok()) s = std::move(r);
  if (!s.ok()) {
    std::cerr << kytestore_status_label(s.code) << " (cause " << kytestore_status_label(s.cause_code) << ")\n";
    return 1;
  }
  if (count != message.size() || bytes != message) return 1;
  std::cout << bytes << '\n';
}
```

</details>

## Asynchronous random read

Save this C++17 example as `random_read.cc`. It reads two bytes at randomly selected offsets in an existing Blob with one `MultiPReadAsync` call. Pass the Coordinator endpoints and a Blob name. The program prints each offset and its byte value.

```cpp
#include <kytestore/cpp/sdk.h>

#include <future>
#include <iostream>
#include <random>
#include <utility>

class Completion final : public kytestore::BlobCompletion {
 public:
  std::promise<kytestore::Status> result;
  void Done(kytestore::Status status) noexcept override {
    auto signal = std::move(result);
    signal.set_value(std::move(status));
  }
};

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  kytestore::Sdk sdk;
  kytestore::BlobId id{};
  kytestore::BlobStat stat{};
  kytestore::BlobHandle reader;
  auto s = sdk.Initialize({argv[1]});
  if (s.ok()) s = sdk.LookupBlobId(argv[2], id);
  if (s.ok()) s = sdk.StatBlob(id, stat);
  if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return 1;
  if (stat.first_valid_offset == stat.used_size_bytes) return 0;

  std::random_device rng;
  std::uniform_int_distribution<uint64_t> pick(stat.first_valid_offset, stat.used_size_bytes - 1);
  unsigned char bytes[2]{};
  kytestore::BlobReadRange ranges[] = {{pick(rng), &bytes[0], 1, 0, {}}, {pick(rng), &bytes[1], 1, 0, {}}};
  Completion done;
  auto finished = done.result.get_future();
  s = reader.MultiPReadAsync(ranges, 2, done);
  if (!s.ok()) return 1;  // Only admitted requests deliver a callback.
  if (!finished.get().ok()) return 1;
  for (size_t i = 0; i < 2; ++i) {
    if (ranges[i].bytes_read != 1) return 1;  // The retained range may have changed since StatBlob.
    std::cout << ranges[i].offset << ' ' << static_cast<unsigned>(bytes[i]) << '\n';
  }
}
```


## Build and run

To build the [random reader](#asynchronous-random-read) on its own, save this `CMakeLists.txt` next to `random_read.cc`.

```cmake
cmake_minimum_required(VERSION 3.20)
project(blob_examples LANGUAGES CXX)
find_package(KyteStoreClient 2 CONFIG REQUIRED)
find_package(Threads REQUIRED)
add_executable(random_read random_read.cc)
target_compile_features(random_read PRIVATE cxx_std_17)
target_link_libraries(random_read PRIVATE KyteStore::sdk Threads::Threads)
```

To create sample data, also save `blob.c` and `blob.cc` from this guide and append the following targets to the same file.

```cmake
enable_language(C)
add_executable(blob_c blob.c)
target_compile_features(blob_c PRIVATE c_std_11)
target_link_libraries(blob_c PRIVATE KyteStore::sdk Threads::Threads)
add_executable(blob_cpp blob.cc)
target_compile_features(blob_cpp PRIVATE cxx_std_17)
target_link_libraries(blob_cpp PRIVATE KyteStore::sdk Threads::Threads)
```

Build and run against a cluster with at least one registered ChunkServer. Each writer invocation creates a single-replica Blob and needs a fresh name. The random reader can open any existing Blob.

```sh
cmake -S . -B build -DCMAKE_PREFIX_PATH="$KYTESTORE_PREFIX"
cmake --build build
./build/blob_c "$KYTE_COORDINATOR_ENDPOINTS" examples/c-sync-001 sync
./build/blob_c "$KYTE_COORDINATOR_ENDPOINTS" examples/c-async-001 async
./build/blob_cpp "$KYTE_COORDINATOR_ENDPOINTS" examples/cpp-sync-001 sync
./build/blob_cpp "$KYTE_COORDINATOR_ENDPOINTS" examples/cpp-async-001 async
./build/random_read "$KYTE_COORDINATOR_ENDPOINTS" examples/cpp-async-001
```
