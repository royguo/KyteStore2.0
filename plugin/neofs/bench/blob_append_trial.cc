// Bare, single-handle Blob control for the single-file NeoFS overwrite trial.
// Packing is precomputed. Report user-equivalent operations separately from
// actual AppendAsync calls. There is no random-write interface on the Blob.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <string>

#include "budget.h"
#include "format/aligned_batch.h"
#include "resources.h"
#include "sdk/io/blob_io.h"

namespace neofs::sdk::bench {
static void Check(bool ok, const char* operation, int code = 0) {
  if (!ok) {
    std::fprintf(stderr, "Blob control failed at %s code=%d\n", operation, code);
    std::exit(1);
  }
}

struct Pending {
  uint64_t offset = 0;                  // Expected append offset, or exact EOF for a barrier.
  kytestore::BlobAppendResult range{};  // Supplied by the Blob callback.
  uint64_t end = 0;                     // EOF published into MS.
  bool sync = false;                    // True for a periodic metadata barrier.
  internal::BlobIo io;                  // Drain the callback before releasing its output.
};

int Run(char** argv) {
  Options options;
  ConfigureClient(options);
  options.coordinator_endpoints = argv[1];
  options.async_write_depth = 64;
  options.async_read_depth = 64;
  const auto block = std::stoul(argv[2]), count = std::stoul(argv[3]), pack = std::stoul(argv[4]),
             depth = std::stoul(argv[5]), every = std::stoul(argv[6]);
  const auto batch = std::max(1ul, pack);
  Check(options.coordinator_endpoints.starts_with("127.0.0.1:") &&
            options.coordinator_endpoints.find(',') == std::string::npos && (block == 4096 || block == 65536) &&
            count && depth && depth <= 128 && count % batch == 0 && batch <= (1 << 20) / block,
        "arguments");
  const auto bytes = pack ? batch * (block / kMaxFileBytes) * direct::AlignedBatch::kStride : block;
  const auto calls = count / batch;
  Check(calls <= (4ull << 30) / bytes, "capacity");

  // Use the exact Blob options calculated by the NeoFS client for this host.
  Resources resources;
  auto s = SizeResources(options, AvailableResources(), false, resources);
  Check(s.ok(), "budget", s.code);
  kytestore::SdkOptions opts{options.coordinator_endpoints};
  resources.ConfigureBlob(opts);
  kytestore::Sdk sdk;
  s = sdk.Initialize(opts);
  Check(s.ok(), "initialize", s.code);
  kytestore::BlobCreateOptions create;
  create.namespace_id = options.namespace_id;
  create.replica_count = 3;
  create.capacity_bytes = 4ull << 30;
  create.blob_name = "neofs-append-control";
  kytestore::BlobId id;
  s = sdk.CreateBlob(create, id);
  Check(s.ok(), "create", s.code);
  kytestore::BlobHandle writer;
  s = sdk.OpenBlob(id, kytestore::BlobOpenMode::Append, writer);
  Check(s.ok(), "open", s.code);
  const std::string payload(bytes, 'x');
  std::deque<Pending> pending;
  auto collect = [&] {
    auto& next = pending.front();
    auto status = next.io.Wait();
    Check(status.ok(), next.sync ? "publish" : "append", status.code);
    if (next.sync)
      Check(next.end == next.offset, "publish offset");
    else
      Check(next.range.offset == next.offset && next.range.length == bytes, "append range");
    pending.pop_front();
  };
  size_t barriers = 0;
  const auto start = std::chrono::steady_clock::now();
  for (size_t i = 0; i < calls; ++i) {
    while (pending.size() >= depth) collect();
    auto& next = pending.emplace_back();
    next.offset = i * bytes;
    next.io.Start([&](auto& done) { return writer.AppendAsync(payload, next.range, done); });
    if (every && (i + 1) % every == 0 && i + 1 < calls) {
      auto& sync = pending.emplace_back();
      sync.sync = true;
      sync.offset = (i + 1) * bytes;
      sync.io.Start([&](auto& done) { return writer.SyncBlobMetaAsync(sync.end, done); });
      ++barriers;
    }
  }
  while (!pending.empty()) collect();
  uint64_t end = 0;
  s = writer.SyncBlobMeta(end);
  const auto elapsed = std::chrono::steady_clock::now() - start;
  Check(s.ok() && end == calls * bytes, "final EOF", s.code);
  Check(writer.Close().ok(), "close");
  kytestore::BlobHandle reader;
  Check(sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader).ok(), "reopen");
  std::string out(bytes, 0);
  for (auto i : {size_t{0}, calls / 2, calls - 1}) {
    size_t n = 0;
    Check(reader.PRead(i * bytes, out.data(), bytes, n).ok() && n == bytes && out == payload, "verify");
  }
  Check(reader.Close().ok(), "close reader");
  const auto us = std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
  std::printf(
      "{\"ops\":%lu,\"elapsed_us\":%ld,\"block\":%lu,\"pack\":%lu,\"depth\":%lu,\"every\":%lu,"
      "\"appends\":%lu,\"physical_input_bytes\":%lu,\"syncs\":%lu,\"workers\":%u,\"max_rpcs\":%u}\n",
      count, static_cast<long>(us), block, pack, depth, every, calls, end, barriers + 1, opts.io_threads,
      opts.max_inflight_rpcs);
  return 0;
}
}  // namespace neofs::sdk::bench

int main(int argc, char** argv) {
  if (argc != 7) return 2;
  return neofs::sdk::bench::Run(argv);
}
