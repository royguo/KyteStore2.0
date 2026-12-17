#include <charconv>
#include <chrono>
#include <iostream>
#include <stdexcept>

#include "kytestore/cpp/sdk.h"

namespace kytestore::bench {
static void Check(Status s) {
  if (!s.ok()) throw std::runtime_error(std::string(kytestore_status_label(s.code)) + " " + s.message);
}

template <class Fn>
static void Measure(size_t sample, std::string_view method, Fn&& call) {
  const auto start = std::chrono::steady_clock::now();
  Check(call());
  const auto us = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count();
  std::cout << sample << ',' << method << ',' << us << '\n';
}

// Use distinct physical Groups so both cuts remove at least one complete mapping. Time only public SDK calls.
static void Sample(Sdk& sdk, const std::string& name, size_t sample) {
  constexpr size_t part = 8192;
  const std::string payload(part, 'a');
  BlobId id;
  Check(sdk.CreateBlob({8 * part, ReplicaType::Replica, name, {}, 3}, id));
  uint64_t end = 0;
  BlobHandle writer;
  for (size_t i = 0; i < 4; ++i) {
    writer = BlobHandle{};
    Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer));
    BlobAppendResult receipt;
    Check(writer.Append(payload, receipt));
    if (receipt.offset != i * part || receipt.length != part) throw std::runtime_error("wrong Append receipt");
    if (i < 3) {
      Measure(sample, "close", [&] { return writer.Close(); });
    } else {
      Measure(sample, "sync", [&] { return writer.SyncBlobMeta(end); });
    }
  }
  uint64_t first = 0;
  Measure(sample, "ftruncate", [&] { return sdk.FTruncateBlob(id, 2 * part, first); });
  if (first != part || end != 4 * part) throw std::runtime_error("incorrect published interval");
  Measure(sample, "truncate_owner", [&] { return sdk.TruncateBlob(id, 2 * part + 1); });
  BlobHandle successor;
  Check(sdk.OpenBlob(id, BlobOpenMode::Append, successor));
  BlobAppendResult receipt;
  Check(successor.Append("b", receipt));
  if (receipt.offset != 2 * part + 1) throw std::runtime_error("incorrect replacement offset");
  Check(successor.Close());
  Measure(sample, "truncate_closed", [&] { return sdk.TruncateBlob(id, 2 * part); });
  BlobHandle reader;
  Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader));
  std::string bytes(part + 1, 0);
  size_t read = 0;
  Check(reader.PRead(first, bytes.data(), bytes.size(), read));
  if (read != part || std::string_view(bytes).substr(0, read) != payload)
    throw std::runtime_error("incorrect readback");
  Check(reader.Close());
}
}  // namespace kytestore::bench

int main(int argc, char** argv) {
  if (argc != 4) {
    std::cerr << "Usage: blob_resize_bench COORDINATOR_HOST:PORT NEW_NAME_PREFIX SAMPLES\n";
    return 2;
  }
  size_t samples = 0;
  const std::string_view count(argv[3]);
  const auto parsed = std::from_chars(count.data(), count.data() + count.size(), samples);
  if (parsed.ec != std::errc{} || parsed.ptr != count.end() || !samples) return 2;
  try {
    kytestore::Sdk sdk;
    kytestore::SdkOptions options{argv[1]};
    options.request_timeout_ms = 15000;
    options.read_timeout_ms = options.write_timeout_ms = 8000;
    kytestore::bench::Check(sdk.Initialize(options));
    std::cout << "sample,method,us\n";
    for (size_t i = 0; i < samples; ++i) kytestore::bench::Sample(sdk, std::string(argv[2]) + std::to_string(i), i);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
