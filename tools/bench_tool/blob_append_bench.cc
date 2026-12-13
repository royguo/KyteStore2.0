#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <string>
#include <vector>

#include "kytestore/cpp/sdk.h"

// Serial public SDK appends to a live 8+3 UAW group. Reopen and verify every byte.
int main(int argc, char** argv) {
  constexpr size_t stripe = 512U << 10;
  size_t block = 4096, stripes = 4;
  const auto number = [](std::string_view arg, size_t& n) {
    const auto end = arg.data() + arg.size();
    const auto result = std::from_chars(arg.data(), end, n);
    return result.ec == std::errc{} && result.ptr == end;
  };
  // Reopen and check the entire Blob with one PRead of at most 64 MiB.
  if ((argc != 3 && argc != 5) || (argc == 5 && (!number(argv[3], block) || !number(argv[4], stripes))) || !block ||
      stripes < 2 || stripes > (64U << 20) / stripe || (stripe % block && block % stripe) || stripes * stripe % block ||
      stripes * stripe / block < 2) {
    std::fprintf(stderr, "Usage: blob_append_bench COORDINATOR_HOST:PORT NEW_BLOB_NAME [APPEND_BYTES STRIPES]\n");
    return 2;
  }
  const size_t calls = stripes * stripe / block;
  std::string input(stripes * stripe, 0);
  uint32_t state = 1;
  for (char& c : input) {
    state = state * 1664525 + 1013904223;
    c = static_cast<char>(state >> 24);
  }
  auto ok = [](const kytestore::Status& status) {
    if (!status.ok())
      std::fprintf(stderr, "%s (%s): %s\n", kytestore_status_label(status.code),
                   kytestore_status_label(status.cause_code), status.message.c_str());
    return status.ok();
  };
  kytestore::Sdk sdk;
  kytestore::BlobId id{};
  kytestore::BlobHandle writer;
  if (!ok(sdk.Initialize({argv[1]})) ||
      !ok(sdk.CreateBlob({input.size(), kytestore::ReplicaType::EcUaw, argv[2], {8, 3, stripe}}, id)) ||
      !ok(sdk.OpenBlob(id, kytestore::BlobOpenMode::Append, writer)))
    return 1;
  using Clock = std::chrono::steady_clock;
  std::vector<double> latencies(calls);
  for (size_t i = 0; i < calls; ++i) {
    const auto bytes = std::string_view(input).substr(i * block, block);
    kytestore::BlobAppendResult result{};
    const auto start = Clock::now();
    auto status = writer.Append(bytes, result);
    latencies[i] = std::chrono::duration<double, std::micro>(Clock::now() - start).count();
    if (!ok(status) || result.offset != i * block || result.length != block) return 1;
  }
  kytestore::BlobHandle reader;
  std::string data(input.size(), 0);
  size_t read = 0;
  if (!ok(writer.Close()) || !ok(sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader)) ||
      !ok(reader.PRead(0, data.data(), data.size(), read)) || read != input.size() || data != input ||
      !ok(reader.Close()))
    return 1;
  std::puts("offset,append_us");
  // Exclude whole calls covering at least the first stripe, including the initial group allocation.
  const size_t warmup = std::max(size_t{1}, stripe / block);
  for (size_t i = warmup; i < calls; ++i) std::printf("%zu,%.3f\n", i * block, latencies[i]);
  return 0;
}
