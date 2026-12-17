#include <arpa/inet.h>

#include <charconv>
#include <cstdio>

#include "neofs/sdk.h"

namespace neofs::sdk::example {
template <typename T>
static bool Parse(std::string_view text, T& value) {
  auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
  return ec == std::errc{} && end == text.data() + text.size() && value;
}
static Status List(const Options& options) {
  Client sdk;
  auto s = sdk.Open(options);
  if (!s.ok()) return s;
  // A page can end on a shard boundary, including just before an empty shard. Stop on the cursor.
  Listing page;
  do {
    s = sdk.ListFiles("/", page.next, 128, page);
    if (!s.ok()) return s;
    for (const auto& e : page.entries) {
      std::printf("%llu\t%s\t%llu\t%s\n", static_cast<unsigned long long>(e.inode), e.directory ? "dir" : "file",
                  static_cast<unsigned long long>(e.size), e.name.c_str());
    }
  } while (!page.next.empty());
  return {};
}
}  // namespace neofs::sdk::example

int main(int argc, char** argv) {
  neofs::sdk::Options options;
  in_addr ip{};
  uint32_t memory_mib = 0;
  if ((argc != 6 && argc != 7) || inet_pton(AF_INET, argv[2], &ip) != 1 ||
      !neofs::sdk::example::Parse(argv[3], options.namespace_id) ||
      !neofs::sdk::example::Parse(argv[4], options.resources.cpu_cores) ||
      !neofs::sdk::example::Parse(argv[5], memory_mib) ||
      (argc == 7 && !neofs::sdk::example::Parse(argv[6], options.shard_count))) {
    std::fprintf(stderr, "Usage: neofs_list COORDINATOR LOCAL_IPV4 NAMESPACE_ID CPUS MEMORY_MIB [SHARD_COUNT]\n");
    return 2;
  }
  options.resources.memory_bytes = uint64_t{memory_mib} << 20;
  options.coordinator_endpoints = argv[1];
  options.ipv4 = ntohl(ip.s_addr);
  auto status = neofs::sdk::example::List(options);
  if (!status.ok()) std::fprintf(stderr, "ListFiles failed status=%d %s\n", status.code, status.message.c_str());
  return status.ok() ? 0 : 1;
}
