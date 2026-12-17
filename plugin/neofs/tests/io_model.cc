#include <chrono>
#include <numeric>
#include <random>

#include "index/filesystem.h"
#include "memory.h"

namespace neofs::test {
static void Model(uint32_t count, uint32_t size, uint32_t threshold, uint32_t batch) {
  Memory disk;
  Config c;
  c.cache_pages = 4096;
  c.inlined_filesize_upper_limit = threshold;
  c.capacity = 128u << 20;
  FileSystem fs(c, disk);
  OK(fs.Open());
  auto begin = std::chrono::steady_clock::now();
  for (unsigned first = 0; first < count; first += batch) {
    Request r{Op::Create};
    for (unsigned i = first; i < first + batch; i++)
      r.batch.push_back({std::to_string(i), std::string(size, char(i % 251))});
    Reply out;
    OK(fs.Apply(r, out));
    CHECK(out.results.size() == batch);
    for (auto& x : out.results) OK(x.status);
    OK(fs.Commit(batch));
  }
  auto wrote = std::chrono::steady_clock::now();
  auto stats = fs.Counters();
  CHECK(stats.syncs == count / batch);
  CHECK(stats.data_appends == stats.data_syncs && stats.data_appends == (size <= threshold ? 0 : count / batch));
  auto read = [&](unsigned i) {
    Request r{Op::Read, kRoot, std::to_string(i)};
    Reply out;
    OK(fs.Apply(r, out));
    CHECK(out.data == std::string(size, char(i % 251)));
  };
  std::vector<unsigned> ids(count);
  std::iota(ids.begin(), ids.end(), 0);
  std::shuffle(ids.begin(), ids.end(), std::mt19937(17));
  for (auto id : ids) read(id);
  auto start = std::chrono::steady_clock::now();
  for (int pass = 0; pass < 4; pass++)
    for (auto id : ids) read(id);
  auto done = std::chrono::steady_clock::now();
  auto us = [](auto a, auto b) { return std::chrono::duration_cast<std::chrono::microseconds>(b - a).count(); };
  std::printf(
      "count=%u bytes=%u inline=%u group=%u data_appends=%lu meta_syncs=%lu appended=%lu create_us=%lld "
      "read_4x_us=%lld\n",
      count, size, threshold, batch, stats.data_appends, stats.syncs, stats.appended_bytes + stats.data_bytes,
      static_cast<long long>(us(begin, wrote)), static_cast<long long>(us(start, done)));
}
}  // namespace neofs::test
int main(int argc, char**) {
  unsigned n = argc > 1 ? 4096 : 256;
  for (unsigned threshold : {0u, 1024u}) neofs::test::Model(n, 1024, threshold, 128);
  for (unsigned batch : {1u, 128u}) neofs::test::Model(n, 2048, 1024, batch);
  neofs::test::Model(n, 32, 1024, 128);
}
