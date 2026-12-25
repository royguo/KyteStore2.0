#include "check.h"
#include "workload.h"

namespace neofs::training {
static void Schedule() {
  Workload w;
  for (uint32_t n : {1, 16, 17, 31, 63, 4096, 4097, 100003}) {
    w.files = n;
    w.batch = 5;
    w.workers = n > 1 ? 4 : 1;
    CHECK(w.Validate().empty());
    auto order = w.Order(1);
    CHECK(order == w.Order(1));
    if (n > 1) CHECK(order != w.Order(2));
    std::vector<int> visits(n);
    for (uint32_t lane = 0; lane < w.workers; ++lane) {
      w.Batches(lane, [&](uint32_t from, uint32_t to) {
        CHECK(from < to && to <= n);
        CHECK(to == n || to - from == w.batch);
        CHECK(from / w.batch % w.workers == lane);
        for (auto i = from; i < to; ++i) ++visits.at(order.at(i));
      });
    }
    CHECK(std::all_of(visits.begin(), visits.end(), [](int count) { return count == 1; }));
  }
}
static void Engines() {
  Workload w;
  w.engine = "sdk-pair";
  CHECK(!w.Mounted() && w.Validate().empty());
  CHECK(w.Engines(1) == std::vector<std::string>({"sdk", "named"}));
  CHECK(w.Engines(2) == std::vector<std::string>({"named", "sdk"}));
  w.engine = "all";
  CHECK(!w.Validate().empty());
  w.mount = "/mnt/data";
  CHECK(w.Mounted() && w.Validate().empty());
  CHECK(w.Engines(1) == std::vector<std::string>({"sdk", "fuse", "named"}));
  CHECK(w.Engines(2) == std::vector<std::string>({"fuse", "sdk", "named"}));
  w.engine = "other";
  CHECK(!w.Validate().empty());
}
static void StatOnOpen() {
  Workload w;
  CHECK(!w.stat_on_open);
  w.stat_on_open = true;
  CHECK(!w.Validate().empty());
  w.lookup = false;
  CHECK(w.Validate().empty());
  w.mount = "/mnt/data";
  for (auto engine : {"fuse", "named", "both", "sdk-pair", "all"}) {
    w.engine = engine;
    CHECK(!w.Validate().empty());
  }

  sdk::FileInfo info;
  info.size = w.bytes;
  CHECK(!w.MatchesOpen(0, info));
  info.inode = 42;
  CHECK(w.MatchesOpen(42, info));
  CHECK(!w.MatchesOpen(43, info));
  --info.size;
  CHECK(!w.MatchesOpen(42, info));
  info.size = w.bytes;
  info.directory = true;
  CHECK(!w.MatchesOpen(42, info));
  info.directory = false;
  info.symlink = true;
  CHECK(!w.MatchesOpen(42, info));
  info.symlink = false;
  info.special.kind = sdk::NodeKind::kFifo;
  CHECK(!w.MatchesOpen(42, info));
}
static void Latency() {
  Sample a, b;
  a.calls = a.hist[0] = 1;
  b.calls = b.hist[31] = 49;
  b.hist[32] = 49;
  b.hist[63] = 1;
  b.calls += 50;
  a.Merge(b);
  CHECK(Percentile(a, 1) == 0);
  CHECK(Percentile(a, 50) == 31);
  CHECK(Percentile(a, 95) == 32);
  CHECK(Percentile(a, 99) == 32);
  CHECK(Percentile(a, 100) == 124);
}
}  // namespace neofs::training

int main() {
  neofs::training::Schedule();
  neofs::training::Engines();
  neofs::training::StatOnOpen();
  neofs::training::Latency();
}
