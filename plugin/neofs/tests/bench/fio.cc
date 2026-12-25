#include "check.h"
#include "workload.h"

static void WriterModes() {
  using enum neofs::sdk::WriterMode;
  neofs::fio::Workload w;
  w.rw = "randwrite";
  CHECK(w.Validate().empty());
  CHECK(w.WriterModes() == std::vector{kShared});
  w.writer_mode = "exclusive";
  CHECK(w.Validate().empty());
  CHECK(w.WriterModes() == std::vector{kExclusive});
  w.writer_mode = "both";
  for (auto bs : {4096u, 65536u}) {
    w.bs = bs;
    for (auto files : {1u, 8u}) {
      w.files = files;
      w.seed = 42;
      CHECK(w.Validate().empty());
      CHECK((w.WriterModes() == std::vector{kShared, kExclusive}));
      w.seed++;
      CHECK((w.WriterModes() == std::vector{kExclusive, kShared}));
    }
  }
  for (auto mode : {"exclusive", "both"}) {
    w.writer_mode = mode;
    for (auto rw : {"read", "randread"}) {
      w.rw = rw;
      CHECK(!w.Validate().empty());
    }
    w.rw = "write";
    CHECK(w.Validate().empty());
    w.mount = "/mnt/neofs";
    for (auto engine : {"all", "fuse", "mmap"}) {
      w.engine = engine;
      CHECK(!w.Validate().empty());
    }
    w.engine = "sdk";
  }
  w.writer_mode = "unknown";
  CHECK(!w.Validate().empty());
}

int main() {
  WriterModes();
  neofs::fio::Workload w;
  w.files = 2;
  w.operations = 17;
  w.rw = "randwrite";
  CHECK(w.Validate().empty());
  neofs::fio::Schedule a(w, 0), b(w, 0), c(w, 1);
  CHECK(a.order == b.order && a.order != c.order);
  std::vector<bool> seen(w.Blocks());
  for (uint32_t i = 0; i < w.jobs / w.files; i++) {
    for (uint32_t n = i; n < a.order.size(); n += w.jobs / w.files) {
      auto k = a.order[n];
      CHECK(k < w.Blocks() && !seen[k]);
      seen[k] = true;
    }
  }
  CHECK(seen == a.changed);
  w.operations = w.Blocks() + 1;
  CHECK(!w.Validate().empty());
  w.operations = 0;
  w.files = 0;
  CHECK(!w.Validate().empty());
  w.files = 3;
  CHECK(!w.Validate().empty());
  w.files = 1;
  w.file_mib = UINT32_MAX;
  CHECK(!w.Validate().empty());
  w.file_mib = 1;
  w.bs = 65536;
  w.rw = "read";
  CHECK(w.Validate().empty());
  neofs::fio::Schedule seq(w, 0);
  CHECK(seq.order.size() == 16 && seq.order.back() == 15);
  std::string x(w.bs, 0), y = x;
  neofs::fio::Fill(x.data(), w.bs, 0, 1, 0);
  neofs::fio::Fill(y.data(), w.bs, 0, 1, 1);
  for (uint32_t at = 0; at < w.bs; at += 4096) CHECK(x.compare(at, 4096, y, at, 4096) != 0);
  neofs::fio::Fill(y.data(), w.bs, 0, 2, 0);
  CHECK(x != y);
  return 0;
}
