#include "check.h"
#include "workload.h"

int main() {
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
