#include "sdk/io/stream_buffer.h"

#include <barrier>
#include <thread>

#include "../check.h"
#include "sdk/path/summary.h"

namespace neofs::test {
using sdk::internal::StreamBudget;
using sdk::internal::StreamReservation;
using sdk::internal::WriteBuffer;

static void Packing() {
  constexpr auto block = kMaxFileBytes;
  constexpr auto target = kMaxRangeBytes;
  components::Admission work(1, target * 2);
  StreamBudget budget;
  budget.Configure(target, target, work);
  std::string bytes(target * 3 + 93, '\0');
  for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = static_cast<char>(i * 43);
  for (uint64_t start : {0u, 1u, block - 1, block, block + 3}) {
    for (auto step : {1u, block - 3, block, block + 7, 65535u, target + 33, target * 3}) {
      WriteBuffer out(budget);
      out.Start(start);
      std::vector<size_t> sizes;
      std::string result;
      auto submit = [&](std::string_view chunk) {
        sizes.push_back(chunk.size());
        result.append(chunk);
        return Status{};
      };
      for (size_t i = 0; i < bytes.size(); i += step) OK(out.Write(std::string_view(bytes).substr(i, step), submit));
      CHECK(result.size() + out.Pending() == bytes.size());
      OK(out.Drain(submit));
      CHECK(result == bytes && sizes.size() <= 5);
      if (start % block) CHECK(sizes.front() == block - start % block);
      for (size_t j = !!(start % block); j + 1 < sizes.size(); ++j) CHECK(sizes[j] % block == 0);
    }
  }
  WriteBuffer out(budget);
  unsigned submissions = 0;
  auto lost = [&](std::string_view value) {
    ++submissions;
    CHECK(value == "abc");
    return Status{KYTESTORE_OUTCOME_UNKNOWN, {}};
  };
  OK(out.Write("abc", lost));
  CHECK(!submissions && out.Pending() == 3);
  CHECK(out.Drain(lost).code == KYTESTORE_OUTCOME_UNKNOWN);
  OK(out.Drain(lost));
  CHECK(submissions == 1 && !out.Pending());
}

static void Pressure() {
  constexpr auto block = kMaxFileBytes;
  components::Admission work(1, 2 * block);
  StreamBudget budget;
  budget.Configure(block, kMaxRangeBytes, work);
  std::string bytes(3 * block + 33, 'a'), result;
  auto collect = [&](std::string_view chunk) {
    result.append(chunk);
    return Status{};
  };
  {
    WriteBuffer small(budget), other(budget);
    OK(small.Write(bytes, collect));
    CHECK(result.size() == 3 * block && small.Pending() == 33);
    OK(other.Write("no room", collect));
    CHECK(!other.Pending() && result.ends_with("no room"));
    CHECK(!work.Try(block + 1));
    CHECK(bool(work.Try(block)));  // A retained buffer does not occupy the only RPC slot.
    OK(small.Drain(collect));
  }
  CHECK(bool(work.Try(2 * block)));
  {
    auto busy = work.Try(2 * block);
    WriteBuffer direct(budget);
    OK(direct.Write("busy", collect));
    CHECK(!direct.Pending() && result.ends_with("busy"));
  }
  budget.Configure(0, kMaxRangeBytes, work);
  WriteBuffer direct(budget);
  OK(direct.Write("disabled", collect));
  CHECK(!direct.Pending() && result.ends_with("disabled"));

  budget.Configure(block, kMaxRangeBytes, work);
  std::atomic<unsigned> acquired{0};
  std::barrier ready(8);
  std::vector<std::thread> readers;
  for (int i = 0; i < 8; ++i)
    readers.emplace_back([&] {
      StreamReservation r(budget);
      if (r.Resize(block)) {
        ++acquired;
        CHECK(!r.Resize(2 * block) && r.Size() == block);
      }
      ready.arrive_and_wait();
    });
  for (auto& t : readers) t.join();
  CHECK(acquired == 1 && work.Try(2 * block));
}

static void SummaryRetries() {
  ContentSummary output{};
  output.length = UINT64_MAX / kDefaultReplication + 1;
  CHECK(output.ReplicatedBytes() == UINT64_MAX);
  output.length = 77;
  std::vector<int64_t> waits;
  auto pause = [&](auto delay) { waits.push_back(delay.count()); };
  auto missing = [](auto&) { return Status{KYTESTORE_NOT_FOUND, {}}; };
  CHECK(sdk::internal::ReadSummary(output, missing, pause).code == KYTESTORE_NOT_FOUND);
  CHECK(waits.empty() && output.length == 77);
  auto busy = [](auto& partial) {
    partial.length = 1;
    return Status{KYTESTORE_BUSY, {}};
  };
  CHECK(sdk::internal::ReadSummary(output, busy, pause).code == KYTESTORE_BUSY);
  CHECK(output.length == 77 && waits == std::vector<int64_t>({10, 20, 40}));
  waits.clear();
  auto child = [&](auto& counts) {
    CHECK(!counts.length && !counts.directory_count);
    counts.directory_count = 1;
    counts.length = 9;
    return waits.empty() ? missing(counts) : Status{};
  };
  OK(sdk::internal::ReadSummary(output, child, pause));
  CHECK(output.length == 9 && waits.size() == 1 && output.ReplicatedBytes() == 9 * kDefaultReplication);
  auto failed = [](auto&) { return Status{KYTESTORE_OUTCOME_UNKNOWN, {}}; };
  CHECK(sdk::internal::ReadSummary(output, failed, pause).code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(output.length == 9 && waits.size() == 1);
}
}  // namespace neofs::test

int main() {
  neofs::test::Packing();
  neofs::test::Pressure();
  neofs::test::SummaryRetries();
}
