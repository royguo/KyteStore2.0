#include "sdk/io/rename.h"

#include <atomic>

#include "../check.h"
#include "runtime.h"

namespace neofs::test {
static std::string Name(uint16_t owner, unsigned index) {
  std::string name = "key-" + std::to_string(index);
  while (Route(kRoot, name, 2) != owner) name += 'x';
  return name;
}

static void AdmissionAndLimit() {
  sdk::internal::Dispatcher workers(4, OneWorker());
  const std::string a(kNameLimit, 'a'), b(kNameLimit, 'b');
  std::vector<RenameInput> moves(kMaxRenameBatch, {a, b});
  std::vector<BatchResult> out(1);
  out[0].data = "untouched";
  size_t calls = 0;
  auto send = [&](uint16_t owner, const Request& r, Reply& reply) {
    CHECK(owner == 0 && r.batch.size() == kMaxBatch);
    OK(Validate(r, owner, 1));
    CHECK(EncodeRequest(r).size() < kMessageBytes);
    ++calls;
    reply.results.resize(r.batch.size());
    return Status{};
  };
  auto reject = [&](std::span<const RenameInput> input, Inode dest = kRoot) {
    CHECK(sdk::internal::RenameMany(workers, Op::Rename, kRoot, dest, 1, input, out, send).code ==
          KYTESTORE_INVALID_ARGUMENT);
    CHECK(calls == 0 && out.size() == 1 && out.front().data == "untouched");
  };
  reject({});
  reject(moves, 0);
  moves.back().target += 'x';
  reject(moves);
  moves.back() = {"bad/name", b};
  reject(moves);
  moves.back() = {a, b};
  moves.push_back({a, b});
  reject(moves);
  moves.pop_back();
  OK(sdk::internal::RenameMany(workers, Op::Rename, kRoot, kRoot, 1, moves, out, send));
  CHECK(calls == kMaxRenameBatch / kMaxBatch && out.size() == moves.size());
}

static void MixedRuns() {
  sdk::internal::Dispatcher workers(4, OneWorker());
  std::vector<RenameInput> moves;
  auto cross = [&](uint16_t from) { moves.push_back({Name(from, 0), Name(1 - from, 1)}); };
  auto local = [&](uint16_t owner, unsigned n) {
    for (unsigned i = 0; i < n; ++i) moves.push_back({Name(owner, i + 1), Name(owner, i + 2)});
  };
  cross(0);
  local(1, 65);
  local(0, 2);
  cross(1);
  cross(0);
  local(1, 3);
  std::vector<BatchResult> out;
  size_t next = 0;
  std::vector<size_t> sizes;
  auto send = [&](uint16_t owner, const Request& req, Reply& reply) {
    auto check = [&](const std::string& name, const std::string& target) {
      CHECK(next < moves.size() && name == moves[next].name && target == moves[next].target);
      CHECK(owner == Route(kRoot, name, 2));
      ++next;
    };
    sizes.push_back(req.batch.size());
    if (req.batch.empty()) {
      check(req.name, req.data);
      return next == 1 ? Error(KYTESTORE_BUSY) : Status{};
    }
    OK(Validate(req, owner, 2));
    for (const auto& pair : req.batch) check(pair.name, pair.data);
    reply.results.resize(req.batch.size());
    if (req.batch.size() == 2) return Error(KYTESTORE_OUTCOME_UNKNOWN);
    reply.results.back().status = Error(KYTESTORE_ALREADY_EXISTS);
    return Status{};
  };
  OK(sdk::internal::RenameMany(workers, Op::Rename, kRoot, kRoot, 2, moves, out, send));
  CHECK(next == moves.size() && sizes == std::vector<size_t>({0, 64, 0, 2, 0, 0, 3}));
  CHECK(out.size() == moves.size() && out[0].status.code == KYTESTORE_BUSY);
  CHECK(out[64].status.code == KYTESTORE_ALREADY_EXISTS && out[65].status.ok());
  CHECK(out[66].status.code == KYTESTORE_OUTCOME_UNKNOWN && out[67].status.code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(out[68].status.ok() && out[69].status.ok() && out.back().status.code == KYTESTORE_ALREADY_EXISTS);
  next = 0;
  sizes.clear();
  OK(sdk::internal::RenameMany(workers, Op::Replace, kRoot, kRoot, 2, moves, out, send));
  CHECK(next == moves.size() && std::all_of(sizes.begin(), sizes.end(), [](auto size) { return size == 0; }));
}

static void CrossParentRuns() {
  sdk::internal::Dispatcher workers(4, OneWorker());
  constexpr Inode from = Inode{1} << 16;  // Local directory on owner zero.
  std::vector<BatchResult> out;
  for (size_t cross : {0u, 32u, 63u, 65u}) {
    const size_t count = cross < kMaxBatch ? kMaxBatch : 2 * kMaxBatch + 3;
    std::vector<RenameInput> moves;
    for (size_t i = 0; i < count; ++i) {
      auto name = Name(0, i);
      moves.push_back({name, i == cross ? Name(1, i) : name});
    }
    size_t next = 0, calls = 0;
    auto send = [&](uint16_t owner, const Request& req, Reply& reply) {
      CHECK(owner == 0 && req.op == Op::Rename && req.parent == from && req.destination == kRoot);
      ++calls;
      if (next == cross) {
        CHECK(req.batch.empty() && req.name == moves[next].name && req.data == moves[next].target);
        ++next;
        return Error(KYTESTORE_BUSY);
      }
      auto stop = next < cross ? cross : count;
      size_t n = std::min<size_t>(stop - next, kMaxBatch);
      OK(Validate(req, owner, 2));
      if (n == 1) {
        CHECK(req.batch.empty() && req.name == moves[next].name && req.data == moves[next].target);
      } else {
        CHECK(req.batch.size() == n);
        for (size_t i = 0; i < n; ++i)
          CHECK(req.batch[i].name == moves[next + i].name && req.batch[i].data == moves[next + i].target);
        reply.results.resize(n);
      }
      next += n;
      return Status{};
    };
    OK(sdk::internal::RenameMany(workers, Op::Rename, from, kRoot, 2, moves, out, send));
    CHECK(calls == 1 + (cross + kMaxBatch - 1) / kMaxBatch + (count - cross - 1 + kMaxBatch - 1) / kMaxBatch);
    CHECK(next == count && out.size() == count);
    for (size_t i = 0; i < count; ++i) CHECK(out[i].status.code == (i == cross ? KYTESTORE_BUSY : KYTESTORE_OK));
  }
}

static void CrossParentDependencies() {
  sdk::internal::Dispatcher workers(2, OneWorker());
  constexpr Inode from = Inode{1} << 16;
  const std::vector<RenameInput> moves{{"a", Name(0, 1)}, {"dir", Name(0, 2)}, {"b", Name(0, 2)},
                                       {"c", Name(0, 3)}, {"c", Name(0, 4)},   {"x", Name(1, 5)}};
  std::vector<BatchResult> out;
  std::vector<size_t> sizes;
  auto send = [&](uint16_t, const Request& req, Reply& reply) {
    sizes.push_back(req.batch.size());
    if (req.batch.empty()) return Status{};
    reply.results.resize(req.batch.size());
    if (sizes.size() == 2) reply.results.pop_back();  // An ambiguous response cannot be replayed.
    return Status{};
  };
  OK(sdk::internal::RenameMany(workers, Op::Rename, from, kRoot, 2, moves, out, send));
  CHECK(sizes == std::vector<size_t>({2, 2, 0, 0}));
  CHECK(out.size() == moves.size());
  for (size_t i = 0; i < moves.size(); ++i)
    CHECK(out[i].status.code == (i == 2 || i == 3 ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_OK));
  sizes.clear();
  OK(sdk::internal::RenameMany(workers, Op::Replace, from, kRoot, 2, moves, out, send));
  CHECK(sizes == std::vector<size_t>(moves.size(), 0));
}

static void OwnerOrder() {
  sdk::internal::Dispatcher workers(4, OneWorker());
  std::vector<RenameInput> moves;
  for (unsigned i = 0; i < 2 * kMaxBatch + 1; ++i)
    for (uint16_t owner : {0, 1}) moves.push_back({Name(owner, i), Name(owner, i + 1)});
  std::array<std::atomic<unsigned>, 2> next{};
  std::vector<BatchResult> out;
  auto send = [&](uint16_t owner, const Request& req, Reply& reply) {
    OK(Validate(req, owner, 2));
    for (const auto& pair : req.batch) {
      auto i = next[owner]++;
      CHECK(pair.name == Name(owner, i) && pair.data == Name(owner, i + 1));
    }
    reply.results.resize(req.batch.size());
    // A truncated reply makes only this slice uncertain. Do not resend it.
    if (owner == 1 && next[owner] == 2 * kMaxBatch) reply.results.pop_back();
    return Status{};
  };
  auto s = sdk::internal::RenameMany(workers, Op::Rename, kRoot, kRoot, 2, moves, out, send);
  CHECK(s.code == KYTESTORE_OUTCOME_UNKNOWN && out.size() == moves.size());
  for (auto& n : next) CHECK(n == 2 * kMaxBatch + 1);
  for (size_t i = 0; i < out.size(); ++i) {
    bool uncertain = i % 2 && i / 2 >= kMaxBatch && i / 2 < 2 * kMaxBatch;
    CHECK(out[i].status.code == (uncertain ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_OK));
  }
}

static void RedirectDependencies() {
  sdk::internal::Dispatcher workers(2, OneWorker());
  const std::vector<RenameInput> moves{{"a", "b"}, {"x", "y"}, {"b", "c"}, {"x", "z"}};
  std::vector<BatchResult> out;
  for (auto op : {Op::Replace, Op::Rename}) {
    std::vector<size_t> sizes;
    auto send = [&](uint16_t, const Request& req, Reply& reply) {
      sizes.push_back(req.batch.size());
      reply.results.resize(req.batch.size());
      return Status{};
    };
    auto dest = op == Op::Rename ? Inode{1} << 16 : kRoot;
    OK(sdk::internal::RenameMany(workers, op, kRoot, dest, 1, moves, out, send));
    CHECK(sizes == std::vector<size_t>({2, 2}));
  }
}
}  // namespace neofs::test

int main() {
  neofs::test::AdmissionAndLimit();
  neofs::test::MixedRuns();
  neofs::test::OwnerOrder();
  neofs::test::CrossParentRuns();
  neofs::test::CrossParentDependencies();
  neofs::test::RedirectDependencies();
}
