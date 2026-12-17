// Compare each acknowledged commit group against an independent reference, including after owner changes.
#include <array>
#include <map>
#include <random>
#include <set>

#include "memory.h"

namespace neofs::test {
struct Value {
  Inode id;          // Expected stable ID across overwrites and moves.
  std::string data;  // Exact successful binary write.
};
class Model {
 public:
  Model(unsigned seed, unsigned count) : random_(seed), iterations_(count) {
    config_.capacity = uint64_t{32768} << (seed % 4);
    config_.segments = 1 + seed % 5;
  }
  void Run() {
    Reopen();
    for (unsigned i = 0; i < dirs_.size(); ++i) {
      Request r{Op::Mkdir, kRoot, "tree-" + std::to_string(i)};
      Reply reply;
      OK(store_->Apply(r, reply));
      dirs_[i] = reply.entries.front().inode;
    }
    OK(store_->Commit(dirs_.size()));
    for (unsigned group = 0; group < iterations_; ++group) {
      unsigned accepted = 0;
      if (random_() % 6 == 0) accepted += Batch();
      unsigned actions = 1 + random_() % 16;
      for (unsigned j = 0; j < actions; ++j)
        if (Change()) ++accepted;
      if (accepted) OK(store_->Commit(accepted));
      CHECK(store_->Counters().segments <= config_.segments);
      // The allocation budget and the independent count limit must both survive
      // rotation, changing budgets across restart, and oversize admissions.
      const auto budget = uint64_t{config_.cache_pages} * kPageBytes;
      auto usage = store_->Usage();
      CHECK(usage.Total() <= budget);
      CHECK(usage.pins <= budget / 2 && usage.pins >= 512 * store_->Counters().delta_pages);
      CHECK(store_->Counters().delta_pages <= config_.cache_pages * 4);
      if (!config_.deltas || config_.cache_pages < 2) CHECK(!store_->Counters().delta_pages);
      CHECK(store_->Counters().tail_bytes <= config_.capacity);
      CHECK(store_->Counters().appends == store_->Counters().syncs);
      if (group % 43 == 0) {
        auto bytes = store_->Counters().live_bytes;
        Reopen();
        CHECK(store_->Counters().live_bytes == bytes);
        Verify();
      }
    }
    Reopen();
    Verify();
  }

 private:
  void Reopen() {
    static constexpr std::array<unsigned, 6> limits = {0, 1, 2, 4, 11, 256};
    config_.cache_pages = limits[random_() % limits.size()];
    config_.deltas = random_() % 4 != 0;
    config_.read_window = 1 + random_() % kMaxBatch;
    config_.pack_on_open = store_ && store_->Counters().live_bytes + 256 < config_.capacity && random_() % 6 == 0;
    store_ = std::make_unique<RawIndex>(config_, disk_);
    OK(store_->Open());
    CHECK(disk_.objects.size() == store_->Counters().segments);
    CHECK(!store_->Usage().pins && store_->Usage().Total() <= uint64_t{config_.cache_pages} * kPageBytes);
  }
  static std::string Name(unsigned n) {
    return n % 9 == 0 ? std::string(247, 'p') + std::to_string(n) : "object-" + std::to_string(n);
  }
  unsigned Batch() {
    auto parent = dirs_[random_() % dirs_.size()];
    auto& files = state_[parent];
    static constexpr Op ops[] = {Op::Create, Op::Write, Op::Unlink, Op::Lookup, Op::Read, Op::Rename, Op::Replace};
    Request r{ops[random_() % std::size(ops)], parent};
    if (IsRename(r.op)) r.destination = dirs_[random_() % dirs_.size()];
    const size_t count = 1 + random_() % kMaxBatch;
    for (size_t i = 0; i < count; ++i) {
      FileInput input{Name(random_() % 48)};
      if (r.op == Op::Write || r.op == Op::Create) {
        static constexpr unsigned sizes[] = {0, 2, 48, 127, 128, 129, 512, 513, 4096};
        input.data = std::string(sizes[random_() % std::size(sizes)], static_cast<char>(random_()));
      }
      if (IsRename(r.op)) input.data = Name(random_() % 48);
      r.batch.push_back(std::move(input));
    }
    Reply result;
    OK(store_->Apply(r, result));
    CHECK(result.results.size() == r.batch.size());
    unsigned accepted = 0;
    for (size_t i = 0; i < count; ++i) {
      const auto& input = r.batch[i];
      const auto& item = result.results[i];
      auto it = files.find(input.name);
      if (item.status.code == KYTESTORE_NO_SPACE) {
        CHECK(Mutates(r.op));
        continue;
      }
      if (r.op == Op::Create) {
        if (it != files.end())
          CHECK(item.status.code == KYTESTORE_ALREADY_EXISTS);
        else {
          OK(item.status);
          CHECK(item.entry.inode > highest_ && item.entry.size == input.data.size());
          highest_ = item.entry.inode;
          files.emplace(input.name, Value{highest_, input.data});
        }
      } else if (it == files.end())
        CHECK(item.status.code == KYTESTORE_NOT_FOUND);
      else if (IsRename(r.op)) {
        auto& dest = state_[r.destination];
        if (parent == r.destination && input.name == input.data)
          OK(item.status);
        else if (r.op == Op::Rename && dest.contains(input.data))
          CHECK(item.status.code == KYTESTORE_ALREADY_EXISTS);
        else {
          OK(item.status);
          dest.insert_or_assign(input.data, std::move(it->second));
          files.erase(it);
        }
      } else {
        OK(item.status);
        if (r.op == Op::Write)
          it->second.data = input.data;
        else if (r.op == Op::Unlink)
          files.erase(it);
        else {
          CHECK(item.entry.inode == it->second.id && item.entry.size == it->second.data.size());
          if (r.op == Op::Read) CHECK(item.data == it->second.data);
        }
      }
      accepted += item.status.ok() && Mutates(r.op);
    }
    return accepted;
  }
  bool Change() {
    auto dir = dirs_[random_() % dirs_.size()];
    auto name = Name(random_() % 48);
    auto& files = state_[dir];
    auto old = files.find(name);
    auto choice = random_() % 10;
    Request r{Op::Lookup, dir, name};
    if (choice < 3)
      r.op = Op::Create;
    else if (choice < 5)
      r.op = Op::Write;
    else if (choice < 7)
      r.op = Op::Unlink;
    else if (choice < 9) {
      r.op = random_() % 2 ? Op::Rename : Op::Replace;
      r.destination = dirs_[random_() % dirs_.size()];
      r.data = Name(random_() % 48);
    }
    if (r.op == Op::Create || r.op == Op::Write) {
      static constexpr unsigned lengths[] = {0, 3, 64, 127, 128, 129, 220, 512, 513, 980, 1700, 3500, 4096};
      r.data = std::string(lengths[random_() % std::size(lengths)], static_cast<char>(random_()));
    }
    Reply result;
    auto s = store_->Apply(r, result);
    if (s.code == KYTESTORE_NO_SPACE) {
      CHECK(Mutates(r.op));
      return false;
    }
    if (r.op == Op::Create) {
      if (old != files.end())
        CHECK(s.code == KYTESTORE_ALREADY_EXISTS);
      else {
        OK(s);
        CHECK(result.entries.at(0).inode > highest_);
        highest_ = result.entries.at(0).inode;
        files.emplace(name, Value{highest_, r.data});
      }
    } else if (old == files.end())
      CHECK(s.code == KYTESTORE_NOT_FOUND);
    else if (r.op == Op::Lookup) {
      OK(s);
      CHECK(result.entries.at(0).inode == old->second.id && result.entries.at(0).size == old->second.data.size());
    } else if (r.op == Op::Write) {
      OK(s);
      old->second.data = r.data;
    } else if (IsRename(r.op)) {
      auto& dest = state_[r.destination];
      if (dir == r.destination && r.data == name)
        OK(s);
      else if (r.op == Op::Rename && dest.contains(r.data))
        CHECK(s.code == KYTESTORE_ALREADY_EXISTS);
      else {
        OK(s);
        dest.insert_or_assign(r.data, std::move(old->second));
        files.erase(old);
      }
    } else {
      OK(s);
      files.erase(old);
    }
    return s.ok() && Mutates(r.op);
  }
  void Verify() {
    for (auto dir : dirs_) {
      const auto& files = state_[dir];
      std::set<std::string> seen;
      Request req{Op::List, dir, "", 0, "", static_cast<uint32_t>(1 + random_() % 17)};
      for (;;) {
        Reply reply;
        OK(store_->Apply(req, reply));
        for (auto& item : reply.entries) {
          CHECK(seen.insert(item.name).second && files.contains(item.name));
          const auto& expected = files.at(item.name);
          CHECK(item.inode == expected.id && item.size == expected.data.size());
          Reply bytes;
          OK(store_->Apply({Op::Read, dir, item.name}, bytes));
          CHECK(bytes.data == expected.data);
        }
        if (!reply.more) break;
        CHECK(!reply.entries.empty());
        req.name = reply.entries.back().name;
      }
      CHECK(seen.size() == files.size());
    }
  }
  std::mt19937 random_;              // Deterministic operation sequence, including capacity and cache options.
  unsigned iterations_;              // Number of simulated concurrent commit groups.
  Config config_;                    // Small geometries force many rollovers and low-space rejections.
  Memory disk_;                      // In-memory segments with the same checkpoint reader and eviction rules.
  std::unique_ptr<RawIndex> store_;  // Replaced periodically, with no retained cache.
  std::array<Inode, 3> dirs_{};      // Stable parents for cross-directory moves.
  std::map<Inode, std::map<std::string, Value>> state_;  // Independent map, only successful requests update it.
  Inode highest_ = 0;                                    // Last assigned file ID. A restart must not roll it back.
};
}  // namespace neofs::test
int main(int argc, char** argv) {
  auto seeds = argc > 1 ? std::stoul(argv[1]) : 6;
  auto groups = argc > 2 ? std::stoul(argv[2]) : 150;
  for (unsigned i = 0; i < seeds; i++) {
    std::printf("NeoFS model seed=%u groups=%lu\n", i, groups);
    std::fflush(stdout);
    neofs::test::Model(i, groups).Run();
  }
}
