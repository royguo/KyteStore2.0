// Exercise GC with an independent byte-string oracle. A seed can be replayed
// without the distributed runtime, even when the owner reopens mid-scan.
#include <array>
#include <random>

#include "index/filesystem.h"
#include "memory.h"

namespace neofs::test {
namespace {
class ExtentModel {
 public:
  explicit ExtentModel(unsigned seed) : random_(seed) {
    config_.capacity = 1ULL << (18 + random_() % 3);
    config_.verify_on_open = true;
    config_.cache_pages = random_() % 2 ? random_() % 256 : 0;
    config_.deltas = random_() % 2;
  }
  void Run(unsigned count) {
    Restart();
    for (size_t i = 0; i < files_.size(); ++i) Execute({Op::Create, kRoot, Name(i)});
    for (unsigned i = 0; i < count; ++i) {
      auto n = random_() % files_.size();
      Change(n);
      if (random_() % 5 == 0) Execute({Op::Maintain});
      if (random_() % 41 == 0) Restart();
      Verify(n);
      if (random_() % 8 == 0) Verify(random_() % files_.size());
      if (i % 9 == 0) VerifyRanges();
    }
    QueuedWrites();
    HandleWrites();
    Restart();
    for (size_t i = 0; i < files_.size(); ++i) {
      Verify(i);
      Execute({Op::Unlink, kRoot, Name(i)});
    }
    now_ += kFileLeaseMs;
    for (size_t i = 0; i < disk_.data_ids.size() + 64; ++i) {
      Execute({Op::Maintain});
      if (!fs_->Counters().data_gc_retired && !disk_.data_ids.empty()) continue;
      Stats stats;
      CHECK(DecodeStats(Execute({Op::Stats}).data, stats));
      if (!stats.data_segments) break;
    }
    Restart();
    for (auto id : disk_.data_ids) CHECK(!disk_.objects.contains(id));
  }

 private:
  static std::string Name(unsigned n) { return "f" + std::to_string(n); }
  void Restart() {
    fs_.reset();
    config_.inlined_filesize_upper_limit = random_() % 2 ? 1024 : 0;
    fs_ = std::make_unique<FileSystem>(config_, disk_, [this] { return now_; });
    OK(fs_->Open());
  }
  Reply Execute(Request input) {
    Reply r;
    fs_->Attach(input);
    OK(fs_->Apply(input, r));
    if (Mutates(input.op)) OK(fs_->Commit(1));
    return r;
  }
  void Verify(unsigned n) {
    auto& bytes = files_[n];
    CHECK(Execute({Op::Lookup, kRoot, Name(n)}).entries.at(0).size == bytes.size());
    for (size_t offset = 0; offset <= bytes.size(); offset += kMaxRangeBytes) {
      auto r = Execute({Op::PRead, kRoot, Name(n), offset, "", kMaxRangeBytes});
      CHECK(r.data == bytes.substr(offset, kMaxRangeBytes));
    }
  }
  // Append a second phase after the original seed trace. The byte oracle
  // always executes input order, regardless of physical placement.
  void QueuedWrites() {
    constexpr size_t count = 16, block = kMaxFileBytes;
    for (unsigned pass = 0; pass < 12; ++pass) {
      for (unsigned f = 0; f < 4; ++f) {
        Execute({Op::Truncate, kRoot, Name(f), 16 * block});
        files_[f].resize(16 * block);
      }
      std::array<Request, count> requests{};
      std::array<const Request*, count> pointers{};
      std::array<uint64_t, count> offsets{}, expected{};
      for (size_t i = 0; i < count; ++i) {
        const auto f = random_() % 4;
        const auto op = random_() % 3 == 0 ? Op::Append : Op::PWrite;
        requests[i] = {op, kRoot, Name(f), op == Op::Append ? 0 : i * block, std::string(block, char(random_()))};
      }
      std::shuffle(requests.begin(), requests.end(), random_);
      for (size_t i = 0; i < count; ++i) {
        const auto& r = requests[i];
        pointers[i] = &r;
        auto& data = files_[r.name.back() - '0'];
        expected[i] = r.op == Op::Append ? data.size() : r.destination;
        data.replace(expected[i], r.data.size(), r.data);
      }
      bool staged = false;
      OK(fs_->TryWriteRanges(pointers, offsets, staged));
      CHECK(staged && offsets == expected);
      OK(fs_->Commit(count));
      Execute({Op::Maintain, kRoot, "", 0, "", 1});
      if (pass % 3 == 0) Restart();
      for (unsigned f = 0; f < 4; ++f) Verify(f);
    }
  }
  // One file with overlapping writes, holes and repeated offsets. The
  // oracle applies all rows in caller order across cleaning and restart.
  void HandleWrites() {
    constexpr size_t block = kMaxFileBytes;
    auto& bytes = files_[0];
    Execute({Op::Truncate, kRoot, Name(0), 0});
    bytes.clear();
    OpenToken handle;
    CHECK(DecodeHandle(Execute({Op::OpenFile, kRoot, Name(0)}).data, handle));
    for (unsigned pass = 0; pass < 12; ++pass) {
      Request edits{Op::PWrite, handle.inode, "_"};
      edits.direct = true;
      edits.token = handle.token;
      const bool aligned = pass % 2;
      for (size_t i = 0; i < (aligned ? kMaxBatch : 8); ++i) {
        const size_t offset = aligned ? random_() % 40 * block : random_() % (12 * block);
        const size_t size = aligned ? block : 1 + random_() % (block + 1);
        std::string data(size, char(random_()));
        bytes.resize(std::max(bytes.size(), offset + size));
        bytes.replace(offset, size, data);
        edits.batch.emplace_back(WriteOffset(offset), std::move(data));
      }
      Execute(std::move(edits));
      Execute({Op::Maintain, kRoot, "", 0, "", 1});
      if (pass % 3 == 0) Restart();
      Verify(0);
    }
    Request close{Op::CloseFile, handle.inode, "_"};
    close.direct = true;
    close.token = handle.token;
    Execute(std::move(close));
  }

  void VerifyRanges() {
    Request group{Op::ReadRanges};
    std::vector<std::string> expected;
    uint32_t left = kRangeReplyBytes;
    size_t count = 1 + random_() % 24;
    for (size_t i = 0; i < count; ++i) {
      auto n = random_() % files_.size();
      auto& data = files_[n];
      uint64_t pos = random_() % (data.size() + 4097);
      if (i % 4 == 0) pos = data.empty() ? 0 : random_() % data.size();
      if (i % 4 == 1) pos = data.size();
      uint32_t length = std::min<uint32_t>(left, i % 8 == 0 ? kMaxRangeBytes : random_() % 8193);
      left -= length;
      group.batch.push_back({Name(n), RangeSpec(pos, length)});
      expected.push_back(data.substr(std::min<uint64_t>(pos, data.size()), length));
    }
    Reply result;
    // Alternate the single-frame path with two adjacent peer requests.
    // Use the same byte oracle and avoid changing the seed's mutation trace.
    if (count > 1 && count % 2 == 0) {
      Request second{Op::ReadRanges};
      auto middle = group.batch.begin() + count / 2;
      second.batch.assign(middle, group.batch.end());
      group.batch.erase(middle, group.batch.end());
      fs_->Attach(group);
      const Request* requests[]{&group, &second};
      OK(fs_->ReadGroup(requests, result));
    } else {
      result = Execute(group);
    }
    CHECK(result.results.size() == count);
    for (size_t i = 0; i < count; ++i) {
      OK(result.results[i].status);
      CHECK(result.results[i].data == expected[i]);
    }
  }
  // Reuse the name immediately after a failed producer. Expiry can race
  // later commits and recovery, but must only reclaim the hidden inode.
  void Stream(unsigned n) {
    const uint64_t size = (1 + random_() % 5) * kMaxRangeBytes + 1 + random_() % 4096;
    std::string image;
    Inode id = 0;
    for (uint64_t p = 0; p < size; p += kMaxRangeBytes) {
      auto count = std::min<uint64_t>(size - p, kMaxRangeBytes);
      Request req{Op::Ingest, kRoot, Name(n), p, std::string(count, static_cast<char>(random_()))};
      req.input_size = size;
      req.token = id;
      image += req.data;
      auto reply = Execute(std::move(req));
      CHECK(reply.entries.at(0).size == image.size());
      auto token = reply.entries.at(0).inode;
      CHECK(token && (!id || id == token));
      id = token;
      if (random_() % 3 == 0) Restart();
      if (image.size() == size) break;
      Request lookup{Op::Lookup, kRoot, Name(n)};
      fs_->Attach(lookup);
      Reply missing;
      CHECK(fs_->Apply(lookup, missing).code == KYTESTORE_NOT_FOUND);
      if (random_() % 5 == 0) {
        Execute({Op::Create, kRoot, Name(n), 0, "replacement"});
        files_[n] = "replacement";
        now_ += kFileLeaseMs;
        Execute({Op::Maintain});
        return;
      }
      if (random_() % 3 == 0) Execute({Op::Maintain});
    }
    files_[n] = std::move(image);
  }
  void Change(unsigned n) {
    auto& bytes = files_[n];
    auto op = random_() % 12;
    size_t offset = random_() % (kMaxRangeBytes + 1024);
    if (op == 0) {
      Execute({Op::Unlink, kRoot, Name(n)});
      if (random_() % 12 == 0) return Stream(n);
      Execute({Op::Create, kRoot, Name(n)});
      bytes.clear();
    } else if (op == 1 || bytes.size() > 2 * kMaxRangeBytes) {
      Execute({Op::Truncate, kRoot, Name(n), offset});
      bytes.resize(offset);
    } else {
      constexpr size_t lengths[] = {0, 1, 1024, 1025, 4095, 4096, 4097, 16384, 65536, kMaxRangeBytes};
      size_t len = lengths[random_() % std::size(lengths)];
      if (random_() % 2) len = random_() % 8192;
      std::string payload(len, static_cast<char>(random_()));
      if (op == 2) {
        payload.resize(std::min<size_t>(payload.size(), kMaxFileBytes));
        Execute({Op::Write, kRoot, Name(n), 0, payload});
        bytes = payload;
      } else if (op <= 5) {
        auto result = Execute({Op::Append, kRoot, Name(n), 0, payload});
        Decoder d(result.data);
        CHECK(d.U64() == bytes.size() && d.Done());
        bytes += payload;
      } else {
        if (op == 6) offset = 0;
        Execute({Op::PWrite, kRoot, Name(n), offset, payload});
        if (len) {
          bytes.resize(std::max(bytes.size(), offset + len));
          bytes.replace(offset, len, payload);
        }
      }
    }
  }
  uint64_t now_ = 50000;              // Deterministic clock for hidden and abandoned ingests.
  std::mt19937 random_;               // Seeded sequence, including reopen policy.
  Config config_;                     // Small Data Blobs force rotation.
  Memory disk_;                       // Only durable images survive a restart.
  std::unique_ptr<FileSystem> fs_;    // Replaced on each cold reopen.
  std::array<std::string, 8> files_;  // Independent images indexed by name.
};
}  // namespace
}  // namespace neofs::test
int main(int argc, char** argv) {
  unsigned first = argc > 1 ? std::stoul(argv[1]) : 47;
  unsigned seeds = argc > 2 ? std::stoul(argv[2]) : 2;
  unsigned steps = argc > 3 ? std::stoul(argv[3]) : 180;
  for (unsigned i = 0; i < seeds; ++i) {
    std::fprintf(stderr, "extent seed=%u steps=%u\n", first + i, steps);
    neofs::test::ExtentModel(first + i).Run(steps);
  }
}
