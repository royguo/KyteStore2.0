#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>

#include "../ut/common/blob_test_client.h"
#include "blob_chaos.h"

namespace kytestore::chaos {

class SoakClient {
 public:
  SoakClient(std::string_view coordinator, std::string_view layout, uint64_t seed, std::filesystem::path path,
             uint64_t cache_mib)
      : random_(seed), prefix_("soak/" + std::to_string(seed) + "/"), path_(std::move(path)), cached_(cache_mib != 0) {
    type_ = layout == "replica" ? ReplicaType::Replica : layout == "aw" ? ReplicaType::EcAw : ReplicaType::EcUaw;
    Require(layout == "replica" || layout == "aw" || layout == "uaw", "unknown layout");
    SdkOptions options{coordinator};
    options.request_timeout_ms = 4500;
    options.read_timeout_ms = options.write_timeout_ms = 1800;
    Check(sdk_.Initialize(options), "initialize writer SDK");
    const auto cache = path_.parent_path() / "reader-cache";
    if (cached_) {
      options.chunk_cache_dir = cache.native();
      options.chunk_cache_capacity_bytes = cache_mib << 20;
    }
    Check(observer_.Initialize(options), "initialize independent reader SDK");
    if (cached_) Require(CacheHitBytes() == 0, "fresh SDK inherited cached reads");
  }

  void Run() {
    // Only this process changes its names and data. Keep the acknowledged model in the application. Files written
    // at the last publication allow another SDK process to check the same facts after the whole cluster reopens.
    for (uint64_t epoch = 1;; ++epoch) {
      name_ = prefix_ + std::to_string(epoch);
      data_.clear();
      first_ = 0;
      auto previous = id_;
      BlobCreateOptions options{2U << 20, type_, name_, {}, 0, 1U << 20};
      if (type_ == ReplicaType::Replica)
        options.replica_count = 3;
      else
        options.ec = {4, 2, kStripe};
      BlobId created{};
      auto result = Retry(
          "create", [&] { return sdk_.CreateBlob(options, created); }, KYTESTORE_ALREADY_EXISTS);
      Retry("lookup", [&] { return observer_.LookupBlobId(name_, id_); });
      Require(id_.high && id_.low && !Equal(previous, id_) && (!result.ok() || Equal(id_, created)), "create identity");
      Verify();
      // Guarantee each API family while shuffling their relative order and the ranges supplied to them. An
      // additional append follows each cut so reclaimed offsets can contain bytes from a different generation.
      Write();
      std::array<unsigned, 7> ops{0, 0, 1, 2, 3, 4, 5};
      std::shuffle(ops.begin(), ops.end(), random_);
      for (auto op : ops) {
        std::cout << "STEP " << name_ << ' ' << op << ' ' << first_ << ' ' << data_.size() << std::endl;
        if (op == 0) Write();
        if (op == 1) Names();
        if (op == 2) {
          const auto units = (data_.size() - first_) / Alignment();
          const auto cut = first_ + (random_() % (units + 1)) * Alignment();
          Truncate(cut);
          Write();
        }
        if (op == 3) {
          const auto end = data_.size();
          uint64_t adopted = 0;
          Retry("ftruncate", [&] { return sdk_.FTruncateBlob(id_, end, adopted); });
          Require(adopted >= first_ && adopted <= end, "front cut outside retained data");
          first_ = adopted;
          Verify();
          Write();
        }
        if (op >= 4) Verify();
        std::this_thread::sleep_for(std::chrono::milliseconds(90 + random_() % 170));
      }
      Verify();
      std::cout << "EPOCH " << epoch << ' ' << id_.high << ' ' << id_.low << ' ' << first_ << ' ' << data_.size()
                << std::endl;
      if (cached_ && epoch % 32 == 0) std::cout << "CACHE_HITS " << CacheHitBytes() << std::endl;
      if (std::filesystem::exists(path_.parent_path() / "stop")) {
        if (cached_) std::cout << "CACHE_HITS " << CacheHitBytes() << std::endl;
        std::ofstream out(path_, std::ios::binary);
        out << name_ << '\n' << id_.high << ' ' << id_.low << ' ' << first_ << ' ' << data_.size() << '\n';
        out.write(data_.data(), static_cast<std::streamsize>(data_.size()));
        out.close();
        Require(bool(out), "write independent client model");
        return;
      }
      Retire(epoch % 2);
    }
  }

  void ColdVerify() {
    std::ifstream in(path_, std::ios::binary);
    size_t length = 0;
    std::getline(in, name_);
    in >> id_.high >> id_.low >> first_ >> length;
    Require(in && name_.starts_with(prefix_) && first_ <= length && length <= (2u << 20) && in.get() == '\n',
            "invalid external model");
    data_.resize(length);
    in.read(data_.data(), static_cast<std::streamsize>(length));
    Require(in && in.peek() == EOF, "short or trailing external model");
    Verify();
    CheckName(name_, true);
    // Every earlier Blob under this actor's prefix was acknowledged as removed before the outage.
    BlobListPage page;
    Retry("list_prefix", [&] { return observer_.ListBlobs(prefix_, {}, 2, page); });
    Require(!page.has_more && page.entries.size() == 1 && page.entries.front().name == name_ &&
                Equal(page.entries.front().id, id_),
            "cold prefix retained or resurrected an old binding");
    Retire(false);
    Retry("list_prefix", [&] { return observer_.ListBlobs(prefix_, {}, 1, page); });
    Require(!page.has_more && page.entries.empty(), "cold delete retained a visible binding");
    std::cout << "COLD " << length - first_ << std::endl;
  }

 private:
  uint64_t CacheHitBytes() {
    constexpr std::string_view metric = "kytestore_sdk_chunk_cache_hit_bytes_total ";
    std::string metrics;
    Check(observer_.GetMetricsText(metrics), "collect reader SDK cache counters");
    const auto at = metrics.find(metric);
    Require(at != metrics.npos, "missing enabled cache metric");
    return std::stoull(metrics.substr(at + metric.size()));
  }
  using Clock = std::chrono::steady_clock;
  static constexpr size_t kStripe = 65536;
  size_t Alignment() const { return type_ == ReplicaType::EcAw ? kStripe : 1; }
  static bool Equal(BlobId a, BlobId b) { return a.high == b.high && a.low == b.low; }
  static bool Transient(Status s) {
    return s.code == KYTESTORE_BUSY || s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_DEADLINE_EXCEEDED ||
           s.code == KYTESTORE_IO_TIMEOUT || s.code == KYTESTORE_OUTCOME_UNKNOWN;
  }
  static void Observe(std::string_view op, const Status& s) {
    std::cout << "API " << op << ' ' << kytestore_status_label(s.code) << ' ' << kytestore_status_label(s.cause_code)
              << std::endl;
  }
  // Retry only idempotent operations. A replay status is accepted only after a transient result, and namespace
  // changes are then checked by an independent client. Append never enters this helper.
  template <class F>
  Status Retry(std::string_view op, F f, int replay = -1, int expected = KYTESTORE_OK, int fenced = -1) {
    const auto deadline = Clock::now() + std::chrono::seconds(75);
    for (unsigned attempt = 0;; ++attempt) {
      auto s = f();
      Observe(op, s);
      if (s.code == expected || s.code == fenced || (attempt && s.code == replay)) return s;
      if (!Transient(s) || Clock::now() >= deadline)
        throw std::runtime_error(std::string(op) + " on " + name_ + " returned " + kytestore_status_label(s.code) +
                                 " detail=" + s.message);
      std::this_thread::sleep_for(std::chrono::milliseconds(120));
    }
  }

  BlobHandle Open(bool writing) {
    BlobHandle h;
    if (writing) {
      const auto deadline = Clock::now() + std::chrono::seconds(75);
      auto s = tests::AwaitControlReady(
          [&] {
            auto result = sdk_.OpenBlob(id_, BlobOpenMode::Append, h);
            Observe("open_writer", result);
            return result;
          },
          [&](const Status&) {
            if (Clock::now() >= deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(120));
            return true;
          },
          tests::ControlAttempt::FreshWriter);
      Check(s, "open_writer on " + name_ + " " + s.message);
    } else {
      Retry("open_reader", [&] { return observer_.OpenBlob(id_, BlobOpenMode::ReadOnly, h); });
    }
    return h;
  }

  void CheckName(const std::string& name, bool present) {
    BlobId id{};
    Retry(
        "lookup", [&] { return observer_.LookupBlobId(name, id); }, -1, present ? KYTESTORE_OK : KYTESTORE_NOT_FOUND);
    Require(present ? Equal(id, id_) : !id.high && !id.low, "unexpected name binding");
  }

  void Names() {
    const auto link = name_ + "/a", moved = name_ + "/b";
    Retry(
        "hardlink", [&] { return sdk_.HardLinkBlob(id_, link); }, KYTESTORE_ALREADY_EXISTS);
    CheckName(link, true);
    Retry(
        "rename", [&] { return sdk_.RenameBlob(id_, link, moved); }, KYTESTORE_NOT_FOUND);
    CheckName(link, false);
    CheckName(moved, true);
    std::string cursor;
    for (const auto& expected : {name_, moved}) {
      BlobListPage bindings;
      BlobNamePage names;
      Retry("list_prefix", [&] { return observer_.ListBlobs(name_, cursor, 1, bindings); });
      Retry("list_names", [&] { return observer_.ListBlobNames(id_, cursor, 1, names); });
      Require(bindings.entries.size() == 1 && bindings.entries[0].name == expected &&
                  Equal(bindings.entries[0].id, id_) && names.names == std::vector<std::string>{expected} &&
                  names.has_more == (cursor.empty()) && bindings.has_more == names.has_more,
              "incorrect paginated binding");
      cursor = expected;
    }
    Retry(
        "unlink", [&] { return sdk_.UnlinkBlob(id_, moved); }, KYTESTORE_NOT_FOUND);
    CheckName(moved, false);
    CheckName(name_, true);
  }

  void Retire(bool unlink) {
    Retry(
        unlink ? "unlink_last" : "delete", [&] { return unlink ? sdk_.UnlinkBlob(id_, name_) : sdk_.DeleteBlob(id_); },
        KYTESTORE_NOT_FOUND);
    CheckName(name_, false);
    BlobStat stat;
    Retry(
        "stat_deleted", [&] { return observer_.StatBlob(id_, stat); }, -1, KYTESTORE_NOT_FOUND);
  }

  void Read(BlobHandle& h, uint64_t off, std::string_view bytes, bool async) {
    std::string actual(bytes.size(), '?');
    size_t got = 0;
    Retry(async ? "pread_async" : "pread", [&] {
      Completion done;
      auto s = async ? h.PReadAsync(off, actual.data(), actual.size(), got, done)
                     : h.PRead(off, actual.data(), actual.size(), got);
      if (async && s.ok()) s = done.Wait();
      Require(s.ok() ? (got == bytes.size() && actual == bytes) : !got, "PRead returned incorrect bytes or length");
      return s;
    });
  }

  void Verify() {
    BlobStat stat{};
    Retry("stat", [&] { return observer_.StatBlob(id_, stat); });
    Require(stat.used_size_bytes == data_.size() && stat.first_valid_offset == first_ &&
                stat.capacity_bytes == (2u << 20) && stat.link_count == 1 && stat.replica_type == type_,
            "published extent, layout or link count disagrees with the model");
    auto h = Open(false);
    const auto retained = std::string_view(data_).substr(first_);
    if (!retained.empty()) Read(h, first_, retained, random_() % 2);
    if (!retained.empty()) {
      const auto delta = random_() % retained.size();
      const auto width = std::min<size_t>(37, retained.size() - delta);
      std::array<std::array<char, 37>, 2> buffers{};
      const bool async = random_() % 2;
      Retry(async ? "multipread_async" : "multipread", [&] {
        BlobReadRange ranges[]{{first_ + delta, buffers[0].data(), width}, {first_, buffers[1].data(), width}};
        Completion done;
        auto s = async ? h.MultiPReadAsync(ranges, 2, done) : h.MultiPRead(ranges, 2);
        if (async && s.ok()) s = done.Wait();
        for (auto& r : ranges)
          if (s.ok() || r.bytes_read)
            Require(!r.status.code && r.bytes_read == width &&
                        std::string_view(static_cast<char*>(r.buffer), width) ==
                            std::string_view(data_).substr(r.offset, width),
                    "MultiPRead returned incorrect bytes");
        return s;
      });
    }
    char byte = 0;
    size_t got = 1;
    Retry("pread_eof", [&] { return h.PRead(data_.size(), &byte, 1, got); });
    Require(!got, "read past durable end");
    if (first_) {
      Retry(
          "pread_released", [&] { return h.PRead(first_ - 1, &byte, 1, got); }, -1, KYTESTORE_OUT_OF_RANGE);
      Require(!got, "released byte became visible");
    }
    Retry("close_reader", [&] { return h.Close(); });
  }

  void Truncate(size_t end) {
    const auto deadline = Clock::now() + std::chrono::seconds(75);
    auto status = tests::ReconcileTailCut(
        data_.size(), end,
        [&] {
          auto s = sdk_.TruncateBlob(id_, end);
          Observe("truncate", s);
          return s;
        },
        [&](uint64_t& observed) -> Status {
          BlobStat stat{};
          auto s = observer_.StatBlob(id_, stat);
          Observe("stat_after_truncate", s);
          if (s.ok() && stat.first_valid_offset != first_) return {KYTESTORE_CORRUPTION, "tail cut changed the prefix"};
          observed = stat.used_size_bytes;
          return s;
        },
        [&](const Status&) {
          if (Clock::now() >= deadline) return false;
          std::this_thread::sleep_for(std::chrono::milliseconds(120));
          return true;
        });
    Check(status, "truncate on " + name_);
    data_.resize(end);
    Verify();
  }

  void Write() {
    const auto size = type_ == ReplicaType::EcAw ? (1 + random_() % 2) * kStripe : 1 + random_() % (2 * kStripe);
    const auto payload = Payload(random_(), size);
    const auto before = data_.size();
    auto h = Open(true);
    const auto deadline = Clock::now() + std::chrono::seconds(90);
    while (data_.size() < before + size) {
      const auto offset = data_.size();
      const auto pending = std::string_view(payload).substr(offset - before);
      BlobAppendResult out{};
      const bool async = random_() % 2;
      Completion done;
      auto s = async ? h.AppendAsync(pending, out, done) : h.Append(pending, out);
      if (async && s.ok()) s = done.Wait();
      Observe(async ? "append_async" : "append", s);
      if (s.ok()) {
        if (out.offset != offset || out.length != pending.size()) {
          std::cerr << "Append range mismatch blob=" << id_.high << '/' << id_.low << " name=" << name_
                    << " expected_offset=" << offset << " expected_length=" << pending.size()
                    << " returned_offset=" << out.offset << " returned_length=" << out.length << '\n';
          Require(false, "Append acknowledged the wrong range");
        }
        data_.append(pending);
        break;
      }
      Require(!out.length && (Transient(s) || s.code == KYTESTORE_CONFLICT) && Clock::now() < deadline,
              "Append failed definitively or stalled");
      // Reacquire writer authority before inspecting the adopted end. Check every adopted byte against the
      // submitted payload, then submit only its missing suffix. A definite rejection cannot advance the end.
      h = {};
      h = Open(true);
      BlobStat stat{};
      Retry("stat_takeover", [&] { return observer_.StatBlob(id_, stat); });
      Require(stat.first_valid_offset == first_ && stat.used_size_bytes >= offset &&
                  stat.used_size_bytes <= before + size &&
                  (s.code == KYTESTORE_OUTCOME_UNKNOWN || stat.used_size_bytes == offset),
              "takeover selected an impossible EOF");
      auto adopted = pending.substr(0, stat.used_size_bytes - offset);
      if (!adopted.empty()) {
        auto reader = Open(false);
        Read(reader, offset, adopted, false);
        data_.append(adopted);
      }
    }
    if (random_() % 2) Publish(h, false);
    Publish(h, true);
  }

  void Publish(BlobHandle& h, bool closing) {
    const auto deadline = Clock::now() + std::chrono::seconds(90);
    for (;;) {
      uint64_t end = 0;
      const auto status = Retry(
          closing ? "close_writer" : "sync", [&] { return closing ? h.Close() : h.SyncBlobMeta(end); }, -1,
          KYTESTORE_OK, KYTESTORE_CONFLICT);
      if (status.ok()) {
        Require(closing || end == data_.size(), "Sync published an incorrect EOF");
        Verify();
        return;
      }
      // A control outage can outlast this handle's lease after Append or Sync succeeded. MS must fence the
      // old writer. Reopen and verify every previously acknowledged byte before publishing with the successor.
      Require(Clock::now() < deadline, "writer remained fenced after reacquisition");
      h = {};
      h = Open(true);
      Verify();
    }
  }

  Sdk sdk_, observer_;
  std::mt19937_64 random_;
  std::string prefix_, name_, data_;
  std::filesystem::path path_;
  bool cached_;
  ReplicaType type_;
  BlobId id_{};
  uint64_t first_ = 0;
};
}  // namespace kytestore::chaos

int main(int argc, char** argv) try {
  if (argc != 7) return 2;
  kytestore::chaos::SoakClient client(argv[1], argv[2], std::stoull(argv[3]), argv[4], std::stoull(argv[6]));
  if (std::string_view(argv[5]) == "run")
    client.Run();
  else if (std::string_view(argv[5]) == "cold")
    client.ColdVerify();
  else
    return 2;
  return 0;
} catch (const std::exception& e) {
  std::cerr << "soak client failed: " << e.what() << '\n';
  return 1;
}
