// Long-running black-box consumer. Each key has a single mutator and is checked from both SDKs.
#include <array>
#include <atomic>
#include <chrono>
#include <fstream>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <thread>
#include <tuple>

#include "../check.h"
#include "../link_audit.h"
#include "kytestore/c/blob.h"
#include "neofs/hdfs/filesystem.h"

namespace neofs::test {
// Only armed during single-threaded setup. Reject a real SDK append before
// submission, without touching the MS lease or the NM file token.
static std::atomic<bool> reject_append{false};
extern "C" decltype(kytestore_blob_append_with_timeout) __real_kytestore_blob_append_with_timeout;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_append_with_timeout(kytestore_blob_handle_t* handle,
                                                                             const void* bytes, size_t n,
                                                                             kytestore_blob_append_result_t* result,
                                                                             uint32_t timeout,
                                                                             kytestore_blob_completion_t completion) {
  if (reject_append.exchange(false)) {
    CHECK(completion.done);
    completion.done(completion.context, {KYTESTORE_CLOSED, KYTESTORE_OK});
    return {};
  }
  return __real_kytestore_blob_append_with_timeout(handle, bytes, n, result, timeout, completion);
}

using Clock = std::chrono::steady_clock;
static constexpr unsigned kWorkers = 8;
static constexpr unsigned kFiles = 256;
struct Version {
  Inode inode = 0;        // Zero means absent. A confirmed create pins the identity until deletion.
  uint64_t revision = 0;  // Byte pattern selected at creation or overwrite.
  unsigned side = 0;      // Which of the two same-shard names is bound.
};
struct Slot {
  std::array<std::string, 2> names;  // Both route to the worker's shard.
  Version value;                     // Last acknowledged or reconciled state, owned by one worker.
};
static std::string Payload(unsigned i, uint64_t revision) {
  std::string value = std::to_string(i) + "/" + std::to_string(revision);
  // Cross empty, small and maximum file sizes repeatedly. Consecutive revisions
  // must remain distinguishable when reconciling an uncertain overwrite.
  const auto selector = (revision + i) % 16;
  constexpr unsigned edges[] = {0, 1, 127, 128, 129, 513, kMaxFileBytes - 1, kMaxFileBytes};
  const auto size = selector < std::size(edges) ? edges[selector] : 40 + (revision * 37 + i * 13) % 350;
  value.resize(size, static_cast<char>(revision + i));
  return value;
}
static bool Transient(const Status& s) {
  switch (s.code) {
    case KYTESTORE_UNAVAILABLE:
    case KYTESTORE_CLOSED:
    case KYTESTORE_BUSY:
    case KYTESTORE_IO_TIMEOUT:
    case KYTESTORE_IO_ERROR:
    case KYTESTORE_DEADLINE_EXCEEDED:
    case KYTESTORE_OUTCOME_UNKNOWN:
      return true;
    default:
      return false;
  }
}

class Soak {
 public:
  Soak(const std::string& coordinator, unsigned seed, unsigned rate, bool batches)
      : seed_(seed), rate_(rate), batches_(batches) {
    Options o;
    o.resources = {4, 128ull << 20};
    o.coordinator_endpoints = coordinator;
    o.shard_count = 2;
    for (auto& client : clients_) OK(client.Open(o));
  }
  void Run(unsigned seconds, const std::string& oracle) {
    Entry parent, root;
    if (seconds) {
      OK(clients_[0].Mkdir("/", "dataset", parent));
      OK(clients_[0].Mkdir("/dataset/endurance", root, {.stripe_count = 2}));
    } else {
      OK(clients_[1].Stat("/", "dataset", parent));
      OK(clients_[1].Stat("/dataset/endurance", root));
    }
    std::vector<uint16_t> owners;
    OK(clients_[1].OpenDir("/dataset/endurance", dir_));
    OK(clients_[1].GetDirectoryShards(dir_, owners));
    CHECK(owners == std::vector<uint16_t>({0, 1}));
    CHECK(root.IsStriped());

    ChooseNames();
    if (seconds) CheckLocalDirectories(true);
    if (!seconds) {
      std::ifstream in(oracle);
      Inode expected = 0;
      in >> expected;
      CHECK(expected == root.inode);
      for (auto& slot : slots_) {
        auto& v = slot.value;
        in >> v.inode >> v.revision >> v.side;
        CHECK(in.good() && v.side < 2);
      }
      Verify();
      Report("reopened");
      return;
    }
    for (unsigned i = 0; i < kFiles; ++i) {
      Entry e;
      OK(clients_[i % 2].CreateFile(dir_, slots_[i].names[0], e, Payload(i, 1)));
      slots_[i].value = {e.inode, 1, 0};
    }
    start_ = Clock::now();
    deadline_ = start_ + std::chrono::seconds(seconds);
    Report("ready");
    std::vector<std::thread> threads;
    for (unsigned t = 0; t < kWorkers; t++) threads.emplace_back(&Soak::Work, this, t);
    if (batches_) {
      threads.emplace_back(&Soak::Walk, this);
      threads.emplace_back(&Soak::DeleteTrees, this);
    }
    while (Clock::now() < deadline_) {
      std::this_thread::sleep_until(std::min(Clock::now() + std::chrono::seconds(1), deadline_));
      Report("progress");
    }
    for (auto& th : threads) th.join();
    CHECK(unknown_ == resolved_);
    Verify();
    std::ofstream out(oracle);
    out << root.inode << "\n";
    for (auto& slot : slots_) {
      const auto& v = slot.value;
      out << v.inode << ' ' << v.revision << ' ' << v.side << '\n';
    }
    out.close();
    CHECK(out.good());
    Report("verified");
  }

 private:
  void FailedRead(const Status& s, const char* api, Clock::time_point begin) {
    const auto now = Clock::now();
    ++unavailable_;
    // Count SDK calls that actually returned a transient failure to the application.
    // No path, token or file contents are included in the report.
    std::printf(
        "{\"phase\":\"read_failure\",\"api\":\"%s\",\"ms\":%lld,\"latency_us\":%lld,"
        "\"code\":\"%s\",\"cause\":\"%s\"}\n",
        api, static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(now - start_).count()),
        static_cast<long long>(std::chrono::duration_cast<std::chrono::microseconds>(now - begin).count()),
        kytestore_status_label(s.code), kytestore_status_label(s.cause_code));
  }
  void ChooseNames() {
    for (unsigned i = 0; i < kFiles; ++i) {
      for (unsigned n = 0, side = 0; side < 2; ++n) {
        std::string name = "part-" + std::to_string(i) + "-" + std::to_string(n);
        uint16_t owner = 99;
        OK(clients_[0].ShardFor(dir_, name, owner));
        if (owner == i % 2) slots_[i].names[side++] = std::move(name);
      }
    }
  }
  // A mutation interrupted by a transport failure can have taken effect. Observe both possible names.
  // Only its exact before or after state is legal. Never submit a second write to make the check pass.
  bool Reconcile(unsigned i, const Version& proposed) {
    auto& client = clients_[1];
    auto& slot = slots_[i];
    auto until = Clock::now() + std::chrono::seconds(60);
    for (;;) {
      CHECK(Clock::now() < until);
      std::vector<BatchResult> results;
      auto s = client.StatMany(dir_, {slot.names[0], slot.names[1]}, results);
      if (Transient(s)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
        continue;
      }
      OK(s);
      CHECK(results.size() == 2);
      Version observed;
      std::string bytes;
      for (unsigned side = 0; side < 2; ++side) {
        const auto& r = results[side];
        if (r.status.code == KYTESTORE_NOT_FOUND) continue;
        OK(r.status);
        CHECK(!observed.inode && !r.entry.directory);
        observed.inode = r.entry.inode;
        observed.side = side;
      }
      if (observed.inode) {
        auto read = client.ReadFileAsync(dir_, slot.names[observed.side]).get();
        s = std::move(read.status);
        bytes = std::move(read.data);
        if (Transient(s)) continue;
        OK(s);
      }
      auto matches = [&](const Version& v) {
        if (!v.inode) return !observed.inode;
        return observed.inode && (v.inode == observed.inode || v.inode == UINT64_MAX) && observed.side == v.side &&
               bytes == Payload(i, v.revision);
      };
      if (matches(slot.value)) {
        ++before_;
        return false;
      } else {
        if (!matches(proposed)) {
          std::fprintf(stderr, "unreconciled slot=%u old=%lu/%lu/%u proposed=%lu/%lu/%u observed=%lu/%u bytes=%zu\n", i,
                       slot.value.inode, slot.value.revision, slot.value.side, proposed.inode, proposed.revision,
                       proposed.side, observed.inode, observed.side, bytes.size());
          std::abort();
        }
        slot.value = proposed;
        slot.value.inode = observed.inode;
        ++after_;
      }
      return true;
    }
  }
  enum class Operation { Read, Write, Create, Remove, Rename };
  // Each worker owns disjoint names that route to a single shard. All selected
  // items have known preconditions. One RPC fits one commit, including after GC.
  void Batch(unsigned base, Client& client, Operation op) {
    constexpr unsigned count = 16;
    std::array<unsigned, count> indices{};
    std::array<Version, count> proposals{};
    std::vector<FileInput> updates;
    std::vector<RenameInput> moves;
    std::vector<std::string> names;
    for (unsigned offset = 0; offset < count; ++offset) {
      auto i = (base + offset * kWorkers) % kFiles;
      const auto& slot = slots_[i];
      const auto& v = slot.value;
      if (op == Operation::Create ? v.inode != 0 : op != Operation::Read && !v.inode) continue;
      indices[names.size()] = i;
      auto& next = proposals[names.size()];
      next = v;
      names.push_back(slot.names[v.side]);
      if (op == Operation::Rename) {
        next.side = 1 - v.side;
        moves.push_back({names.back(), slot.names[next.side]});
      } else if (op == Operation::Remove) {
        next.inode = 0;
        ++next.revision;
      } else if (op != Operation::Read) {
        if (op == Operation::Create) next.inode = UINT64_MAX;
        updates.push_back({names.back(), Payload(i, ++next.revision)});
      }
    }
    if (names.empty()) return;
    ++batch_calls_;
    std::vector<BatchResult> results;
    Status s;
    // These names are unique and small enough for one RPC on either create path.
    const bool bulk = op == Operation::Create && (base / kWorkers) % 2;
    const auto begin = Clock::now();
    switch (op) {
      case Operation::Read:
        if ((base / kWorkers) % 2) {
          auto read = client.PReadAsync(dir_, names).get();
          s = std::move(read.status);
          results = std::move(read.rows);
        } else {
          s = client.PRead(dir_, names, results);
        }
        break;
      case Operation::Write:
        s = client.WriteFiles(dir_, updates, results);
        break;
      case Operation::Create:
        s = bulk ? client.IngestFiles(dir_, Sources(updates), results) : client.CreateFiles(dir_, updates, results);
        break;
      case Operation::Remove:
        s = client.UnlinkMany(dir_, names, results);
        break;
      case Operation::Rename:
        s = client.RenameMany(dir_, dir_, moves, results);
        break;
    }
    if (!s.ok()) {
      if (!Transient(s)) OK(s);
      if (op == Operation::Read) {
        FailedRead(s, (base / kWorkers) % 2 ? "PReadBatchAsync" : "PReadBatch", begin);
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
        return;
      }
      if (s.code == KYTESTORE_OUTCOME_UNKNOWN) ++unknown_;
      size_t applied = 0;
      for (size_t j = 0; j < names.size(); ++j) applied += Reconcile(indices[j], proposals[j]);
      CHECK(applied == 0 || applied == names.size());
      if (s.code == KYTESTORE_OUTCOME_UNKNOWN) ++resolved_;
      ++batch_reconciled_;
      return;
    }
    CHECK(results.size() == names.size());
    for (size_t j = 0; j < names.size(); ++j) {
      auto i = indices[j];
      auto& v = slots_[i].value;
      auto& result = results[j];
      if (op == Operation::Read) {
        if (!v.inode)
          CHECK(result.status.code == KYTESTORE_NOT_FOUND);
        else {
          OK(result.status);
          CHECK(result.entry.inode == v.inode && result.entry.name == names[j]);
          CHECK(result.data == Payload(i, v.revision) && result.entry.size == result.data.size());
        }
        ++reads_[i % 2];
      } else {
        OK(result.status);
        v = proposals[j];
        if (op == Operation::Create) {
          CHECK(result.entry.inode != 0 && result.entry.name == names[j] && !result.entry.directory);
          CHECK(result.entry.size == updates[j].data.size());
          v.inode = result.entry.inode;
        }
        ++writes_[i % 2];
      }
    }
    if (bulk)
      ++ingests_;
    else if (op == Operation::Create)
      ++creates_;
    if (op == Operation::Remove) ++removes_;
    if (op == Operation::Rename) ++renames_;
    if (op == Operation::Write) ++overwrites_;
  }
  // Workers zero and one keep a fixed population in both shards throughout mixed traffic.
  // The rest may insert, rename or delete entries between pages. Every completed walk must
  // still contain each fixed identity once and advance strictly in shard, hash and name order.
  void Walk() {
    std::map<std::string, Inode> fixed;
    for (unsigned i = 0; i < kFiles; ++i)
      if (i % kWorkers < 2) fixed.emplace(slots_[i].names[0], slots_[i].value.inode);
    Client& reader = clients_[1];
    while (Clock::now() < deadline_) {
      size_t found = 0;
      Listing page;
      std::tuple<uint16_t, uint64_t, std::string> last{};
      bool retrying = false;
      do {
        if (Clock::now() >= deadline_) return;
        const auto cursor = page.next;
        auto s = reader.ListFiles(dir_, cursor, 7, page);
        if (Transient(s)) {
          CHECK(page.next == cursor);
          retrying = true;
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
          continue;
        }
        OK(s);
        if (retrying) ++resumed_;
        retrying = false;
        CHECK(page.entries.size() <= 7 && (!page.entries.empty() || page.next.empty()));
        for (const auto& e : page.entries) {
          uint16_t shard = 0;
          OK(reader.ShardFor(dir_, e.name, shard));
          auto current = std::make_tuple(shard, DirectoryHash(e.name), e.name);
          CHECK(last < current);
          last = std::move(current);
          if (auto it = fixed.find(e.name); it != fixed.end()) {
            CHECK(it->second == e.inode);
            ++found;
          }
        }
      } while (retrying || !page.next.empty());
      CHECK(found == fixed.size());
      ++walks_;
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }
  void Work(unsigned t) {
    auto& client = clients_[(t / 2) % 2];
    hdfs::FileSystem hadoop(client);
    std::string uri;
    OK(hadoop.GetUri(uri));
    unsigned reads = 0;
    std::mt19937 rng(seed_ + t);
    while (Clock::now() < deadline_) {
      auto i = static_cast<unsigned>(t + kWorkers * (rng() % (kFiles / kWorkers)));
      auto& slot = slots_[i];
      auto v = slot.value;
      const auto& name = slot.names[v.side];
      auto mutate = (!batches_ || t >= 2) && rng() % 1000 < rate_;
      if (batches_ && rng() % 4 == 0) {
        constexpr Operation operations[] = {Operation::Write,  Operation::Rename, Operation::Remove,
                                            Operation::Create, Operation::Write,  Operation::Create};
        auto op = mutate ? operations[rng() % std::size(operations)] : Operation::Read;
        Batch(i, clients_[rng() % 2], op);
        continue;
      }
      if (mutate) {
        Status s;
        auto next = v;
        ++next.revision;
        unsigned choice = rng() % 10;
        if (!v.inode) {
          Entry e;
          s = client.CreateFile(dir_, name, e, Payload(i, next.revision));
          next.inode = s.ok() ? e.inode : UINT64_MAX;
        } else if (choice < 2) {
          s = client.Unlink(dir_, name);
          next.inode = 0;
        } else if (choice < 4) {
          next.side = 1 - v.side;
          next.revision = v.revision;
          s = client.Rename(dir_, name, dir_, slot.names[next.side]);
        } else
          s = client.WriteFile(dir_, name, Payload(i, next.revision));
        if (s.ok()) {
          ++writes_[i % 2];
          slot.value = next;
        } else {
          if (!Transient(s)) OK(s);
          if (s.code == KYTESTORE_OUTCOME_UNKNOWN) ++unknown_;
          Reconcile(i, next);
          if (s.code == KYTESTORE_OUTCOME_UNKNOWN) ++resolved_;
        }
      } else {
        // A path probe can wait on the other owner for longer than the
        // pause. Keep a reader and a mutator per shard on the open directory.
        // The other half still samples both HDFS lookups at twice the rate
        // and owns the sampled slot for the duration of both calls.
        if (t >= kWorkers / 2 && ++reads % 16 == 0) {
          hdfs::FileStatus info;
          auto path = "/dataset/endurance/" + name;
          bool exists = false;
          auto type = hadoop.IsFile(path, exists);
          if (!Transient(type)) {
            OK(type);
            CHECK(exists == bool(v.inode));
          }
          auto status = hadoop.GetFileStatus(path, info);
          if (!Transient(status)) {
            if (!v.inode) {
              CHECK(status.code == KYTESTORE_NOT_FOUND);
            } else {
              OK(status);
              CHECK(info.path == uri + path && !info.directory && info.length == Payload(i, v.revision).size());
            }
            ++hdfs_checks_;
          }
        }
        std::string value;
        const auto begin = Clock::now();
        auto s = clients_[rng() % 2].ReadFile(dir_, name, value);
        if (Transient(s)) {
          FailedRead(s, "ReadFile", begin);
          std::this_thread::sleep_for(std::chrono::milliseconds(25));
          continue;
        }
        if (!v.inode)
          CHECK(s.code == KYTESTORE_NOT_FOUND);
        else {
          OK(s);
          CHECK(Payload(i, v.revision) == value);
        }
        ++reads_[i % 2];
      }
    }
  }
  // Check the largest window across owners with duplicates, renamed entries and
  // expected misses. Repeat on a fresh SDK after both owners restart.
  void VerifyWindow() {
    std::vector<std::string> names;
    for (unsigned i = 0; i < kMaxReadBatch; ++i) names.push_back(slots_[i % kFiles].names[(i / kFiles) % 2]);
    std::vector<BatchResult> results, metadata;
    OK(clients_[0].StatMany(dir_, names, metadata, ReadOrder::kDirectoryHash));
    OK(clients_[1].PRead(dir_, names, results));
    CHECK(names.size() == results.size() && metadata.size() == results.size());
    for (unsigned i = 0; i < names.size(); ++i) {
      const auto& v = slots_[i % kFiles].value;
      const auto& result = results[i];
      const auto& entry = metadata[i].entry;
      CHECK(metadata[i].status.code == result.status.code && metadata[i].data.empty());
      CHECK(entry.inode == result.entry.inode && entry.name == result.entry.name);
      CHECK(entry.size == result.entry.size && !entry.directory);
      if (!v.inode || v.side != (i / kFiles) % 2) {
        CHECK(result.status.code == KYTESTORE_NOT_FOUND && result.data.empty());
        continue;
      }
      OK(result.status);
      CHECK(result.entry.inode == v.inode && result.entry.name == names[i]);
      CHECK(result.data == Payload(i % kFiles, v.revision) && result.entry.size == result.data.size());
    }
  }
  // Keep one HDFS writer on each shard through the injected outages. The
  // independent client must observe the lease after recovery, then see its
  // release both immediately and after a cold reopen of the whole cluster.
  void CheckWriter(const std::string& path, uint16_t owner, bool create) {
    hdfs::FileSystem fs(clients_[0]), peer(clients_[1]);
    auto& stream = writers_[owner];
    if (create) {
      OK(fs.Create(path, stream.emplace()));
      OK(stream->Write("be"));
      reject_append = true;
      OK(stream->Write("fore"));
      CHECK(!reject_append);
      std::string actual;
      OK(clients_[1].ReadFile(path, actual));
      CHECK(actual == "before");
      return;
    }
    hdfs::OutputStream other;
    if (stream) {
      CHECK(peer.Append(path, other).code == KYTESTORE_BUSY);
      CHECK(clients_[1].WriteFile(path, "conflict").code == KYTESTORE_BUSY);
      std::string data;
      OK(clients_[1].ReadFile(path, data));
      CHECK(data == "before");
      OK(stream->Write("-after"));
      OK(stream->Flush());
      WriterLeaseInfo target;
      OK(clients_[1].GetWriterLease(path, target));
      CHECK(target.active && target.exclusive);
      bool recovered = false;
      OK(peer.RecoverLease(path, recovered));
      CHECK(recovered);
      OK(peer.Append(path, other));
      CHECK(clients_[0].RecoverLease(path, target.lease_id).code == KYTESTORE_CONFLICT);
      CHECK(stream->Write("stale").code == KYTESTORE_CLOSED);
      CHECK(stream->Close().code == KYTESTORE_CLOSED);
      stream.reset();
    } else {
      bool closed = false;
      OK(peer.IsFileClosed(path, closed));
      CHECK(closed);
      OK(peer.Append(path, other));
    }
    OK(other.Close());
    std::string data;
    OK(clients_[0].ReadFile(path, data));
    CHECK(data == "before-after");
  }
  // Independently exercise ordinary directories on both owners alongside the striped workload.
  // After faults and cold restart, compare every name and value without consulting old SDK state.
  void CheckLocalDirectories(bool create) {
    DirectoryHandle first;
    for (uint16_t owner = 0; owner < 2; ++owner) {
      std::string root = "local-" + std::to_string(owner);
      uint16_t shard = 0;
      for (;;) {
        OK(clients_[0].ShardFor("/", root, shard));
        if (shard == owner) break;
        root += "x";
      }
      Entry dir;
      if (create) {
        OK(clients_[0].Mkdir("/", root, dir, DirectoryLayout::kLocal));
      } else {
        OK(clients_[1].Stat("/", root, dir));
      }
      DirectoryHandle local;
      OK(clients_[0].OpenDir("/" + root, local));
      CheckWriter("/" + root + "/writer", owner, create);
      std::vector<FileInput> rows;
      std::vector<std::string> names;
      for (unsigned i = 0; i < 65; ++i) {
        names.push_back("leaf-" + std::to_string(i));
        rows.push_back({names.back(), Payload(i + owner * 65, 5)});
      }
      std::vector<BatchResult> results;
      if (create) {
        OK(clients_[0].IngestFiles(local, Sources(rows), results));
        for (const auto& result : results) OK(result.status);
      }
      std::vector<uint16_t> owners;
      OK(clients_[1].GetDirectoryShards(local, owners));
      CHECK(owners == std::vector<uint16_t>{owner});
      if (!owner) {
        first = local;
      } else {
        CHECK(clients_[0].Rename(local, names[0], first, names[0]).code == KYTESTORE_ALREADY_EXISTS);
        // Keep a moved, sparse file live through all owner failures and full replay.
        std::string range(65535, 'a');
        range.replace(4094, 5, "patch");
        if (create) {
          Entry item;
          OK(clients_[0].CreateFile(local, "moving", item));
          uint64_t offset = 1;
          OK(clients_[1].Append(local, "moving", std::string(range.size(), 'a'), offset));
          CHECK(offset == 0);
          OK(clients_[1].PWrite(local, "moving", 4094, "patch"));
          OK(clients_[0].PWrite(local, "moving", 1ULL << 33, "tail"));
          OK(clients_[1].CreateFile(first, "foreign", item, "replaced"));
          FileHandle handle;
          OK(clients_[1].OpenFile(first, "foreign", handle));
          OK(clients_[0].Rename(local, "moving", first, "foreign", RenameMode::kReplace));
          std::string previous;
          OK(clients_[0].PRead(handle, 0, 128, previous));
          CHECK(previous == "replaced");
          OK(clients_[1].CloseFile(handle));
          // Keep two names on different owners during every injected fault.
          // All reads must still find the same sparse inode after cold replay.
          OK(clients_[1].Link(first, "foreign", local, "alias"));
          OK(clients_[0].Link(local, "alias", first, "temporary-link"));
          OK(clients_[1].Unlink(first, "temporary-link"));
        }
        Entry moved;
        CHECK(clients_[0].Stat(local, "moving", moved).code == KYTESTORE_NOT_FOUND);
        OK(clients_[1].Stat(first, "foreign", moved));
        CHECK(static_cast<uint16_t>(moved.inode) == owner && moved.size == (1ULL << 33) + 4);
        Entry alias;
        OK(clients_[0].Stat(local, "alias", alias));
        CHECK(alias.inode == moved.inode && alias.nlink == 2 && moved.nlink == 2 && alias.size == moved.size);
        std::string actual;
        OK(clients_[0].PRead(local, "alias", 0, range.size(), actual));
        CHECK(actual == range);
        OK(clients_[0].PRead(first, "foreign", 0, range.size(), actual));
        CHECK(actual == range);
        OK(clients_[1].PRead(first, "foreign", (1ULL << 33) - 32, 128, actual));
        CHECK(actual == std::string(32, 0) + "tail");
        std::string original;
        OK(clients_[1].ReadFile(first, names[0], original));
        CHECK(original == Payload(0, 5));
      }
      OK(clients_[1].PRead(local, names, results));
      CHECK(results.size() == rows.size());
      for (size_t i = 0; i < results.size(); ++i) {
        OK(results[i].status);
        CHECK(results[i].data == rows[i].data);
      }
    }
  }
  // One mutator owns this name. Reconcile after every uncertain operation
  // through the other SDK. Never reuse it before confirming absence.
  void DeleteTrees() {
    const auto root = "/delete-work";
    auto cleanup = [&]() {
      bool removed = false;
      auto s = clients_[1].RemoveTree(root, removed);
      if (!s.ok() && s.code != KYTESTORE_NOT_FOUND && !Transient(s)) OK(s);
      bool exists = true;
      s = clients_[0].Exists(root, exists);
      if (!s.ok() && !Transient(s)) OK(s);
      return s.ok() && !exists;
    };
    auto retry = [&] {
      while (!cleanup()) {
        ++tree_retries_;
        CHECK(Clock::now() < deadline_ + std::chrono::seconds(30));
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    };
    std::vector<FileInput> rows;
    for (size_t i = 0; i < 133; ++i) rows.push_back({"sample-" + std::to_string(i), "data"});
    while (Clock::now() < deadline_) {
      Entry d;
      auto s = clients_[0].Mkdir(root, d, DirectoryLayout::kStriped);
      if (s.ok()) s = clients_[0].Mkdir("/delete-work/parts", d, DirectoryLayout::kStriped);
      if (s.ok()) {
        std::vector<BatchResult> results;
        s = clients_[0].IngestFiles("/delete-work/parts", Sources(rows), results);
        if (s.ok()) {
          CHECK(results.size() == rows.size());
          for (const auto& r : results)
            if (!r.status.ok()) {
              if (!Transient(r.status)) OK(r.status);
              s = r.status;
            }
        }
      }
      if (!s.ok() && !Transient(s)) OK(s);
      retry();
      if (s.ok()) ++trees_;
      std::this_thread::sleep_for(std::chrono::milliseconds(250));
    }
  }

  void Verify() {
    bool leftovers = true;
    OK(clients_[0].Exists("/delete-work", leftovers));
    CHECK(!leftovers);
    CheckLocalDirectories(false);
    CheckLinkCounts(clients_[1]);
    VerifyWindow();
    std::set<std::string> expected, listed;
    std::set<Inode> identities;
    uint64_t expected_bytes = 0;
    for (unsigned i = 0; i < kFiles; ++i) {
      const auto& slot = slots_[i];
      for (unsigned side = 0; side < 2; ++side) {
        Entry e;
        auto s = clients_[1].Stat(dir_, slot.names[side], e);
        if (!slot.value.inode || side != slot.value.side)
          CHECK(s.code == KYTESTORE_NOT_FOUND);
        else {
          OK(s);
          CHECK(e.inode == slot.value.inode && identities.insert(e.inode).second);
          expected.insert(e.name);
          std::string value;
          OK(clients_[0].ReadFile(dir_, e.name, value));
          CHECK(value == Payload(i, slot.value.revision) && e.size == value.size());
          expected_bytes += value.size();
        }
      }
    }
    Listing batch;
    do {
      OK(clients_[0].ListFiles(dir_, batch.next, 13, batch));
      for (const auto& e : batch.entries) CHECK(listed.insert(e.name).second);
    } while (!batch.next.empty());
    CHECK(expected == listed);
    // Repeat the listing through the public adapter after recovery and
    // again after a cold restart. Compare file content with native IO.
    hdfs::FileSystem hadoop(clients_[1]);
    std::string uri;
    OK(clients_[0].GetUri(uri));
    const auto prefix = uri + "/dataset/endurance/";
    uint64_t used;
    OK(hadoop.GetUsed("/dataset/endurance", used));
    CHECK(used == expected_bytes);
    listed.clear();
    OK(hadoop.ListFiles("/dataset/endurance", true, [&](const hdfs::FileStatus& row) {
      CHECK(row.path.starts_with(prefix) && listed.insert(row.path.substr(prefix.size())).second);
      return Status{};
    }));
    CHECK(expected == listed);
    listed.clear();
    OK(hadoop.ListLocatedStatus("/dataset/endurance", [&](const hdfs::LocatedFileStatus& item) {
      CHECK(item.status.path.starts_with(prefix) && listed.insert(item.status.path.substr(prefix.size())).second);
      CHECK(item.blocks.count == (item.status.length ? 1u : 0u));
      if (item.blocks.count) CHECK(item.blocks.At(0)->length == item.status.length);
      return Status{};
    }));
    CHECK(expected == listed);
    if (!expected.empty()) {
      const auto& name = *expected.begin();
      std::string native, data;
      OK(clients_[0].ReadFile(dir_, name, native));
      hdfs::InputStream stream;
      OK(hadoop.Open(prefix + name, stream));
      uint64_t visible;
      OK(stream.GetVisibleLength(visible));
      CHECK(visible == native.size());
      OK(stream.ReadFully(0, native.size(), data));
      CHECK(data == native);
      uint64_t remaining;
      OK(stream.Available(remaining));
      CHECK(remaining == native.size());
      if (remaining > 1) {
        const ReadRange parts[]{{remaining - 1, 1}, {0, 1}};
        std::vector<std::string> values;
        OK(stream.ReadVectored(parts, values));
        CHECK(values.size() == 2 && values[0][0] == native.back() && values[1][0] == native.front());
      }
      uint64_t skipped;
      OK(stream.Skip(INT64_MAX, skipped));
      CHECK(skipped == remaining);
      OK(stream.Close());
    }
    for (unsigned i = 0; i < 2; ++i) {
      Stats s;
      OK(clients_[1].GetStats(i, s));
      CHECK(s.appends == s.syncs);
      std::printf(
          "{\"phase\":\"stats\",\"shard\":%u,\"files\":%zu,\"pages\":%lu,\"segments\":%lu,\"collections\":%lu,"
          "\"tail\":%lu,\"live\":%lu,\"storage\":%lu,\"replay\":%lu,\"checkpoint\":%lu,\"copied_bytes\":%lu,\"recovery_"
          "reads\":%lu,\"data_gc_read_bytes\":%lu,\"data_gc_bytes\":%lu,\"reclaimed_bytes\":%lu,\"content_"
          "ranges\":%lu}\n",
          i, listed.size(), s.pages, s.segments, s.collections, s.tail_bytes, s.live_bytes, s.storage_bytes,
          s.replay_bytes, s.checkpoint_bytes, s.copied_bytes, s.recovery_page_bytes, s.data_gc_read_bytes,
          s.data_gc_bytes, s.reclaimed_bytes, s.content_ranges);
    }
  }
  void Report(const char* phase) {
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start_).count();
    auto a = writes_[0].load(), b = writes_[1].load();
    std::printf(
        "{\"phase\":\"%s\",\"ms\":%lld,\"reads0\":%lu,\"reads1\":%lu,\"confirmed\":%lu,\"writes0\":%lu,\"writes1\":%lu,"
        "\"read_errors\":%lu,\"walks\":%lu,\"resumed\":%lu,\"unknown\":%lu,\"unknown_resolved\":%lu,\"reconciled_"
        "before\":%lu,"
        "\"reconciled_after\":%lu,\"batch_calls\":%lu,\"batch_reconciled\":%lu,\"create_batches\":%lu,"
        "\"overwrite_batches\":%lu,\"rename_batches\":%lu,\"unlink_batches\":%lu,\"ingest_batches\":%lu,\"hdfs_"
        "checks\":%lu,\"trees\":%lu,\"tree_retries\":%lu}\n",
        phase, static_cast<long long>(ms), reads_[0].load(), reads_[1].load(), a + b, a, b, unavailable_.load(),
        walks_.load(), resumed_.load(), unknown_.load(), resolved_.load(), before_.load(), after_.load(),
        batch_calls_.load(), batch_reconciled_.load(), creates_.load(), overwrites_.load(), renames_.load(),
        removes_.load(), ingests_.load(), hdfs_checks_.load(), trees_.load(), tree_retries_.load());
    std::fflush(stdout);
  }
  unsigned seed_;                                 // First per-worker random seed.
  unsigned rate_;                                 // Probability of attempting a mutation per thousand operations.
  bool batches_;                                  // Include batch operations and a concurrent directory walk.
  Client clients_[2];                             // Connections survive repeated owner replacement.
  std::optional<hdfs::OutputStream> writers_[2];  // Live across owner faults, absent on cold verification.
  DirectoryHandle dir_;                           // Shared striped directory under test.
  Slot slots_[kFiles];                            // Disjoint mutable references per worker.
  Clock::time_point start_ = Clock::now();        // Start of concurrent traffic.
  Clock::time_point deadline_;                    // End of concurrent traffic.
  std::atomic<uint64_t> reads_[2]{};              // Successful read checks per shard, including expected misses.
  std::atomic<uint64_t> trees_ = 0;             // Populated multi-page trees removed and checked from the other client.
  std::atomic<uint64_t> tree_retries_ = 0;      // Reconciliations that needed another pass after faults.
  std::atomic<uint64_t> hdfs_checks_ = 0;       // HDFS attributes and misses checked against the owning worker.
  std::atomic<uint64_t> walks_ = 0;             // Full validated walks during concurrent mutations.
  std::atomic<uint64_t> resumed_ = 0;           // Listings resumed successfully after a transient failure.
  std::atomic<uint64_t> batch_calls_ = 0;       // Attempted same-shard batch RPCs.
  std::atomic<uint64_t> batch_reconciled_ = 0;  // Failed batches checked against the reference.
  std::atomic<uint64_t> writes_[2]{};           // Confirmed items for each shard.
  std::atomic<uint64_t> ingests_ = 0;           // Confirmed IngestFiles calls.
  std::atomic<uint64_t> creates_ = 0;           // Fully acknowledged CreateFiles calls.
  std::atomic<uint64_t> overwrites_ = 0;        // Fully acknowledged WriteFiles calls.
  std::atomic<uint64_t> renames_ = 0;           // Fully acknowledged RenameMany calls.
  std::atomic<uint64_t> removes_ = 0;           // Fully acknowledged UnlinkMany calls.
  std::atomic<uint64_t> unavailable_ = 0;       // Transient read failures during injected outages.
  std::atomic<uint64_t> unknown_ = 0;           // Mutation responses reported as outcome unknown.
  std::atomic<uint64_t> resolved_ = 0;          // Ambiguous RPCs reconciled in full, counted once per call.
  std::atomic<uint64_t> before_ = 0;            // Unconfirmed operations resolved to their old state.
  std::atomic<uint64_t> after_ = 0;             // Unconfirmed operations resolved to their new state.
};
}  // namespace neofs::test

int main(int argc, char** argv) {
  if (argc == 8 && std::string_view(argv[7]) == "--limited") {
    OK(neofs::sdk::SetProcessLimits({2, 1024ull << 20}));
    --argc;
  }
  if (argc != 6 && argc != 7) return 2;
  neofs::test::Soak test(argv[1], std::stoul(argv[4]), std::stoul(argv[3]),
                         argc == 7 && std::string_view(argv[6]) == "mixed");
  test.Run(std::stoul(argv[2]), argv[5]);
}
