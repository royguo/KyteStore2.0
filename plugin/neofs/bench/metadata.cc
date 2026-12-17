#include "budget.h"
#include "workload.h"

namespace neofs::sdk::bench {
// Reproduce the private-directory and neighbor access pattern of a file-only metadata run.
// The callers are SDK threads in one process. There are no MPI or POSIX timings here.
void Workload::WorkerDirectories(uint32_t round, uint32_t stride) {
  round_ = round;
  stride_ = stride;
  std::vector<Entry> roots(threads_);
  std::vector<DirectoryHandle> directories(threads_);
  auto& setup = *clients_.front();
  for (unsigned t = 0; t < threads_; ++t) {
    // Balance directories explicitly so an uneven sample of root names cannot bias a shard comparison.
    auto prefix = "worker-" + std::to_string(round) + "-" + std::to_string(t) + "-";
    for (unsigned suffix = 0;; suffix++) {
      auto name = prefix + std::to_string(suffix);
      uint16_t shard = 0;
      Verify(setup.ShardFor("/", name, shard), "worker placement");
      if (shard != t % options_.shard_count) continue;
      Verify(setup.Mkdir("/", name, roots[t]), "worker Mkdir");
      Verify(setup.OpenDir("/" + name, directories[t]), "open worker directory");
      break;
    }
  }
  auto index = [&](size_t i, unsigned phase) {
    const auto rank = i % threads_;
    return i - rank + (rank + stride * phase) % threads_;
  };
  // On a failed mutation take a read-only observation for diagnosis. The timed run still fails.
  auto observe = [&](const Status& s, size_t i, const char* phase) {
    if (s.ok()) return;
    auto dir = directories[i % threads_];
    Entry observed;
    auto read = setup.Stat(dir, names_[i], observed);
    std::fprintf(stderr, "worker failure phase=%s round=%u index=%zu shard=%u status=%d cause=%d lookup=%d inode=%lu\n",
                 phase, round_, i, static_cast<unsigned>(i % threads_ % options_.shard_count), s.code, s.cause_code,
                 read.code, observed.inode);
    Verify(s, phase);
  };
  Phase("create", count_, [&](Client& client, size_t i) {
    Entry entry;
    observe(client.CreateFile(directories[i % threads_], names_[i], entry, value_), i, "worker CreateFile");
    Require(!entry.directory && entry.size == value_.size(), "worker create result");
    ids_[i] = entry.inode;
  });
  Require(std::unordered_set<Inode>(ids_.begin(), ids_.end()).size() == count_, "distinct worker identities");
  Phase("lookup", count_, [&](Client& client, size_t i) {
    Entry entry;
    i = index(i, 1);
    Verify(client.Stat(directories[i % threads_], names_[i], entry), "worker Stat");
    Require(entry.inode == ids_[i] && !entry.directory && entry.size == value_.size(), "worker lookup identity");
  });
  Phase("read", count_, [&](Client& client, size_t i) {
    i = index(i, 2);
    std::string data;
    Verify(client.ReadFile(directories[i % threads_], names_[i], data), "worker ReadFile");
    Require(data == value_, "worker contents");
  });
  Phase("unlink", count_, [&](Client& client, size_t i) {
    i = index(i, 3);
    observe(client.Unlink(directories[i % threads_], names_[i]), i, "worker Unlink");
  });
  for (const auto& e : roots) Verify(setup.Rmdir("/", e.name), "empty worker directory");
}
void Workload::Round(uint32_t round) {
  round_ = round;
  auto name = "set-" + std::to_string(round);
  auto& sdk = *clients_.front();
  Entry root;
  bool striped = options_.shard_count > 1;
  Verify(sdk.Mkdir("/", name, root, striped ? DirectoryLayout::kStriped : DirectoryLayout::kLocal), "Mkdir");
  DirectoryHandle dir;
  Verify(sdk.OpenDir("/" + name, dir), "open dataset");
  std::vector<std::string> renamed;
  for (const auto& component : names_) renamed.push_back(Target(dir, component));
  auto groups = count_ / batch_;
  const auto* rename_width = std::getenv("NEOFS_BENCH_RENAME_MANY");
  const auto rename_batch = rename_width ? Number(rename_width, 1, kMaxRenameBatch) : 0;
  Require(!rename_batch || count_ % rename_batch == 0, "rename batch size");
  const auto rename_groups = rename_batch ? count_ / rename_batch : 0;
  std::vector<std::vector<RenameInput>> moves(rename_groups);
  if (rename_batch)
    for (size_t i = 0; i < count_; ++i) moves[i / rename_batch].push_back({names_[i], renamed[i]});
  std::vector<std::vector<FileInput>> initial(groups), updated(groups);
  std::vector<std::vector<std::string>> names(groups), missing(groups), final_names(groups);
  if (batch_ > 1)
    for (size_t i = 0; i < count_; i++) {
      auto g = i / batch_;
      initial[g].push_back({names_[i], value_});
      updated[g].push_back({names_[i], replacement_});
      names[g].push_back(names_[i]);
      missing[g].push_back("missing-" + names_[i]);
      final_names[g].push_back(renamed[i]);
    }
  Phase(
      "create", groups,
      [&](Client& client, size_t i) {
        if (batch_ > 1) {
          std::vector<BatchResult> out;
          Verify(client.CreateFiles(dir, initial[i], out), "CreateFiles");
          Require(out.size() == batch_, "create count");
          for (size_t j = 0; j < batch_; j++) {
            Verify(out[j].status, "create result");
            Require(out[j].entry.name == names[i][j] && out[j].entry.size == value_.size(), "create attributes");
            ids_[i * batch_ + j] = out[j].entry.inode;
          }
          return;
        }
        Entry e;
        Verify(client.CreateFile(dir, names_[i], e, value_), "CreateFile");
        Require(!e.directory && e.size == value_.size(), "created attributes");
        ids_[i] = e.inode;
      },
      batch_);
  std::unordered_set<Inode> original(ids_.begin(), ids_.end());
  Require(original.size() == count_, "unique identifiers");
  Phase(
      "lookup", groups * passes_,
      [&](Client& client, size_t i) {
        if (batch_ > 1) {
          i %= groups;
          std::vector<BatchResult> out;
          Verify(client.StatMany(dir, names[i], out), "StatMany");
          Require(out.size() == batch_, "lookup count");
          for (size_t j = 0; j < batch_; j++) {
            Verify(out[j].status, "lookup result");
            Require(out[j].entry.inode == ids_[i * batch_ + j], "lookup result identity");
          }
          return;
        }
        Entry e;
        Verify(client.Stat(dir, names_[i], e), "Stat");
        Require(e.inode == ids_[i] && e.size == value_.size(), "lookup identity");
      },
      batch_);
  Phase(
      "miss", groups * passes_,
      [&](Client& client, size_t i) {
        if (batch_ > 1) {
          std::vector<BatchResult> out;
          Verify(client.StatMany(dir, missing[i % groups], out), "StatMany missing");
          Require(out.size() == batch_, "miss count");
          for (auto& r : out) Require(r.status.code == KYTESTORE_NOT_FOUND, "miss result", r.status.code);
          return;
        }
        Entry e;
        auto s = client.Stat(dir, "missing-" + names_[i], e);
        Require(s.code == KYTESTORE_NOT_FOUND, "Stat missing", s.code);
      },
      batch_);
  Phase(
      "read", groups * passes_,
      [&](Client& client, size_t i) {
        if (batch_ > 1) {
          std::vector<BatchResult> out;
          i %= groups;
          Verify(client.PRead(dir, names[i], out), "PRead.files");
          Require(out.size() == batch_, "read count");
          for (size_t j = 0; j < batch_; ++j) {
            Verify(out[j].status, "read result");
            Require(out[j].entry.inode == ids_[i * batch_ + j] && out[j].data == value_, "read contents");
          }
          return;
        }
        std::string data;
        Verify(client.ReadFile(dir, names_[i], data), "ReadFile");
        Require(data == value_, "read contents");
      },
      batch_);
  if (auto* width = std::getenv("NEOFS_BENCH_READ_BATCH")) {
    auto large = Number(width, 2, kMaxReadBatch);
    const auto packing = std::getenv("NEOFS_BENCH_READ_HASH") ? ReadOrder::kDirectoryHash : ReadOrder::kInput;
    Require(count_ % large == 0 && count_ / large >= threads_, "shuffle window");
    std::vector<size_t> order(count_);
    std::iota(order.begin(), order.end(), 0);
    std::mt19937 rng(724 + round);
    std::shuffle(order.begin(), order.end(), rng);
    // Reuse the same permutation. Alternate which width sees it first each round.
    auto compare = [&](unsigned width) {
      std::vector<std::vector<std::string>> windows(count_ / width);
      for (size_t i = 0; i < order.size(); ++i) windows[i / width].push_back(names_[order[i]]);
      for (bool data : {false, true}) {
        Phase(
            data ? "random_read" : "random_lookup", windows.size() * passes_,
            [&](Client& client, size_t i) {
              i %= windows.size();
              std::vector<BatchResult> out;
              auto status =
                  data ? client.PRead(dir, windows[i], out, packing) : client.StatMany(dir, windows[i], out, packing);
              Verify(status, "random batch");
              Require(out.size() == width, "random result count");
              for (size_t j = 0; j < width; ++j) {
                Verify(out[j].status, "random item");
                const auto index = order[i * width + j];
                Require(out[j].entry.inode == ids_[index] && out[j].entry.name == names_[index] &&
                            (data ? out[j].data == value_ : out[j].data.empty()),
                        "random identity and contents");
              }
            },
            width);
      }
    };
    compare(round % 2 ? large : batch_);
    compare(round % 2 ? batch_ : large);
  }
  // Report completed walks per second and returned entries separately. Every walk checks identities and duplicates.
  Phase(
      "list", passes_ * threads_,
      [&](Client& client, size_t) {
        Listing batch;
        std::unordered_set<Inode> seen;
        do {
          Verify(client.ListFiles(dir, batch.next, 128, batch), "ListFiles");
          for (auto& e : batch.entries)
            Require(original.contains(e.inode) && seen.insert(e.inode).second, "list identity");
        } while (!batch.next.empty());
        Require(seen.size() == count_, "complete listing");
      },
      count_);
  Phase(
      "overwrite", groups,
      [&](Client& client, size_t i) {
        if (batch_ > 1) {
          std::vector<BatchResult> out;
          Verify(client.WriteFiles(dir, updated[i], out), "WriteFiles");
          Require(out.size() == batch_, "overwrite count");
          for (auto& r : out) Verify(r.status, "overwrite result");
          return;
        }
        Verify(client.WriteFile(dir, names_[i], replacement_), "WriteFile");
      },
      batch_);
  if (rename_batch) {
    Phase(
        "rename_many", rename_groups,
        [&](Client& client, size_t i) {
          std::vector<BatchResult> out;
          Verify(client.RenameMany(dir, dir, moves[i], out), "RenameMany");
          Require(out.size() == rename_batch, "rename count");
          for (auto& r : out) Verify(r.status, "rename result");
        },
        rename_batch, std::min(threads_, rename_groups));
  } else {
    Phase("rename", count_,
          [&](Client& client, size_t i) { Verify(client.Rename(dir, names_[i], dir, renamed[i]), "Rename"); });
  }
  Phase("verify", count_, [&](Client& client, size_t i) {
    std::string data;
    Verify(client.ReadFile(dir, renamed[i], data), "ReadFile renamed");
    Require(data == replacement_, "verify updated contents");
  });
  Phase(
      "unlink", groups,
      [&](Client& client, size_t i) {
        if (batch_ > 1) {
          std::vector<BatchResult> out;
          Verify(client.UnlinkMany(dir, final_names[i], out), "UnlinkMany");
          Require(out.size() == batch_, "unlink count");
          for (auto& r : out) Verify(r.status, "unlink result");
          return;
        }
        Verify(client.Unlink(dir, renamed[i]), "Unlink");
      },
      batch_);
  if (!striped)
    Verify(sdk.Rmdir("/", name), "Rmdir");
  else {
    Listing empty;
    Verify(sdk.ListFiles(dir, "", 1, empty), "empty striped directory");
    Require(empty.entries.empty() && empty.next.empty(), "no residual names");
  }
}

}  // namespace neofs::sdk::bench

int main(int argc, char** argv) {
  if (argc < 9 || argc > 12) {
    std::fprintf(stderr,
                 "Usage: neofs_bench COORDINATOR SHARDS THREADS CLIENTS FILES BYTES PASSES ROUNDS [BATCH [PARALLELISM "
                 "[NEIGHBOR_STRIDE]]]\n");
    return 2;
  }
  using neofs::sdk::bench::Number;
  neofs::sdk::Options options;
  neofs::sdk::bench::ConfigureClient(options);
  options.coordinator_endpoints = argv[1];
  options.shard_count = Number(argv[2], 1, 64);
  auto threads = Number(argv[3], 1, argc == 12 ? 256 : 64);
  auto clients = Number(argv[4], 1, threads);
  auto count = Number(argv[5], threads, 1000000);
  auto bytes = Number(argv[6], 0, neofs::sdk::kMaxFileBytes);
  auto passes = Number(argv[7], 1, 100);
  auto rounds = Number(argv[8], 1, 100000);
  if (argc >= 11) options.batch_parallelism = Number(argv[10], 1, 16);
  if (auto* limit = std::getenv("NEOFS_BENCH_READ_RPC_ITEMS"))
    options.max_reads_per_rpc = Number(limit, 1, neofs::sdk::kMaxReadRpcItems);
  if (auto* limit = std::getenv("NEOFS_BENCH_LOOKUP_RPC_ITEMS"))
    options.max_lookups_per_rpc = Number(limit, 1, neofs::sdk::kMaxLookupRpcItems);
  auto batch = argc >= 10 ? Number(argv[9], 1, neofs::sdk::kMaxBatch) : 1;
  if (count % batch || count / batch < threads) return 2;
  bool api = std::getenv("NEOFS_BENCH_ALL_APIS") != nullptr;
  if (api && (!bytes || count > 65536 || argc == 12)) return 2;
  neofs::sdk::bench::Workload load(options, threads, clients, count, bytes, passes, batch, api);
  uint32_t stride = argc == 12 ? Number(argv[11], 1, threads - 1) : 0;
  if (stride && (count % threads || batch != 1 || passes != 1 || options.shard_count > threads)) return 2;
  for (uint32_t r = 0; r < rounds; r++) {
    if (api)
      load.ApiRound(r);
    else if (stride)
      load.WorkerDirectories(r, stride);
    else
      load.Round(r);
  }
}
