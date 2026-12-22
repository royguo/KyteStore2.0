#include <algorithm>
#include <filesystem>
#include <sstream>

#include "kyte_tree/disk_loop.h"
#include "kyte_tree/workload.h"
#include "workload.h"

namespace neofs::bench {
namespace kt = kytestore::tree;
namespace model = kt::bench;

static uint64_t TimeUs(Clock::time_point begin) {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count();
}

// Use the exact frames accepted by the NM, never a second PRNG. This is
// an offline alternative extent index, isolated from the live NM journal.
void Stream::ReplayTree(std::vector<std::string>& rows) const {
  auto client = node_.Client();
  if (!client) {
    auto local = std::make_shared<kytestore::Sdk>();
    kytestore::SdkOptions opts{"127.0.0.1:1"};
    options_.resources.ConfigureBlob(opts);
    Check(local->Initialize(opts), "tree runtime");
    client = std::move(local);
  }
  kytestore::BlobSdkRuntime runtime;
  Check(client->GetRuntime(runtime), "get tree runtime");
  model::Settings params;
  params.ops = options_.operations;
  params.file_mib = options_.file_mib;
  params.workload = options_.workload;
  Require(initial_.high == writes_.high && initial_.low != writes_.low, "invalid replay streams");
  for (bool remote : {false, true}) {
    const std::string backend = remote ? "blob" : "local";
    if (options_.tree != "both" && options_.tree != backend) continue;
    struct Scratch {
      std::string path;  // Only set for a fresh directory created by this process.
      ~Scratch() {
        std::error_code ec;
        if (!path.empty()) std::filesystem::remove_all(path, ec);
      }
    } temp;
    if (!remote) {
      auto path = options_.directory + "/nm-tree-XXXXXX";
      Require(mkdtemp(path.data()), "create tree scratch directory");
      temp.path = std::move(path);
    }
    model::DiskLoop disk;
    auto trial = [&]() -> Status {
      std::unique_ptr<kt::Tree> tree;
      auto open = [&] {
        std::shared_ptr<kt::Storage> store;
        if (remote)
          Check(kt::OpenBlobStorage(client, options_.config.options.namespace_id, "nm-bench", options_.blob, store),
                "acquire tree");
        else
          Check(kt::OpenLocalStorage(temp.path, disk.Dispatcher(), store), "open tree directory");
        Check(kt::Tree::Open(runtime, std::move(store), options_.index, tree), "mount tree");
      };
      auto close = [&] {
        Check(tree->Close(), "close tree");
        tree.reset();
      };
      open();
      Require(!tree->Stats().lsn, "benchmark tree already populated");
      model::File file(params, {handle_.inode, initial_.high, initial_.low, writes_.low});
      file.Seed(*tree);
      const auto before = tree->Stats();
      std::vector<uint64_t> times;
      times.reserve(frames_.size());
      uint64_t prefix = 0;
      const auto begin = Clock::now();
      for (const auto& frame : frames_) {
        const auto started = Clock::now();
        Request req{};
        Batch batch;
        uint16_t shard;
        Require(RequestShard(frame, Count(), shard) && shard == shard_ && DecodePeerRequest(frame, req) &&
                    req.op == Op::PublishData && req.limit == kDeferred &&
                    batch.Decode(req.Bytes(), options_.config.capacity, shard) && batch.id == writes_ &&
                    batch.begin == prefix && batch.End() == batch.published_end,
                "invalid publication prefix");
        model::File::Updates updates;
        updates.reserve(batch.blocks.size());
        for (auto& b : batch.blocks) {
          Require(b.inode == handle_.inode && b.length == kMaxFileBytes && b.index < options_.Blocks() &&
                      (b.grant | kSingleWriterToken) == handle_.token,
                  "invalid replay descriptor");
          updates.emplace_back(b.index, prefix / Batch::kStride + updates.size());
        }
        file.Install(*tree, prefix / Batch::kStride, std::move(updates));
        prefix = batch.End();
        times.push_back(TimeUs(started));
      }
      const auto foreground = TimeUs(begin);
      const auto drain = Clock::now();
      Check(tree->Checkpoint(), "final tree checkpoint");
      const auto elapsed = std::max<uint64_t>(1, TimeUs(begin));
      const auto checkpoint = TimeUs(drain);
      const auto after = tree->Stats();
      Require(prefix == options_.operations * Batch::kStride && after.lsn - before.lsn == frames_.size() &&
                  std::equal(latest_.begin(), latest_.end(), file.expected.begin(), file.expected.end()),
              "replay diverged from NM input");
      file.Verify(tree->Read());
      close();
      uint64_t reopen = 0;
      if (options_.restart) {
        auto t = Clock::now();
        open();
        reopen = TimeUs(t);
        Require(tree->Stats().lsn == after.lsn, "tree sequence lost on remount");
        file.Verify(tree->Read());
        close();
      }
      std::sort(times.begin(), times.end());
      auto p = [&](size_t percent) { return times[(times.size() * percent - 1) / 100]; };
      std::ostringstream out;
      out << "{\"phase\":\"tree\",\"engine\":\"kyte-tree\",\"backend\":\"" << backend << "\",\"workload\":\""
          << params.workload << "\",\"operations\":" << params.ops << ",\"requests\":" << times.size()
          << ",\"batch_blocks\":" << options_.batch << ",\"seed\":" << options_.seed
          << ",\"file_mib\":" << params.file_mib << ",\"replicas\":" << (remote ? options_.blob.replicas : 0)
          << ",\"page_budget_bytes\":" << options_.index.memory_bytes << ",\"page_size\":" << options_.index.page_bytes
          << ",\"checkpoint_bytes\":" << options_.index.checkpoint_bytes << ",\"elapsed_us\":" << elapsed
          << ",\"foreground_us\":" << foreground << ",\"ops_per_s\":" << (params.ops * 1000000ull / elapsed)
          << ",\"batch_p50_us\":" << p(50) << ",\"batch_p95_us\":" << p(95) << ",\"batch_p99_us\":" << p(99)
          << ",\"final_checkpoint_us\":" << checkpoint
          << ",\"wal_commit_us\":" << after.wal_commit_us - before.wal_commit_us
          << ",\"publish_us\":" << after.publish_us - before.publish_us
          << ",\"wal_bytes\":" << after.wal_bytes - before.wal_bytes
          << ",\"wal_suffix_bytes\":" << after.wal_suffix_bytes - before.wal_suffix_bytes
          << ",\"page_bytes\":" << after.page_bytes - before.page_bytes
          << ",\"manifest_bytes\":" << after.manifest_bytes - before.manifest_bytes << ",\"pages\":" << after.pages
          << ",\"checkpoints\":" << after.checkpoints - before.checkpoints
          << ",\"read_batches\":" << after.read_batches - before.read_batches
          << ",\"cache_bytes\":" << after.cache_bytes << ",\"dirty_bytes\":" << after.dirty_bytes
          << ",\"verified\":" << latest_.size() << ",\"remount_us\":" << reopen
          << ",\"verified_after_restart\":" << (options_.restart ? latest_.size() : 0) << "}";
      rows.push_back(out.str());
      return {};
    };
    Check(disk.Run(runtime, trial), "tree replay " + backend);
  }
}
}  // namespace neofs::bench
