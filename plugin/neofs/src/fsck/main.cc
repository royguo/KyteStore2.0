#include <cstdio>

#include "format/bootstrap.h"
#include "fsck/blob_source.h"
#include "kytestore/config/registry.h"
#include "server/sizing.h"

namespace neofs::fsck {
namespace cfg = kytestore::config;
static int Print(const Report& r) {
  static constexpr const char* labels[] = {"clean", "corrupt", "incomplete", "recovery_required"};
  std::printf(R"({"result":"%s","stage":"%s","status":%d,"cause":%d,"shard":%u,"inode":%lu,"blob":%lu,"offset":%lu,)"
              R"("checked":%lu,"files":%lu,"directories":%lu,"names":%lu,"extents":%lu,"records":%lu,)"
              R"("meta_blobs":%lu,"data_blobs":%lu,"streams":%lu,"unpublished_records":%lu,"transactions":%lu,)"
              R"("retired":%lu,"counter_drift":%lu,"candidates":%lu,"first_candidate":%lu,"scratch_segments":%lu})"
              "\n",
              labels[int(r.result)], r.stage, r.status.code, r.status.cause_code, r.shard, r.inode, r.blob.low,
              r.offset, r.checked, r.files, r.directories, r.names, r.extents, r.records, r.meta_blobs, r.data_blobs,
              r.streams, r.unpublished_records, r.transactions, r.retired, r.counter_drift, r.candidates,
              r.candidate.low, r.scratch_segments);
  if (!r.status.ok())
    std::fprintf(stderr, "NeoFS fsck stage=%s shard=%u status=%d %s\n", r.stage, r.shard, r.status.code,
                 r.status.message.c_str());
  return static_cast<int>(r.result);
}

static int Run(int argc, char** argv) {
  Config c;
  cfg::Registry registry;
  uint32_t mib = 1024;
  c.options.resources.cpu_cores = 2;
  registry.Bind("coordinator", c.options.coordinator_endpoints, "network", "Coordinator seed list.").Required();
  registry.Bind("namespace", c.options.namespace_id, "filesystem", "Filesystem namespace ID.").Range(1, UINT16_MAX);
  registry.Bind("cpus", c.options.resources.cpu_cores, "resources", "Logical CPU budget.").Range(1, UINT32_MAX);
  registry.Bind("memory-mib", mib, "resources", "Memory sizing budget for offline verification.")
      .Unit("MiB")
      .Range(512, UINT32_MAX);
  std::vector<std::string_view> args(argv + 1, argv + argc);
  auto mode = cfg::Action::Run;
  if (!cfg::Actions(args, mode)) return 2;
  if (mode == cfg::Action::Help || mode == cfg::Action::Generate) {
    if (mode == cfg::Action::Help)
      std::puts(
          "Usage: neofs_fsck --coordinator=IP:PORT [--namespace=1] [--cpus=2] [--memory-mib=1024]\n"
          "Stop all NeoFS clients and NMs. Leave CO, MS and CS running. Reads published data only.");
    std::fputs(cfg::Report(mode, registry.Rows()).c_str(), stdout);
    return 0;
  }
  cfg::Values flags;
  for (auto arg : args) {
    auto eq = arg.find('=');
    if (!arg.starts_with("--") || eq == arg.npos || eq + 1 == arg.size() ||
        !flags.emplace(arg.substr(2, eq - 2), arg.substr(eq + 1)).second) {
      std::fputs("Expected unique --name=value options. See --help.\n", stderr);
      return 2;
    }
  }
  auto error = registry.Resolve({}, std::move(flags));
  if (!error.empty()) {
    std::fprintf(stderr, "NeoFS fsck configuration error: %s\n", error.c_str());
    return 2;
  }
  c.options.resources.memory_bytes = uint64_t{mib} * kMiB;
  Resources plan{};
  Report out;
  out.stage = "budget";
  out.status = SizeServer(c, {}, AvailableResources(), plan);
  if (!out.status.ok()) return Print(out);
  const auto max_inodes = plan.bytes / 4 / 128;
  registry.Observe("max-inodes", max_inodes, uint64_t{0}, "resources", "Cross-shard link census limit.")
      .Source("derived")
      .DependsOn({"memory-mib"});
  if (mode != cfg::Action::Run) {
    std::fputs(cfg::Report(mode, registry.Rows()).c_str(), stdout);
    return 0;
  }
  std::fputs(cfg::Text(registry.Rows()).c_str(), stderr);
  out.stage = "superblock";
  kytestore::SdkOptions options;
  options.coordinator_endpoints = c.options.coordinator_endpoints;
  plan.ConfigureBlob(options);
  std::unique_ptr<kytestore::Sdk> sdk;
  FilesystemInfo info;
  out.status = format::Connect(options, c.options.namespace_id, sdk, &info);
  if (out.status.ok()) out.status = format::Resolve(c, {}, info);
  if (!out.status.ok()) {
    if (out.status.code == KYTESTORE_CORRUPTION || out.status.code == KYTESTORE_CRC_FAILED)
      out.result = Result::Corrupt;
    return Print(out);
  }
  BlobSource src(*sdk, info);
  return Print(Check(src, c, max_inodes));
}
}  // namespace neofs::fsck

int main(int argc, char** argv) { return neofs::fsck::Run(argc, argv); }
