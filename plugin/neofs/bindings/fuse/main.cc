#include <cstdio>
#include <cstdlib>
#include <filesystem>

#include "mount.h"
#include "registration.h"

namespace neofs::mount {
namespace cfg = kytestore::config;

static int Main(std::vector<std::string_view> args) {
  Options options;
  Resources plan{};
  cfg::Registry registry;
  registration::Common(registry, options, plan);
  registry.At("namespace").Alias("namespace-id");
  bool allow_other = false;
  registry.Bind("allow-other", allow_other, "filesystem",
                "Allow local users past the mount-owner check. Linux enforces numeric UID, GID and mode bits.");
  registry.Bind("cache-extents", options.cache_extents, "reads",
                "Reuse validated SDK extent maps between reads. Disable to ask the owner on every SDK read.");
  uint32_t metadata_ms = LookupCache::kDefaultMs;
  registry
      .Bind("metadata-ttl-ms", metadata_ms, "filesystem",
            "Maximum lifetime of positive file lookups and attributes on private writable mounts. Zero disables.")
      .Range(0, LookupCache::kDefaultMs)
      .Unit("ms");
  bool profile_dispatch = false;
  registry.Bind("profile-dispatch", profile_dispatch, "diagnostics",
                "Measure FUSE dispatch, metadata jobs and async reads. Print cumulative timings at unmount.");
  uint32_t trace_requests = 0;
  registry
      .Bind("trace-requests", trace_requests, "diagnostics",
            "Capture up to N FUSE read-path requests and capacity waits in memory. Implies profiling. Zero disables.")
      .Range(0, RequestTrace::kMaxRequests);
  bool immutable_dataset = false;
  registry.Bind("immutable-dataset", immutable_dataset, "filesystem",
                "Mount a published, unchanging dataset read-only and reuse names and attributes for 60 seconds.");
  std::string path;
  registry
      .Custom(
          "mount-target", "filesystem", "Existing empty mount directory. A leading ~/ uses HOME.", [&] { return path; },
          [&](std::string_view value) -> std::string {
            // Shells do not consistently expand a tilde after --name=.
            if (value.starts_with('~')) {
              if (value != "~" && !value.starts_with("~/")) return "use ~/ or an explicit path";
              const auto* home = std::getenv("HOME");
              if (!home || *home != '/') return "expanding ~ requires an absolute HOME";
              path = home;
              path.append(value.substr(1));
            } else {
              path = value;
            }
            return {};
          })
      .Type("path")
      .Required();
  auto mode = cfg::Action::Run;
  if (!cfg::Actions(args, mode)) return 2;
  if (mode == cfg::Action::Help || mode == cfg::Action::Generate) {
    if (mode == cfg::Action::Help)
      std::puts(
          "Usage: neofs_mount --coordinator=IP:PORT --cpus=N --memory-mib=N [--namespace=1] --mount-target=PATH\n"
          "            [--immutable-dataset=true] [--allow-other=true] [--metadata-ttl-ms=10000] "
          "[--profile-dispatch=true] [--trace-requests=N]\n"
          "Mount an existing filesystem in the foreground. Unmount with fusermount3 -u MOUNTPOINT.");
    std::fputs(cfg::Report(mode, registry.Rows()).c_str(), stdout);
    return 0;
  }

  cfg::Values flags;
  for (auto arg : args) {
    auto eq = arg.find('=');
    if (!arg.starts_with("--") || eq == arg.npos || eq + 1 == arg.size() ||
        !flags.emplace(arg.substr(2, eq - 2), arg.substr(eq + 1)).second) {
      std::fputs("Expected unique --name=value options including --mount-target=PATH. See --help.\n", stderr);
      return 2;
    }
  }
  if (auto error = registry.Resolve({}, std::move(flags)); !error.empty()) {
    std::fprintf(stderr, "neofs_mount configuration error: %s\n", error.c_str());
    return 2;
  }
  auto status = SizeResources(options, AvailableResources(), false, plan);
  if (!status.ok()) {
    std::fprintf(stderr, "neofs_mount resource error: %s\n", status.message.c_str());
    return 2;
  }
  if (mode != cfg::Action::Run) {
    std::fputs(cfg::Report(mode, registry.Rows()).c_str(), stdout);
    return 0;
  }
  std::error_code ec;
  if (!std::filesystem::is_directory(path, ec) || !std::filesystem::is_empty(path, ec)) {
    std::fprintf(stderr, "--mount-target must be an existing empty directory: %s\n", path.c_str());
    return 2;
  }
  std::fputs(cfg::Text(registry.Rows()).c_str(), stderr);
  sdk::Client client;
  status = client.Open(options);
  if (!status.ok()) {
    std::fprintf(stderr, "Cannot open NeoFS namespace %u: %s %s\n", options.namespace_id,
                 kytestore_status_label(status.code), status.message.c_str());
    return 1;
  }
  return Mount(client, immutable_dataset, allow_other, metadata_ms, profile_dispatch, trace_requests).Run(path.c_str());
}
}  // namespace neofs::mount

int main(int argc, char** argv) { return neofs::mount::Main({argv + 1, argv + argc}); }
