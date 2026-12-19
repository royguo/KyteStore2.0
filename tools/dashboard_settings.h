#pragma once
#include "common/dashboard.h"
#include "common/log.h"
#include "kytestore/config/registry.h"

namespace kytestore::tools {
inline void RegisterDashboard(config::Registry& r, kyte::dashboard::Options& d) {
  using Options = kyte::dashboard::Options;
  auto add = [&](std::string_view name, const char* help, config::Registry::Reader get) -> config::Registry::Field& {
    return r.Custom(std::string(name), "dashboard", help, std::move(get), [&d, name](std::string_view text) {
      return d.Assign(name, text) ? "" : "invalid dashboard option";
    });
  };
  add(Options::kAddress, "Management interface", [&d] { return d.address; });
  add(Options::kPort, "Enable the dashboard, zero binds an available port",
      [&d] { return d.port ? std::to_string(*d.port) : "disabled"; })
      .Type("integer")
      .Range(0, 65535);
  add(Options::kLog, "Log file visible to operators",
      [&d] { return d.log_file.empty() ? std::string("auto") : d.log_file; });
}

inline config::Snapshot Startup(const config::Registry& registry, uint16_t bound) {
  auto rows = registry.Rows();
  rows.emplace_back("rpc-bound-port", std::to_string(bound), "runtime");
  for (const auto& row : rows) {
    const auto line = config::Text({row});
    LOG(INFO, "%.*s", int(line.size() - 1), line.c_str());
  }
  return rows;
}
}  // namespace kytestore::tools
