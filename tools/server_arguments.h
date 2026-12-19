#pragma once

#include "common/settings.h"
#include "kytestore/config/registry.h"

namespace kytestore::tools {
// Shared startup boundary for the two control-plane executables. Each service validates its own option names.
struct ServerArguments {
  config::Action mode = config::Action::Run;  // Local diagnostic action, never starts the service.
  std::string_view command = "serve";         // Default operation when a configuration file supplies startup options.
  std::string_view action;                    // Requested schema action for the schema subcommand.
  kyte::config::Settings settings;            // Separate file and command-line values for environment precedence.

  kyte::config::Settings::Result Parse(std::string_view role, int argc, char** argv) {
    using client::Code;
    std::vector<std::string_view> args, rest;
    for (int i = 1; i < argc; ++i) args.emplace_back(argv[i]);
    if (!config::Actions(args, mode)) return {Code::kInvalidArgument, "multiple diagnostic actions"};
    if (mode == config::Action::Help || mode == config::Action::Generate) return {};
    auto status = kyte::config::Settings::ReadServerFile(role, args, settings.file, rest);
    if (!status.ok()) return status;
    size_t i = 0;
    if (!rest.empty() && !rest[0].starts_with("--")) command = rest[i++];
    if (command == "schema" && i < rest.size()) action = rest[i++];
    if (command == "schema" && action != "apply" && action != "check")
      return {Code::kInvalidArgument, "expected schema apply or schema check"};
    for (; i < rest.size(); ++i) {
      const auto flag = rest[i];
      const auto split = flag.find('=');
      if (!flag.starts_with("--") || flag.size() == 2 || split == 2)
        return {Code::kInvalidArgument, "expected --name=value"};
      if (split == flag.npos && (i + 1 == rest.size() || rest[i + 1].starts_with("--")))
        return {Code::kInvalidArgument, "missing value for " + std::string(flag)};
      const auto key = std::string(flag.substr(2, split == flag.npos ? split : split - 2));
      const auto value = split == flag.npos ? rest[++i] : flag.substr(split + 1);
      if (!settings.flags.emplace(key, value).second) return {Code::kInvalidArgument, "duplicate option: " + key};
    }
    return {};
  }

  bool Documenting() const { return mode == config::Action::Help || mode == config::Action::Generate; }
};
}  // namespace kytestore::tools
