#include "common/settings.h"

#include <yaml.h>

#include <cerrno>
#include <cstdio>
#include <memory>

namespace kyte::config {
using kytestore::client::Code;

static std::string_view Scalar(const yaml_node_t* node) {
  return {reinterpret_cast<const char*>(node->data.scalar.value), node->data.scalar.length};
}

Settings::Result Settings::ReadYaml(std::string_view path, Values& values, bool optional) {
  if (path.empty() || path.find('\0') != path.npos) return {Code::kInvalidArgument, "invalid YAML configuration path"};
  const std::string filename(path);
  std::unique_ptr<FILE, decltype(&std::fclose)> stream(std::fopen(filename.c_str(), "rb"), std::fclose);
  if (!stream) {
    if (errno == ENOENT && optional) {
      values.clear();
      return {};
    }
    return {errno == ENOENT ? Code::kNotFound : Code::kIoError, "cannot open configuration: " + filename};
  }
  constexpr size_t kMaxBytes = 256 * 1024;
  std::string bytes;
  char block[4096];
  while (const size_t count = std::fread(block, 1, sizeof(block), stream.get())) {
    if (count > kMaxBytes - bytes.size()) return {Code::kInvalidArgument, "configuration exceeds 256 KiB: " + filename};
    bytes.append(block, count);
  }
  if (std::ferror(stream.get())) return {Code::kIoError, "cannot read configuration: " + filename};
  yaml_parser_t parser;
  if (!yaml_parser_initialize(&parser)) return {Code::kOutOfMemory, {}};
  std::unique_ptr<yaml_parser_t, decltype(&yaml_parser_delete)> cleanup(&parser, yaml_parser_delete);
  yaml_parser_set_input_string(&parser, reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size());
  yaml_document_t doc;
  auto syntax = [&](std::string_view message, size_t line) -> Result {
    return {Code::kInvalidArgument, filename + ":" + std::to_string(line + 1) + ": " + std::string(message)};
  };
  auto load_error = [&]() -> Result {
    if (parser.error == YAML_MEMORY_ERROR) return {Code::kOutOfMemory, {}};
    return syntax("invalid YAML", parser.problem_mark.line);
  };
  if (!yaml_parser_load(&parser, &doc)) return load_error();
  std::unique_ptr<yaml_document_t, decltype(&yaml_document_delete)> document(&doc, yaml_document_delete);
  auto* root = yaml_document_get_root_node(&doc);
  if (!root || root->type != YAML_MAPPING_NODE) return syntax("expected a mapping of options", 0);
  Values parsed;
  for (auto p = root->data.mapping.pairs.start; p != root->data.mapping.pairs.top; ++p) {
    auto* key = yaml_document_get_node(&doc, p->key);
    auto* node = yaml_document_get_node(&doc, p->value);
    if (key->type != YAML_SCALAR_NODE || Scalar(key).empty() ||
        Scalar(key).find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") != std::string_view::npos)
      return syntax("expected a lower-case option name", key->start_mark.line);
    auto [it, added] = parsed.try_emplace(std::string(Scalar(key)));
    if (!added) return syntax("duplicate option " + it->first, key->start_mark.line);
    auto& text = it->second;
    if (node->type == YAML_SCALAR_NODE) {
      text = Scalar(node);
    } else if (node->type == YAML_SEQUENCE_NODE && it->first == "coordinator-endpoints") {
      for (auto item = node->data.sequence.items.start; item != node->data.sequence.items.top; ++item) {
        auto* endpoint = yaml_document_get_node(&doc, *item);
        if (endpoint->type != YAML_SCALAR_NODE || Scalar(endpoint).empty() || Scalar(endpoint).find(',') != text.npos)
          return syntax("expected one host:port per seed", endpoint->start_mark.line);
        if (!text.empty()) text += ',';
        text += Scalar(endpoint);
      }
      if (text.empty()) return syntax("empty Coordinator seed list", node->start_mark.line);
    } else {
      return syntax("expected a scalar value for " + it->first, node->start_mark.line);
    }
    if (text.find('\0') != text.npos) return syntax("NUL in option " + it->first, node->start_mark.line);
  }
  yaml_document_t next;
  if (!yaml_parser_load(&parser, &next)) return load_error();
  std::unique_ptr<yaml_document_t, decltype(&yaml_document_delete)> trailing(&next, yaml_document_delete);
  if (yaml_document_get_root_node(&next)) return syntax("expected a single YAML document", next.start_mark.line);
  values = std::move(parsed);
  return {};
}

Settings::Result Settings::ReadServerFile(std::string_view role, std::span<const std::string_view> args, Values& values,
                                          std::vector<std::string_view>& remaining) {
  std::optional<std::string_view> path;
  for (size_t i = 0; i < args.size(); ++i) {
    const auto arg = args[i];
    if (arg != "--config" && !arg.starts_with("--config=")) {
      remaining.push_back(arg);
      continue;
    }
    if (path) return {Code::kInvalidArgument, "duplicate --config"};
    if (arg == "--config" && (i + 1 == args.size() || args[i + 1].starts_with("--")))
      return {Code::kInvalidArgument, "missing --config path"};
    path = arg == "--config" ? args[++i] : arg.substr(9);
  }
  if (path) return ReadYaml(*path, values);
  return ReadYaml("/etc/kytestore/" + std::string(role) + ".yml", values, true);
}
}  // namespace kyte::config
