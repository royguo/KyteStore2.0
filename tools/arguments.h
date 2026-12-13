#pragma once
#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <initializer_list>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>

namespace kytestore::tools {
// Parse a single subcommand. argv owns option values until main returns.
class Arguments {
 public:
  Arguments(int argc, char** argv) {
    for (int i = 2; i < argc; ++i) {
      const std::string_view arg(argv[i]);
      const auto split = arg.find('=');
      const auto key = arg.substr(0, split);
      if (!key.starts_with("--") || (split == arg.npos && i + 1 == argc))
        throw std::invalid_argument("expected --option value");
      const std::string_view value = split == arg.npos ? argv[++i] : arg.substr(split + 1);
      if (!values_.emplace(key, value).second) throw std::invalid_argument("duplicate option " + std::string(key));
    }
  }
  void Only(std::initializer_list<std::string_view> keys) const {
    for (const auto& [key, value] : values_) {
      if (key == "--coordinator" || std::find(keys.begin(), keys.end(), key) != keys.end()) continue;
      throw std::invalid_argument("unexpected option " + std::string(key));
    }
  }
  std::string_view Get(std::string_view key, std::string_view fallback = {}) const {
    auto it = values_.find(key);
    return it == values_.end() ? fallback : it->second;
  }
  std::string_view Required(std::string_view key) const {
    auto value = Get(key);
    if (value.empty()) throw std::invalid_argument("missing " + std::string(key));
    return value;
  }
  std::string_view Coordinators() const {
    auto fallback = std::getenv("KYTE_COORDINATOR_ENDPOINTS");
    auto coordinators = Get("--coordinator", fallback ? fallback : "");
    if (coordinators.empty()) throw std::invalid_argument("set --coordinator or KYTE_COORDINATOR_ENDPOINTS");
    return coordinators;
  }
  template <class T>
  T Number(std::string_view key, T fallback) const {
    if (!values_.contains(key)) return fallback;
    const auto s = Required(key);
    T n;
    auto r = std::from_chars(s.data(), s.data() + s.size(), n);
    if (r.ec != std::errc{} || r.ptr != s.data() + s.size()) throw std::invalid_argument("invalid " + std::string(key));
    return n;
  }

 private:
  std::map<std::string_view, std::string_view> values_;
};
}  // namespace kytestore::tools
