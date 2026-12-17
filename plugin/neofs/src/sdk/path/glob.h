#pragma once

#include <fnmatch.h>

#include <string>
#include <string_view>
#include <vector>

namespace neofs::sdk::internal {
// Compile one component. Braces never expand a slash or change the resolved
// parent. Limit expansion before issuing any I/O for an untrusted pattern.
class GlobComponent {
 public:
  bool Parse(std::string_view part, bool literal = false) {
    if (literal) {
      name_ = part;
      return true;
    }
    std::vector<std::string> pending{std::string(part)};
    while (!pending.empty()) {
      auto word = std::move(pending.back());
      pending.pop_back();
      size_t depth = 0, open = 0;
      std::vector<size_t> cuts;
      bool expanded = false;
      std::string plain;
      for (size_t i = 0; i < word.size(); ++i) {
        const auto c = word[i];
        if (c == '\\') {
          if (++i == word.size()) return false;
          plain += word[i];
        } else if (c == '[') {
          pattern_ = true;
          ++i;
          if (i < word.size() && (word[i] == '^' || word[i] == '!')) ++i;
          const auto first = i;
          for (; i < word.size() && word[i] != ']'; ++i)
            if (word[i] == '\\') ++i;
          if (i == first || i >= word.size()) return false;
        } else if (c == '{') {
          pattern_ = true;
          if (!depth++) cuts.push_back(open = i);
        } else if (c == ',' && depth == 1) {
          cuts.push_back(i);
        } else if (c == '}') {
          if (!depth) return false;
          if (--depth) continue;
          if (pending.size() + variants_.size() + cuts.size() > 256) return false;
          cuts.push_back(i);
          for (size_t j = 1; j < cuts.size(); ++j) {
            auto start = cuts[j - 1] + 1;
            pending.push_back(word.substr(0, open) + word.substr(start, cuts[j] - start) + word.substr(i + 1));
          }
          expanded = true;
          break;
        } else {
          if (c == '*' || c == '?') pattern_ = true;
          plain += c;
        }
      }
      if (depth) return false;
      if (!expanded) {
        if (!pattern_)
          name_ = std::move(plain);
        else
          variants_.push_back(std::move(word));
      }
    }
    return true;
  }
  bool Pattern() const { return pattern_; }
  const std::string& Name() const { return name_; }
  bool Matches(const std::string& name) const {
    if (!pattern_) return name_ == name;
    for (const auto& pattern : variants_)
      if (fnmatch(pattern.c_str(), name.c_str(), 0) == 0) return true;
    return false;
  }

 private:
  bool pattern_ = false;               // Wildcards require listing the parent.
  std::string name_;                   // Unescaped name for a direct lookup.
  std::vector<std::string> variants_;  // Bounded alternatives for this component only.
};
}  // namespace neofs::sdk::internal
