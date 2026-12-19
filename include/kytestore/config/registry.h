#pragma once

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <stdexcept>
#include <type_traits>

#include "snapshot.h"

namespace kytestore::config {
using Values = std::map<std::string, std::string, std::less<>>;
using Environment = std::function<std::optional<std::string>(const std::string&)>;
inline std::optional<std::string> ReadEnvironment(const std::string& key) {
  if (const char* p = std::getenv(key.c_str())) return std::string(p);
  return {};
}
inline std::string Redact(std::string_view text) { return text.empty() ? "unset" : "configured (redacted)"; }

template <class T>
std::string Format(const T& v) {
  if constexpr (std::is_same_v<T, bool>)
    return v ? "true" : "false";
  else if constexpr (std::is_integral_v<T> || std::is_floating_point_v<T>)
    return std::to_string(v);
  else
    return std::string(v);
}

template <class T>
bool Parse(std::string_view s, T& target) {
  if constexpr (std::is_same_v<T, std::string>) {
    target = s;
  } else if constexpr (std::is_same_v<T, bool>) {
    if (s != "true" && s != "false" && s != "1" && s != "0") return false;
    target = s == "true" || s == "1";
  } else {
    static_assert(std::is_integral_v<T>);
    if (s.empty()) return false;
    T value{};
    auto result = std::from_chars(s.data(), s.data() + s.size(), value);
    if (result.ec != std::errc{} || result.ptr != s.data() + s.size()) return false;
    target = value;
  }
  return true;
}

// Bind to a fresh candidate Options object, validate the complete candidate and
// publish it only on success. The registry itself lives only during initialization.
class Registry {
 public:
  using Reader = std::function<std::string()>;
  using Assign = std::function<std::string(std::string_view)>;
  using Compute = std::function<std::optional<std::string>()>;
  class Field {
   public:
    Field(Setting spec, Reader get, Assign set)
        : spec_(std::move(spec)), read_(std::move(get)), assign_(std::move(set)) {}
    Field& Unit(std::string unit) {
      spec_.unit = std::move(unit);
      return *this;
    }
    Field& Type(std::string type) {
      spec_.type = std::move(type);
      return *this;
    }
    Field& Range(uint64_t low, uint64_t high) {
      if (low > high) throw std::logic_error("invalid limits for " + spec_.name);
      spec_.range = std::to_string(low) + ".." + std::to_string(high);
      check_ = [low, high](std::string_view text) {
        uint64_t v;
        return Parse(text, v) && v >= low && v <= high;
      };
      return *this;
    }
    Field& Validate(std::string rule, std::function<bool(std::string_view)> check) {
      spec_.range = std::move(rule);
      check_ = std::move(check);
      return *this;
    }
    Field& Env(std::string key) {
      spec_.environment = std::move(key);
      return *this;
    }
    Field& Alias(std::string alias) {
      spec_.alias = std::move(alias);
      return *this;
    }
    Field& Required(bool yes = true) {
      spec_.required = yes;
      return *this;
    }
    Field& Dynamic(bool yes = true) {
      spec_.dynamic = yes;
      return *this;
    }
    Field& Sensitive(bool yes = true) {
      spec_.sensitive = yes;
      return *this;
    }
    Field& Default(std::string value) {
      spec_.fallback = std::move(value);
      return *this;
    }
    Field& DependsOn(std::vector<std::string> inputs) {
      spec_.dependencies = std::move(inputs);
      return *this;
    }
    Field& Effective(Reader read, std::string reason) {
      effective_ = std::move(read);
      reason_ = std::move(reason);
      return *this;
    }
    Field& Automatic(std::vector<std::string> inputs, Compute compute, std::string sentinel = "auto") {
      spec_.dependencies = std::move(inputs);
      compute_ = std::move(compute);
      sentinel_ = std::move(sentinel);
      return *this;
    }
    // A typed SDK or a domain planner may already have selected the input.
    Field& Source(std::string origin, std::optional<std::string> requested = {}, std::string reason = {}) {
      spec_.source = std::move(origin);
      spec_.requested = std::move(requested);
      spec_.reason = std::move(reason);
      return *this;
    }

   private:
    friend class Registry;
    Setting spec_;        // Module declaration and selected input for this instance.
    Reader read_;         // Reads the field after parsing in external units.
    Assign assign_;       // Sets one field in the unpublished candidate, empty result means success.
    Reader effective_;    // Optional final value from the module's validated resource plan.
    std::string reason_;  // Explanation if effective and parsed values differ.
    std::function<bool(std::string_view)> check_;  // Field validation before assignment.
    Compute compute_;                              // Returns a computed default or nullopt to keep the static fallback.
    std::string sentinel_;                         // Explicit request to calculate, such as zero.
    enum class Mark { New, Visiting, Done };
    Mark mark_ = Mark::New;  // Resolution state during one dependency traversal.
    Setting Export() const {
      Setting row = spec_;
      auto raw = read_();
      row.value = effective_ ? effective_() : raw;
      if (row.value != raw && row.reason.empty()) {
        row.reason = reason_;
        if (!row.requested && row.source == "default") row.source = row.value == row.fallback ? "default" : "derived";
      }
      if (row.sensitive) {
        row.value = Redact(row.value);
        row.fallback = Redact(row.fallback);
        if (row.requested) row.requested = Redact(*row.requested);
      }
      if (row.required)
        row.fallback = "required";
      else if (compute_)
        row.fallback = "auto";
      return row;
    }
  };

  Field& Custom(std::string key, std::string group, std::string help, Reader get, Assign set) {
    if (key.empty() || help.empty() || group.empty() || index_.count(key))
      throw std::logic_error("invalid or duplicate option: " + key);
    Setting s(key, {}, "default");
    s.group = std::move(group);
    s.description = std::move(help);
    s.fallback = get();
    fields_.emplace_back(std::move(s), std::move(get), std::move(set));
    index_.emplace(std::move(key), &fields_.back());
    return fields_.back();
  }
  template <class T>
  Field& Bind(std::string key, T& value, std::string group, std::string help) {
    auto& field = Custom(
        std::move(key), std::move(group), std::move(help), [&value] { return Format(value); },
        [&value](std::string_view text) -> std::string { return Parse(text, value) ? "" : "invalid value"; });
    return field.Type(std::is_same_v<T, bool> ? "bool" : std::is_integral_v<T> ? "integer" : "string");
  }
  // Inspect an existing typed API without changing its ABI or retaining the caller's data.
  template <class T>
  Field& Observe(std::string name, const T& value, const T& fallback, std::string group, std::string help) {
    auto& f = Custom(std::move(name), std::move(group), std::move(help), [text = Format(value)] { return text; }, {});
    f.Type(std::is_same_v<T, bool> ? "bool" : std::is_arithmetic_v<T> ? "number" : "string").Default(Format(fallback));
    if (value != fallback) f.Source("api", Format(value));
    return f;
  }
  Field& At(std::string_view key) { return *index_.at(std::string(key)); }
  bool Contains(std::string_view key) const { return index_.find(key) != index_.end(); }
  // Call after binding fresh defaults and copying the user's typed options into
  // that candidate. A typed struct cannot distinguish an explicit default from omission.
  void MarkApiInputs() {
    for (auto& f : fields_) {
      if (f.spec_.source != "default") continue;
      auto raw = f.read_();
      if (f.spec_.required || (raw != f.spec_.fallback && !(raw == "0" && f.spec_.fallback == "auto")))
        f.Source("api", std::move(raw));
    }
  }
  Snapshot Rows() const {
    Snapshot rows;
    rows.reserve(fields_.size());
    for (const auto& field : fields_) rows.push_back(field.Export());
    return rows;
  }
  Registry() = default;
  Registry(const Registry&) = delete;
  Registry& operator=(const Registry&) = delete;

  // Normalize aliases before applying precedence. Dependencies always see final
  // overrides, regardless of registration order. No failed input falls back.
  std::string Resolve(Values file = {}, Values flags = {}, const Environment& env = ReadEnvironment) {
    std::map<std::string, Field*, std::less<>> names = index_;
    for (auto& f : fields_) {
      if (!f.spec_.alias.empty() && !names.emplace(f.spec_.alias, &f).second)
        return "duplicate alias: " + f.spec_.alias;
      if (f.mark_ != Field::Mark::New) return "registry already resolved";
    }
    for (auto* layer : {&file, &flags}) {
      for (const auto& [name, _] : *layer)
        if (!names.count(name)) return "unknown option: " + name;
      for (auto& f : fields_)
        if (!f.spec_.alias.empty()) {
          auto node = layer->extract(f.spec_.alias);
          if (node.empty()) continue;
          node.key() = f.spec_.name;
          if (!layer->insert(std::move(node)).inserted) return "duplicate option: " + f.spec_.name;
        }
    }
    for (auto& f : fields_) {
      auto error = Visit(f, file, flags, env);
      if (!error.empty()) return error;
    }
    return {};
  }

 private:
  std::deque<Field> fields_;                          // Stable storage in module declaration order.
  std::map<std::string, Field*, std::less<>> index_;  // Non-owning canonical name index.
  std::string Visit(Field& f, const Values& file, const Values& flags, const Environment& env) {
    auto& s = f.spec_;
    if (f.mark_ == Field::Mark::Done) return {};
    if (f.mark_ == Field::Mark::Visiting) return "configuration cycle at " + s.name;
    f.mark_ = Field::Mark::Visiting;
    for (auto& name : s.dependencies) {
      auto it = index_.find(name);
      if (it == index_.end()) return s.name + ": unknown dependency " + name;
      auto err = Visit(*it->second, file, flags, env);
      if (!err.empty()) return err;
    }
    if (auto i = flags.find(s.name); i != flags.end())
      f.Source("command-line", i->second);
    else if (!s.environment.empty() && env) {
      if (auto val = env(s.environment)) f.Source("environment", *val);
    }
    if (!s.requested)
      if (auto i = file.find(s.name); i != file.end()) f.Source("file", i->second);
    auto input = s.requested;
    if (s.required && (!input || input->empty())) return "missing required option: " + s.name;
    if (f.compute_ && (!input || *input == f.sentinel_)) {
      input = f.compute_();
      s.source = input ? "derived" : "default";
      s.reason = input ? "automatic" : "static fallback";
    }
    if (input) {
      if (!f.assign_) return "read-only option: " + s.name;
      if (f.check_ && !f.check_(*input)) return s.name + " must be " + s.range;
      auto err = f.assign_(*input);
      if (!err.empty()) return s.name + ": " + (s.sensitive ? "invalid value" : err);
    }
    f.mark_ = Field::Mark::Done;
    return {};
  }
};
}  // namespace kytestore::config
