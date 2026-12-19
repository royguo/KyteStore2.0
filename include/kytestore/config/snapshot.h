#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kytestore::config {
// This is the only representation exported to diagnostic consumers. Never store
// raw secrets here, even in the default, requested value or limiting reason.
struct Setting {
  std::string name;                       // Canonical option name within this instance.
  std::string value;                      // Effective value in the declared unit.
  std::string source;                     // Winning source, independent of any resource cap.
  bool dynamic = false;                   // True only when a live update handler exists.
  std::string group = "runtime";          // Module-defined display group.
  std::string description;                // Operator-facing purpose and special values.
  std::string type = "string";            // Type at the configuration boundary.
  std::string unit;                       // Display unit, empty for dimensionless values.
  std::string fallback;                   // Static default or auto/required marker.
  std::optional<std::string> requested;   // Redacted winning input, absent if omitted.
  std::string reason;                     // Rule or resource that changed the effective value.
  std::string alias;                      // Alternative input key, normalized before precedence is evaluated.
  std::string environment;                // Accepted environment key, never its contents.
  std::string range;                      // Inclusive limits or allowed values.
  std::vector<std::string> dependencies;  // Direct inputs to the sizing rule.
  bool sensitive = false;                 // Values have been reduced to presence markers.
  bool required = false;                  // An input must be supplied.
  Setting(std::string key, std::string current, std::string origin, bool online = false)
      : name(std::move(key)), value(std::move(current)), source(std::move(origin)), dynamic(online) {}
};
using Snapshot = std::vector<Setting>;

inline std::string Quote(std::string_view text) {
  static constexpr char digits[] = "0123456789abcdef";
  std::string s = "\"";
  for (unsigned char c : text) {
    if (c < 32 || c == 127) {
      s += "\\u00";
      s += digits[c >> 4];
      s += digits[c & 15];
    } else {
      if (c == '"' || c == '\\') s += '\\';
      s += char(c);
    }
  }
  return s + '"';
}
inline std::string Json(const Snapshot& rows) {
  std::string out = "{\"version\":1,\"settings\":[";
  for (const auto& r : rows) {
    if (&r != &rows.front()) out += ',';
    out += "{\"name\":" + Quote(r.name) + ",\"value\":" + Quote(r.value) + ",\"source\":" + Quote(r.source) +
           ",\"default\":" + Quote(r.fallback) + ",\"requested\":" + (r.requested ? Quote(*r.requested) : "null") +
           ",\"group\":" + Quote(r.group) + ",\"description\":" + Quote(r.description) + ",\"unit\":" + Quote(r.unit) +
           ",\"type\":" + Quote(r.type) + ",\"range\":" + Quote(r.range) + ",\"alias\":" + Quote(r.alias) +
           ",\"environment\":" + Quote(r.environment) + ",\"reason\":" + Quote(r.reason) +
           ",\"dynamic\":" + (r.dynamic ? "true" : "false") + ",\"sensitive\":" + (r.sensitive ? "true" : "false") +
           ",\"required\":" + (r.required ? "true" : "false") + ",\"dependencies\":[";
    for (const auto& k : r.dependencies) {
      if (&k != &r.dependencies.front()) out += ',';
      out += Quote(k);
    }
    out += "]}";
  }
  return out + "]}";
}
inline std::string Printable(std::string_view s) {
  for (unsigned char c : s)
    if (c < 32 || c == 127) return Quote(s);
  return std::string(s);
}
inline std::string Text(const Snapshot& rows) {
  std::string out;
  for (const auto& r : rows) {
    out += "config " + r.name + "=" + Printable(r.value) + " source=" + r.source +
           (r.dynamic ? " mode=dynamic" : " mode=static");
    if (r.requested && *r.requested != r.value) out += " requested=" + Printable(*r.requested);
    if (!r.reason.empty()) out += " reason=" + Printable(r.reason);
    out += '\n';
  }
  return out;
}

enum class Action { Run, Help, Check, Generate, Dump, Json };
// Strip only diagnostic switches. Leave role-specific commands and flags intact.
inline bool Actions(std::vector<std::string_view>& args, Action& action) {
  size_t n = 0;
  for (auto a : args) {
    Action next = Action::Run;
    if (a == "--help")
      next = Action::Help;
    else if (a == "--generate-config")
      next = Action::Generate;
    else if (a == "--check-config")
      next = Action::Check;
    else if (a == "--dump-config")
      next = Action::Dump;
    else if (a == "--dump-config=json")
      next = Action::Json;
    else {
      args[n++] = a;
      continue;
    }
    if (action != Action::Run) return false;
    action = next;
  }
  args.resize(n);
  return true;
}
inline std::string Report(Action mode, const Snapshot& rows) {
  if (mode == Action::Json) return Json(rows) + "\n";
  if (mode != Action::Generate && mode != Action::Help) return Text(rows);
  std::string out;
  const bool yaml = mode == Action::Generate;
  for (const auto& r : rows) {
    if (r.group == "runtime") continue;
    auto description = r.description + " [" + r.group + ", " + r.type;
    if (!r.unit.empty()) description += ", " + r.unit;
    if (!r.range.empty()) description += ", " + r.range;
    description += ", default=" + Printable(r.fallback);
    if (!r.environment.empty()) description += ", " + r.environment;
    description += r.dynamic ? ", dynamic]" : "]";
    if (yaml) {
      // Comment optional examples so generating a file never pins a computed default.
      out += "# " + description + "\n" + (r.required ? "" : "# ") + r.name + ": " +
             Quote(r.required || r.sensitive ? "" : r.fallback) + "\n";
    } else
      out += "  --" + r.name + (r.type == "bool" ? "=true|false  " : "=VALUE  ") + description + "\n";
  }
  if (!yaml) out += "  --check-config  --dump-config[=json]  --generate-config\n";
  return out;
}
}  // namespace kytestore::config
