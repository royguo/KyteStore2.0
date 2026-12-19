#include "kytestore/config/registry.h"

#include <cassert>
namespace kytestore::tests::config_registry {
using namespace kytestore::config;
int Entry(int, char**) {
  for (int override = 0; override < 3; ++override) {
    Registry r;
    uint32_t size = 2, workers = 1, fallback = 7;
    std::string secret;
    r.Bind("workers", workers, "io", "IO workers")
        .Automatic(
            {"size"}, [&] { return Format(size * 2); }, "0")
        .Range(1, 128);
    r.Bind("size", size, "io", "CPU allocation").Env("KYTE_CPU").Alias("cpus").Range(1, 64);
    r.Bind("fallback", fallback, "io", "Use the constant when the probe is unavailable").Automatic({"workers"}, [] {
      return std::nullopt;
    });
    r.Bind("token", secret, "auth", "Access credential").Sensitive().Required();
    Values flags{{"token", "private-key"}};
    if (override) flags["cpus"] = "5";
    if (override == 2) flags["workers"] = "3";
    assert(r.Resolve({{"size", "4"}, {"workers", "0"}}, flags, [](auto&) { return "6"; }).empty());
    assert(workers == (override == 0 ? 12u : override == 1 ? 10u : 3u) && fallback == 7);
    auto rows = r.Rows();
    assert(rows[0].source == (override == 2 ? "command-line" : "derived"));
    assert(rows[1].source == (override ? "command-line" : "environment"));
    assert(secret == "private-key" && *rows[3].requested == "configured (redacted)");
    for (auto mode : {Action::Help, Action::Dump, Action::Json, Action::Generate})
      assert(Report(mode, rows).find(secret) == std::string::npos);
  }
  {
    Registry typed;
    uint32_t budget = 4;
    std::string token;
    typed.Bind("cores", budget, "cpu", "Worker CPU budget.");
    typed.Bind("key", token, "storage", "Private credential.").Sensitive();
    budget = 8;
    token = "private";
    typed.MarkApiInputs();
    const auto view = typed.Rows();
    assert(view[0].source == "api" && view[0].fallback == "4" && view[0].value == "8");
    assert(view[1].value == "configured (redacted)" && Json(view).find(token) == std::string::npos);
    assert(Printable("x\x1b[0m").find('\\') != std::string::npos);
    Registry invalid;
    invalid
        .Custom(
            "token", "storage", "Private credential.", [] { return ""; },
            [](std::string_view text) { return "bad input " + std::string(text); })
        .Sensitive();
    assert(invalid.Resolve({{"token", token}}) == "token: invalid value");
    Registry computed;
    computed.Bind("budget", budget, "cpu", "Fallback policy").Range(1, 64).Automatic({}, [] { return "128"; });
    assert(!computed.Resolve().empty());
  }
  Registry cycle;
  unsigned a = 0, b = 0;
  cycle.Bind("a", a, "group", "a").Automatic({"b"}, [] { return "4"; });
  cycle.Bind("b", b, "group", "b").Automatic({"a"}, [] { return "3"; });
  assert(!cycle.Resolve().empty());
  for (auto bad : {Values{{"a", "0"}}, Values{{"a", "-1"}}, Values{{"a", "999999999999999"}}, Values{{"unknown", "1"}},
                   Values{{"alias", "2"}, {"a", "1"}}, Values{}}) {
    Registry r;
    r.Bind("a", a, "io", "a").Required().Range(1, 9).Alias("alias");
    assert(!r.Resolve(bad).empty());
  }
  Registry r;
  r.Bind("a", a, "io", "a").Automatic({"missing"}, [] { return "1"; });
  assert(!r.Resolve().empty());
  bool duplicate = false;
  try {
    r.Bind("a", b, "io", "b");
  } catch (const std::logic_error&) {
    duplicate = true;
  }
  assert(duplicate);
  return 0;
}
}  // namespace kytestore::tests::config_registry
