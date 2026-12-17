#pragma once

#include <cstdio>
#include <cstdlib>

#include "neofs/sdk.h"

namespace neofs::test {
// Adapt the same test rows used for verification to the public synchronous pull interface.
inline std::vector<FileSource> Sources(const std::vector<FileInput>& rows) {
  std::vector<FileSource> sources;
  sources.reserve(rows.size());
  for (const auto& row : rows) {
    sources.push_back({row.name, row.data.size(), [&row](uint64_t at, uint32_t count, std::string& bytes) {
                         bytes.assign(row.data, at, count);
                         return Status{};
                       }});
  }
  return sources;
}
inline void Check(bool condition, const char* expression, int line) {
  if (condition) return;
  std::fprintf(stderr, "check failed at line %d: %s\n", line, expression);
  std::abort();
}
inline void Ok(const Status& s, const char* expression, int line) {
  if (s.ok()) return;
  std::fprintf(stderr, "operation failed at line %d: %s code=%d cause=%d %s\n", line, expression, s.code, s.cause_code,
               s.message.c_str());
  std::abort();
}
}  // namespace neofs::test
#define CHECK(expr) neofs::test::Check((expr), #expr, __LINE__)
#define OK(expr) neofs::test::Ok((expr), #expr, __LINE__)
