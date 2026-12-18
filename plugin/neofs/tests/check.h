#pragma once

#include <cstdio>
#include <cstdlib>

#include "neofs/sdk.h"

namespace neofs::test {
using namespace neofs::sdk;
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
// Stats and the Blob inventory are separate calls. Repeat only when a
// background append or collection crossed the inspection interval. A stable
// mismatch must fail immediately, even if a later sample would pass.
template <typename Sample, typename Inspect>
bool CheckStableStorage(Stats& before, Sample sample, Inspect inspect) {
  for (unsigned i = 0; i < 8; ++i) {
    sample(before);
    const bool valid = inspect();
    Stats after;
    sample(after);
    if (before.data_ready == after.data_ready && before.data_unpublished == after.data_unpublished &&
        before.appends == after.appends && before.collections == after.collections &&
        before.data_appends == after.data_appends && before.data_gc_retired == after.data_gc_retired)
      return valid;
  }
  return false;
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
