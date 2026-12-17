#include "sdk/path/temporary.h"

#include <sys/random.h>

#include <cerrno>

#include "neofs/sdk.h"

namespace neofs::sdk::internal {
static Status RandomSuffix(TempSuffix& bytes) {
  size_t filled = 0;
  while (filled < bytes.size()) {
    const auto n = ::getrandom(bytes.data() + filled, bytes.size() - filled, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return Error(KYTESTORE_IO_ERROR);
    filled += n;
  }
  return {};
}

// Require a literal suffix in the caller's buffer. Normalization can
// otherwise manufacture one from the working directory or URI escapes.
static Status Temporary(const Client& sdk, std::string& path, auto create) {
  if (!path.ends_with("XXXXXX")) return Error(KYTESTORE_INVALID_ARGUMENT);
  std::string absolute;
  auto s = sdk.ResolvePath(path, absolute);
  if (!s.ok()) return s;
  s = CreateTemporary(absolute, RandomSuffix, create);
  if (s.ok() || s.code == KYTESTORE_OUTCOME_UNKNOWN) path.replace(path.size() - 6, 6, absolute, absolute.size() - 6, 6);
  return s;
}
}  // namespace neofs::sdk::internal
namespace neofs::sdk {
Status Client::Mkstemp(std::string& path, FileHandle& out) const {
  return internal::Temporary(*this, path, [&](std::string_view candidate) {
    return OpenFile(candidate, out, {.create = true, .exclusive = true});
  });
}

Status Client::Mkdtemp(std::string& path) const {
  return internal::Temporary(*this, path, [&](std::string_view candidate) {
    Entry entry;
    return Mkdir(candidate, entry);
  });
}
}  // namespace neofs::sdk
