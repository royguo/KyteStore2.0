#include "client/temporary.h"

#include <sys/random.h>

#include <cerrno>

#include "neofs/sdk.h"

namespace neofs::client {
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
}  // namespace neofs::client

namespace neofs {
Status Sdk::Mkstemp(std::string& path, FileHandle& out) const {
  return client::CreateTemporary(path, client::RandomSuffix, [&](std::string_view candidate) {
    return OpenFile(candidate, out, {.create = true, .exclusive = true});
  });
}

Status Sdk::Mkdtemp(std::string& path) const {
  return client::CreateTemporary(path, client::RandomSuffix, [&](std::string_view candidate) {
    Entry entry;
    return Mkdir(candidate, entry);
  });
}
}  // namespace neofs
