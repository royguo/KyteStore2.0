#include "neofs/hdfs/stream.h"

#include <utility>

#include "neofs/sdk/client.h"

namespace neofs::sdk::hdfs {
Stream::Stream(Stream&& other) noexcept
    : client_(std::exchange(other.client_, nullptr)), file_(std::move(other.file_)) {}
Stream::~Stream() {
  if (!client_) return;
  try {
    Close();
  } catch (...) {
    // Releasing the last descriptor stops automatic renewal. The owner
    // reclaims the lease on expiry if it did not receive Close.
  }
}

Status Stream::Bind(Client& client, std::string_view path, Mode mode) {
  if (client_) return {KYTESTORE_INVALID_ARGUMENT, "stream is already open"};
  Status s;
  switch (mode) {
    case Mode::Read:
      s = client.OpenFile(path, file_, {.access = FileAccess::kReadOnly});
      break;
    case Mode::Create:
      s = client.OpenFile(
          path, file_,
          {.access = FileAccess::kWriteOnly, .create = true, .exclusive = true, .writer_mode = WriterMode::kExclusive});
      break;
    case Mode::Replace:
      s = client.CreateOrReplace(path, file_, WriterMode::kExclusive);
      break;
    case Mode::Append:
      s = client.OpenAppend(path, file_, WriterMode::kExclusive);
      break;
  }
  if (s.ok()) client_ = &client;
  return s;
}
Status Stream::GetPos(uint64_t& offset) const {
  return client_ ? client_->Tell(file_, offset) : Status{KYTESTORE_CLOSED, {}};
}
Status Stream::Close() {
  if (!client_) return {};
  auto s = client_->CloseFile(file_);
  if (s.ok() || s.code == KYTESTORE_CLOSED) {
    client_ = nullptr;
    file_ = {};
  }
  return s;
}
}  // namespace neofs::sdk::hdfs
