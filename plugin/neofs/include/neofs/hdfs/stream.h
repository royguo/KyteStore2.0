#pragma once

#include "neofs/sdk/file.h"

namespace neofs::sdk {
class Client;
}

namespace neofs::sdk::hdfs {
// A stream owns one native descriptor and borrows its opening Client.
// Serialize operations with Close and destruction. An explicit Close can
// report a failure. Destruction makes a best-effort attempt only.
class Stream {
 public:
  Stream(const Stream&) = delete;
  Stream& operator=(const Stream&) = delete;
  Status GetPos(uint64_t& offset) const;
  // Repeated local closes succeed. A failed owner call leaves the stream
  // available to retry unless the owner confirmed lease expiration.
  Status Close();

 protected:
  Stream() = default;
  Stream(Stream&& other) noexcept;
  ~Stream();

 private:
  friend class FileSystem;
  friend class InputStream;
  friend class OutputStream;
  enum class Mode { Read, Create, Replace, Append };
  Status Bind(Client& client, std::string_view path, Mode mode, bool create_parents = false);
  Client* client_ = nullptr;  // Non-owning, null before Open and after Close.
  FileHandle file_;           // The only lease and cursor for this stream.
};
}  // namespace neofs::sdk::hdfs
