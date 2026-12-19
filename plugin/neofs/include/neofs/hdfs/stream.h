#pragma once

#include "neofs/sdk/stream.h"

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
  bool IsOpen() const { return stream_.IsOpen(); }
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
  FileStream stream_;  // Cursor, lease and buffering belong to the native SDK.
};
}  // namespace neofs::sdk::hdfs
