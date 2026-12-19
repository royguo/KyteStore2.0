#include "neofs/hdfs/output_stream.h"

namespace neofs::sdk::hdfs {
bool OutputStream::HasCapability(std::string_view name) const {
  return stream_.IsOpen() && (name == "hflush" || name == "hsync");
}
Status OutputStream::Write(std::string_view data, size_t& confirmed) { return stream_.Write(data, confirmed); }
Status OutputStream::Write(std::string_view data) {
  size_t confirmed;
  return Write(data, confirmed);
}
Status OutputStream::WriteBuffered(std::string_view data) { return stream_.WriteBuffered(data); }
Status OutputStream::Flush() const { return stream_.Flush(); }
Status OutputStream::HFlush() const { return stream_.Sync(); }
Status OutputStream::HSync() const { return stream_.Sync(); }
}  // namespace neofs::sdk::hdfs
