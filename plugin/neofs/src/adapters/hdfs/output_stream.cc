#include "neofs/hdfs/output_stream.h"

#include "neofs/sdk/client.h"

namespace neofs::sdk::hdfs {
bool OutputStream::HasCapability(std::string_view name) const {
  return client_ && (name == "hflush" || name == "hsync");
}
Status OutputStream::Write(std::string_view data, size_t& confirmed) {
  confirmed = 0;
  return client_ ? client_->Write(file_, data, confirmed) : Status{KYTESTORE_CLOSED, {}};
}
Status OutputStream::Write(std::string_view data) {
  size_t confirmed;
  return Write(data, confirmed);
}
Status OutputStream::Flush() const { return client_ ? client_->Flush(file_) : Status{KYTESTORE_CLOSED, {}}; }
Status OutputStream::HFlush() const { return client_ ? client_->FDataSync(file_) : Status{KYTESTORE_CLOSED, {}}; }
Status OutputStream::HSync() const { return client_ ? client_->FSync(file_) : Status{KYTESTORE_CLOSED, {}}; }
}  // namespace neofs::sdk::hdfs
