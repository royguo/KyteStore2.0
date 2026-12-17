#include "neofs/hdfs/output_stream.h"

#include "neofs/sdk/client.h"

namespace neofs::sdk::hdfs {
Status OutputStream::Write(std::string_view data) {
  return client_ ? client_->Write(file_, data) : Status{KYTESTORE_CLOSED, {}};
}
Status OutputStream::HFlush() const { return client_ ? client_->FDataSync(file_) : Status{KYTESTORE_CLOSED, {}}; }
Status OutputStream::HSync() const { return client_ ? client_->FSync(file_) : Status{KYTESTORE_CLOSED, {}}; }
}  // namespace neofs::sdk::hdfs
