#include "neofs/hdfs/input_stream.h"

#include "neofs/sdk/client.h"

namespace neofs::sdk::hdfs {
Status InputStream::Read(uint32_t length, std::string& data) {
  return client_ ? client_->Read(file_, length, data) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::Read(uint64_t offset, uint32_t length, std::string& data) const {
  return client_ ? client_->PRead(file_, offset, length, data) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::ReadFully(uint64_t offset, size_t length, std::string& data) const {
  return client_ ? client_->ReadFully(file_, offset, length, data) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::ReadVectored(std::span<const ReadRange> ranges, std::vector<std::string>& data) const {
  return client_ ? client_->ReadRanges(file_, ranges, data) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::Available(uint64_t& bytes) const {
  return client_ ? client_->Available(file_, bytes) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::Skip(int64_t count, uint64_t& skipped) {
  return client_ ? client_->Skip(file_, count, skipped) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::Seek(int64_t offset) {
  uint64_t position;
  return client_ ? client_->Seek(file_, offset, SeekWhence::kSet, position) : Status{KYTESTORE_CLOSED, {}};
}
}  // namespace neofs::sdk::hdfs
