#include "neofs/hdfs/input_stream.h"

#include "neofs/sdk/client.h"

namespace neofs::sdk::hdfs {
bool InputStream::HasCapability(std::string_view name) const {
  return client_ && (name == "in:readvectored" || name == "in:pread");
}
Status InputStream::Read(uint32_t length, std::string& data) {
  return client_ ? client_->ReadStream(file_, length, data, buffer_bytes_) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::Read(uint64_t offset, uint32_t length, std::string& data) const {
  return client_ ? client_->PReadStream(file_, offset, length, data, buffer_bytes_) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::ReadFully(uint64_t offset, size_t length, std::string& data) const {
  return client_ ? client_->ReadFully(file_, offset, length, data) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::ReadVectored(std::span<const ReadRange> ranges, std::vector<std::string>& data) const {
  return client_ ? client_->ReadRanges(file_, ranges, data) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::GetVisibleLength(uint64_t& bytes) const {
  if (!client_) return {KYTESTORE_CLOSED, {}};
  FileInfo info;
  auto s = client_->FStat(file_, info);
  if (s.ok()) bytes = info.size;
  return s;
}
Status InputStream::Available(uint64_t& bytes) const {
  return client_ ? client_->Available(file_, bytes) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::Skip(int64_t count, uint64_t& skipped) {
  return client_ ? client_->Skip(file_, count, skipped) : Status{KYTESTORE_CLOSED, {}};
}
Status InputStream::Seek(int64_t offset) {
  uint64_t position;
  return client_ ? client_->Seek(file_, offset, SeekWhence::kWithinFile, position) : Status{KYTESTORE_CLOSED, {}};
}
}  // namespace neofs::sdk::hdfs
