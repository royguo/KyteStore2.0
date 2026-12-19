#include "neofs/hdfs/input_stream.h"

namespace neofs::sdk::hdfs {
bool InputStream::HasCapability(std::string_view name) const {
  return stream_.IsOpen() && (name == "in:readvectored" || name == "in:pread");
}
Status InputStream::Read(uint32_t length, std::string& data) { return stream_.Read(length, data); }
Status InputStream::Read(uint64_t offset, uint32_t length, std::string& data) const {
  return stream_.Read(offset, length, data);
}
Status InputStream::ReadFully(uint64_t offset, size_t length, std::string& data) const {
  return stream_.ReadFully(offset, length, data);
}
Status InputStream::ReadVectored(std::span<const ReadRange> ranges, std::vector<std::string>& data) const {
  return stream_.ReadVectored(ranges, data);
}
Status InputStream::GetVisibleLength(uint64_t& bytes) const { return stream_.GetVisibleLength(bytes); }
Status InputStream::Available(uint64_t& bytes) const { return stream_.Available(bytes); }
Status InputStream::Skip(int64_t count, uint64_t& skipped) { return stream_.Skip(count, skipped); }
Status InputStream::Seek(int64_t offset) { return stream_.Seek(offset); }
}  // namespace neofs::sdk::hdfs
