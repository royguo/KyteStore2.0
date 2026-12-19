#include "neofs/hdfs/stream.h"

namespace neofs::sdk::hdfs {
Stream::Stream(Stream&&) noexcept = default;
Stream::~Stream() = default;
Status Stream::GetPos(uint64_t& offset) const { return stream_.GetPos(offset); }
Status Stream::Close() { return stream_.Close(); }
}  // namespace neofs::sdk::hdfs
