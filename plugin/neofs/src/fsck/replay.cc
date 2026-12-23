#include "fsck/replay.h"

#include <cerrno>
#include <cstdio>

namespace neofs::fsck {
namespace {
Status LocalFailure() {
  return {errno == ENOSPC ? KYTESTORE_NO_SPACE : KYTESTORE_INTERNAL, "local replay scratch unavailable"};
}
class Scratch final : public Segment {
 public:
  Scratch(FILE* file, uint64_t seq) : file_(file), id_{0, seq} {}
  ~Scratch() override { std::fclose(file_); }
  SegmentId Id() const override { return id_; }
  uint64_t Size() const override { return length_; }
  Status Append(std::string_view bytes) override {
    if (fseeko(file_, length_, SEEK_SET) || std::fwrite(bytes.data(), 1, bytes.size(), file_) != bytes.size())
      return LocalFailure();
    length_ += bytes.size();
    return {};
  }
  Status Sync() override { return std::fflush(file_) ? LocalFailure() : Status{}; }
  Status ReadOnce(uint64_t offset, size_t n, std::string& bytes) override {
    bytes.resize(n);
    if (fseeko(file_, offset, SEEK_SET) || std::fread(bytes.data(), 1, n, file_) != n) return LocalFailure();
    return {};
  }

 private:
  FILE* file_;
  SegmentId id_;  // A zero cluster ID is never a real address.
  uint64_t length_ = 0;
};
}  // namespace

Status ReplayBackend::Open(SegmentId id, std::unique_ptr<Segment>& out) {
  out_.blob = id;
  if (!inventory.erase(id)) return {KYTESTORE_CORRUPTION, "segment missing, shared or outside its shard"};
  auto s = source_.Open(id, out);
  if (s.code == KYTESTORE_NOT_FOUND) return {KYTESTORE_CORRUPTION, "missing segment", s.code};
  if (!s.ok()) return s;
  if (!out || out->Id() != id) return Error(KYTESTORE_CORRUPTION);
  out_.blob = {};
  return {};
}

Status ReplayBackend::Create(std::unique_ptr<Segment>& out) {
  auto* file = std::tmpfile();
  if (!file) return LocalFailure();
  out = std::make_unique<Scratch>(file, ++out_.scratch_segments);
  return {};
}
}  // namespace neofs::fsck
