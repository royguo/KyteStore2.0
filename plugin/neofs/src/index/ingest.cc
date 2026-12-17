#include "index/filesystem.h"
#include "index/upload.h"

namespace neofs {
// Files larger than one peer frame have one hidden inode. Token zero in
// kOpenFiles is reserved for this binding and cannot be used as a FileHandle.
// The first range allocates the inode and the final range installs its name.
// Every intermediate commit advances EOF and renews the binding together.
Status FileSystem::Ingest(const Request& r, Reply& out) {
  if (!parents_.Contains(r.parent)) return Error(KYTESTORE_NOT_FOUND);
  Tables t(journal_, Tables::Access::Edit, Now());
  Files files(t, data_, config_.inlined_filesize_upper_limit);
  const auto now = t.EditTime();
  const bool last = r.destination + r.Bytes().size() == r.input_size;
  auto id = r.token;
  File file;
  if (id) {
    std::string value;
    auto s = t.Get(kOpenFiles, id, 0, value);
    if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_CLOSED) : s;
    UploadBinding binding;
    if (!binding.Decode(value)) return Error(KYTESTORE_CORRUPTION);
    if (binding.until <= now) return Error(KYTESTORE_CLOSED);
    if (binding.parent != r.parent || binding.size != r.input_size || binding.name != r.name)
      return Error(KYTESTORE_CONFLICT);
    s = files.Load(id, file);
    if (!s.ok()) return s;
    if (file.nlink) return Error(KYTESTORE_CORRUPTION);
    if (file.size != r.destination) return Error(KYTESTORE_OFFSET_MISMATCH);
  } else {
    auto seq = journal_.Next();
    if (seq >= kSequenceLimit) return Error(KYTESTORE_NO_SPACE);
    id = (seq << 16) | config_.shard;
    file.nlink = 0;
    file.times = Times::New(now);
  }
  if (!r.token || last) {
    // Two producers can race. Only the final conditional insert decides.
    const Record* existing;
    auto s = t.Fetch(r.parent, Key(r.name), existing);
    if (!s.ok()) return s;
    if (existing) return Error(KYTESTORE_ALREADY_EXISTS);
  }
  file.nlink = last ? 1 : 0;
  auto s = files.Write(id, file, r.destination, r.Bytes());
  if (!s.ok()) return s;
  if (last) {
    if (r.token) s = t.Drop(kOpenFiles, id, 0);
    if (s.ok()) s = t.Set(r.parent, Key(r.name), Record{id, false, {}});
  } else {
    UploadBinding binding{now + kFileLeaseMs, r.parent, r.input_size, r.name};
    s = t.Put(kOpenFiles, id, 0, binding.Encode());
  }
  if (s.ok()) s = t.Stage(config_.capacity);
  if (!s.ok()) return s;
  if (!r.token) journal_.AdvanceTo(Sequence(id) + 1);
  out.entries.push_back({r.name, id, false, file.size, file.nlink});
  file.times.Describe(out.entries.back());
  return {};
}
}  // namespace neofs
