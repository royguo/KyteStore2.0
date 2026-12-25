#include "index/filesystem.h"

namespace neofs {
// The inode home owns the count. Callers must also verify the original
// name in the same transaction. A stale ID cannot resurrect an upload or
// a file retained solely by an open handle.
Status FileSystem::AddLink(Tables& t, Inode id) {
  if (intents_.Held(id)) return Error(KYTESTORE_BUSY);
  Files files(t, data_, config_.inlined_filesize_upper_limit);
  File file;
  auto s = files.Load(id, file);
  if (!s.ok()) return s;
  if (!file.nlink) return Error(KYTESTORE_CONFLICT);
  if (file.nlink == UINT32_MAX) return Error(KYTESTORE_METADATA_LIMIT_EXCEEDED);
  if (auto status = TouchLinks(t, id); !status.ok()) return status;
  ++file.nlink;
  return files.Store(id, file);
}

Status FileSystem::Link(const Request& r) {
  if (!parents_.Contains(r.parent) || !parents_.Contains(r.destination)) return Error(KYTESTORE_NOT_FOUND);
  Tables t(journal_, Tables::Access::Edit, Now());
  // Both parent indexes are known. Read each distinct leaf once, including
  // the common case where the two names share a cold page.
  const auto from = Key(r.name);
  const RowKey to{r.destination, Key(r.data)};
  auto s = t.Prefetch(r.parent, {&from, 1}, {&to, 1});
  if (!s.ok()) return s;
  const Record *source, *dest;
  s = t.Fetch(r.parent, from, source);
  if (!s.ok()) return s;
  if (!source) return Error(KYTESTORE_NOT_FOUND);
  if (source->directory) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto id = source->inode;
  s = t.Fetch(r.destination, to.position, dest);
  if (!s.ok()) return s;
  if (dest) return Error(KYTESTORE_ALREADY_EXISTS);
  // Both names can be local even after a cross-shard move. Redirect before
  // staging any change if the inode must participate on another owner.
  if (!Local(id)) return Error(KYTESTORE_UNSUPPORTED);
  s = AddLink(t, id);
  if (s.ok()) s = t.Set(r.destination, to.position, Record{id, false, {}});
  return s.ok() ? t.Stage(config_.capacity) : s;
}
}  // namespace neofs
