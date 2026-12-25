#include "format/attributes.h"

#include "index/filesystem.h"

namespace neofs {
Status FileSystem::InitialAttributes(Tables& t, Inode id, std::string_view bytes) {
  if (bytes.empty()) return {};
  if (!config_.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  sdk::InodeAttributes record;
  if (!attributes::DecodeCreation(bytes, record.owner)) return Error(KYTESTORE_INVALID_ARGUMENT);
  record.access_time_ms = record.change_time_ms = t.EditTime();
  if (IsStriped(id)) record.directory_time_ms = record.time_set_ms = t.EditTime();
  return t.Put(kAttributes, id, 0, attributes::Encode(record));
}

Status FileSystem::TouchLinks(Tables& t, Inode id) {
  if (!config_.inode_attributes) return {};
  std::string raw;
  auto s = t.Get(kAttributes, id, 0, raw);
  sdk::InodeAttributes a;
  if (s.ok()) {
    if (!attributes::Decode(raw, a)) return Corrupt();
  } else if (s.code != KYTESTORE_NOT_FOUND)
    return s;
  a.change_time_ms = t.EditTime();
  return t.Put(kAttributes, id, 0, attributes::Encode(a));
}

static Status Activity(Tables& t, Inode id, sdk::InodeAttributes& a) {
  if (!IsStriped(id)) return {};
  std::string bytes;
  auto s = t.Get(kDirectoryActivity, id, 0, bytes);
  if (s.code == KYTESTORE_NOT_FOUND) return {};
  if (!s.ok()) return s;
  Decoder d(bytes);
  auto stamp = d.U64();
  if (!d.Done() || !stamp || stamp > INT64_MAX) return Corrupt();
  attributes::Observe(a, stamp);
  return {};
}
static Status Modify(sdk::InodeAttributes& a, const sdk::AttributeChange& change) {
  using sdk::AttributeOp;
  if (change.op == AttributeOp::kSetFields) {
    if (change.owner.mode != UINT32_MAX) a.owner.mode = change.owner.mode;
    if (change.owner.uid != UINT32_MAX) a.owner.uid = change.owner.uid;
    if (change.owner.gid != UINT32_MAX) a.owner.gid = change.owner.gid;
    if (change.access_time_ms >= 0) a.access_time_ms = change.access_time_ms;
    return {};
  }
  auto& fields = a.extended;
  const bool exists = fields.contains(change.name);
  if (change.op == AttributeOp::kCreate && exists) return Error(KYTESTORE_ALREADY_EXISTS);
  if (!exists && (change.op == AttributeOp::kReplace || change.op == AttributeOp::kRemove))
    return Error(KYTESTORE_NOT_FOUND);
  if (change.op == AttributeOp::kRemove)
    fields.erase(change.name);
  else
    fields[change.name] = change.value;
  return {};
}

// READDIRPLUS is opt-in. Project a bounded header per local file from
// the same sequencer view as the name. A moved inode or directory needs
// its own home or stripe set, so leave an explicit empty slot for it.
Status FileSystem::ListAttributes(Reply& out) {
  if (!config_.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  std::vector<Position> keys;
  keys.reserve(out.entries.size());
  for (const auto& row : out.entries)
    if (!row.directory && Local(row.inode)) keys.push_back(NumberKey(row.inode));
  Tables t(journal_, Tables::Access::Point);
  if (auto s = t.Prefetch(kAttributes, keys); !s.ok()) return s;
  Encoder e;
  for (const auto& row : out.entries) {
    if (row.directory || !Local(row.inode)) {
      e.String({});
      continue;
    }
    std::string raw;
    sdk::InodeAttributes a;
    auto s = t.Get(kAttributes, row.inode, 0, raw);
    if (s.ok()) {
      if (!attributes::Decode(raw, a)) return Corrupt();
      a.extended.clear();
    } else if (s.code != KYTESTORE_NOT_FOUND)
      return s;
    e.String(attributes::EncodeReply(a, 0));
  }
  out.data = std::move(e.bytes);
  return {};
}

// A FUSE lookup must not pay another RPC or observe half of a concurrent
// setattr. Use the same FIFO slot for both records. Foreign bindings only
// return the redirect, the inode owner supplies the complete reply.
Status FileSystem::StatNode(const Request& r, Reply& out) {
  if (!config_.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  auto lookup = r;
  lookup.op = Op::Lookup;
  if (!lookup.batch.empty()) {
    // Reuse the ordinary name and inode probes, including per-name intent
    // checks. Only the inode owner can report a POSIX header.
    const Request* request = &lookup;
    if (auto s = ReadGroup({&request, 1}, out); !s.ok()) return s;
    Tables t(journal_, Tables::Access::Point);
    std::vector<Position> keys;
    keys.reserve(out.results.size());
    for (const auto& row : out.results)
      if (row.status.ok() && Local(row.entry.inode)) keys.push_back(NumberKey(row.entry.inode));
    if (auto s = t.Prefetch(kAttributes, keys); !s.ok()) return s;
    for (auto& item : out.results) {
      const auto id = item.entry.inode;
      if (!item.status.ok() || !Local(id)) continue;
      if (auto s = AttributeHeader(t, id, item.entry.directory, item.data); !s.ok()) return s;
    }
    return {};
  }
  auto s = Single(lookup, out);
  if (!s.ok()) return s;
  if (out.entries.size() != 1) return Error(KYTESTORE_CORRUPTION);
  const auto id = out.entries.front().inode;
  if (!Local(id)) return {};
  const bool directory = out.entries.front().directory;
  Tables t(journal_, Tables::Access::Point);
  return AttributeHeader(t, id, directory, out.data);
}

Status FileSystem::AttributeHeader(Tables& t, Inode id, bool directory, std::string& header) {
  if (!config_.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  std::string image;
  auto s = t.Get(kAttributes, id, 0, image);
  sdk::InodeAttributes a;
  if (s.ok()) {
    if (!attributes::Decode(image, a)) return Error(KYTESTORE_CORRUPTION);
    a.extended.clear();
  } else if (s.code != KYTESTORE_NOT_FOUND)
    return s;
  if (auto stamp = Activity(t, id, a); !stamp.ok()) return stamp;
  header = attributes::EncodeReply(a, directory ? journal_.Rows().Subdirectories(id) : 0);
  return {};
}

Status FileSystem::Attributes(const Request& r, Reply& out) {
  if (!config_.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  const auto id = r.parent;
  const bool write = r.op == Op::SetAttributes;
  if (write && intents_.Held(id)) return Error(KYTESTORE_BUSY);
  Tables t(journal_, write ? Tables::Access::Edit : Tables::Access::Point, write ? Now() : 0);
  if (r.op == Op::DirectoryActivity) {
    sdk::InodeAttributes a;
    if (auto s = Activity(t, id, a); !s.ok()) return s;
    Encoder e;
    e.U64(a.directory_time_ms);
    e.U64(journal_.Rows().Subdirectories(id));
    out.data = std::move(e.bytes);
    return {};
  }
  const bool directory = id == kRoot || parents_.Contains(id);
  // Directory IDs and file IDs share the monotone allocator. A missing
  // directory cannot acquire an attribute row after its final removal.
  if (!directory) {
    if (IsStriped(id)) return Error(KYTESTORE_NOT_FOUND);
    const Record* row;
    auto s = t.Fetch(kInodes, NumberKey(id), row);
    if (!s.ok()) return s;
    if (!row) return Error(KYTESTORE_NOT_FOUND);
  }
  sdk::InodeAttributes a;
  std::string raw;
  auto s = t.Get(kAttributes, id, 0, raw);
  if (s.ok()) {
    if (!attributes::Decode(raw, a)) return Error(KYTESTORE_CORRUPTION);
  } else if (s.code != KYTESTORE_NOT_FOUND) {
    return s;
  }
  if (!write) {
    if (auto stamp = Activity(t, id, a); !stamp.ok()) return stamp;
    out.data = attributes::EncodeReply(a, directory ? journal_.Rows().Subdirectories(id) : 0);
    return {};
  }
  sdk::AttributeChange change;
  if (!attributes::Decode(r.Bytes(), change)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (change.access_time_ms == attributes::kNow) change.access_time_ms = t.EditTime();
  if (change.modification_time_ms == attributes::kNow) change.modification_time_ms = t.EditTime();
  s = Modify(a, change);
  if (!s.ok()) return s;
  a.change_time_ms = t.EditTime();
  if (change.modification_time_ms >= 0) {
    if (IsStriped(id)) {
      a.directory_time_ms = change.modification_time_ms;
      a.time_set_ms = t.EditTime();
    } else if (directory) {
      s = UpdateDirectoryTime(t, id, change.modification_time_ms);
    } else {
      Files files(t, data_, config_.inlined_filesize_upper_limit);
      File file;
      s = files.Load(id, file);
      if (!s.ok()) return s;
      file.times.modified = change.modification_time_ms;
      s = files.Store(id, file);
    }
    if (!s.ok()) return s;
  }
  auto image = attributes::Encode(a);
  if (image.size() > attributes::kMaxBytes) return Error(KYTESTORE_METADATA_LIMIT_EXCEEDED);
  s = t.Put(kAttributes, id, 0, std::move(image));
  return s.ok() ? t.Stage(config_.capacity) : s;
}
}  // namespace neofs
