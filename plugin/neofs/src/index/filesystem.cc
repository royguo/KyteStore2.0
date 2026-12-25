#include "index/filesystem.h"

#include <folly/container/F14Map.h>

#include "format/attributes.h"
#include "format/open_layout.h"
#include "index/extent_index.h"
#include "index/probe.h"

namespace neofs {
Status FileSystem::Open(PublishedPrefix expected) {
  auto s = journal_.Recover(
      parents_, expected, [this] { return config_.verify_on_open ? gc::VerifyCatalog(journal_, config_) : Status{}; });
  if (!s.ok()) return s;
  s = RecoverWriters();
  if (s.ok()) s = RecoverLocks();
  if (!s.ok()) return s;
  Tables t(journal_);
  s = participant_.Restore(t, config_, recovery_);
  if (!s.ok()) return s;
  std::vector<std::pair<uint64_t, std::string>> rows;
  uint64_t start = 0;
  do {
    rows.clear();
    s = t.Scan(kTransactions, kFrozen, start, rows, kMaxBatch);
    if (!s.ok()) return s;
    for (const auto& [id, bytes] : rows) {
      NamespaceEdit m;
      if (!m.Decode(bytes, config_.options.shard_count) || m.edit.op != Op::FreezeDirectory ||
          m.state != Decision::Committed || m.source != id ||
          !m.Participates(config_.shard, config_.options.shard_count) ||
          !intents_.Freeze(id, {m.edit.parent, m.edit.name}))
        return Error(KYTESTORE_CORRUPTION);
      if (id == UINT64_MAX) return {};
      start = id + 1;
    }
  } while (rows.size() == kMaxBatch);
  // Service startup can finish while MS is still fencing an old SDK.
  // Process short tails now and yield the rest to normal maintenance.
  if (!intents_.Global()) {
    for (unsigned i = 0; i < 8 && !journal_.blobs.writing.empty(); ++i) {
      bool changed = false;
      s = RecoverStreams(changed);
      if (!s.ok() || !changed) return s;
      s = Commit(0);
      if (!s.ok()) return s;
    }
  }
  return {};
}

Status FileSystem::Commit(uint32_t mutations) {
  // Keep the data buffers stable through the journal's publication barrier. On any error the group
  // drains before the service can destroy this filesystem and reopen the previous confirmed prefix.
  WriteGroup writes;
  auto s = data_.StartFlush(writes);
  if (s.ok()) s = journal_.Commit(mutations, &writes);
  if (!s.ok()) return s;
  data_.Committed();
  // A pressure checkpoint may have run *before* this frame. It cannot
  // authorize disposal of Data Blobs retired by this very frame.
  return gc::AfterCommit(gc_, journal_, false);
}
Status FileSystem::PreparePublication(Frame& frame, uint32_t mutations) {
  // Keep GC's checkpoint barrier and data retirement on the serial path.
  if (gc_.flush || gc_.staged.blobs || gc_.pending.blobs) return Commit(mutations);
  return journal_.Rows().Commit(journal_.Next(), journal_.inodes, mutations, &frame);
}

static bool DecodeInode(const RecordView& row, FileView& file) {
  return row.embedded && row.inode == kInodes && file.Decode(row.data);
}
Status FileSystem::Describe(Reply& reply, Op op, bool direct, bool locate) {
  struct Target {
    RowKey key;         // Stable lookup key until every page has been visited.
    Entry& entry;       // Caller-owned attribute slot.
    std::string& data;  // Destination for a whole-file read.
    Status* status;     // Null for a directory listing, which fails as a unit.
    uint16_t row;       // Position in the unfiltered batch, including redirects.
  };
  std::vector<Target> targets;
  targets.reserve(reply.results.size() + reply.entries.size());
  auto add = [&](Entry& e, std::string& bytes, Status* status, uint16_t row = 0) {
    if (e.inode && Local(e.inode))
      targets.push_back({{e.directory ? kDirectoryTimes : kInodes, NumberKey(e.inode)}, e, bytes, status, row});
  };
  for (size_t i = 0; i < reply.results.size(); ++i) {
    auto& item = reply.results[i];
    if (item.status.ok()) add(item.entry, item.data, &item.status, i);
  }
  for (auto& e : reply.entries) add(e, reply.data, nullptr);
  std::vector<ContentRead> reads;
  Status failure;
  auto describe = [&](size_t i, const RecordView* row) {
    auto& target = targets[i];
    auto& e = target.entry;
    if (e.directory) {
      if (!row && direct && target.status) {
        *target.status = Error(KYTESTORE_NOT_FOUND);
        e = {};
        return;
      }
      Times times;
      if (!row || !row->embedded || row->inode != kDirectoryTimes || !times.DecodeDirectory(row->data))
        failure = Error(KYTESTORE_CORRUPTION);
      else
        times.Describe(e);
      return;
    }
    FileView f;
    if (row && !DecodeInode(*row, f)) {
      failure = Error(KYTESTORE_CORRUPTION);
      return;
    }
    if (!row || !f.nlink) {
      if (!direct || !target.status)
        failure = Error(KYTESTORE_CORRUPTION);
      else {
        e = {};
        *target.status = Error(KYTESTORE_NOT_FOUND);
      }
      return;
    }
    if (f.NonData() && op == Op::Read) {
      (target.status ? *target.status : failure) = Error(KYTESTORE_UNSUPPORTED);
      e = {};
      return;
    }
    e.symlink = f.symlink;
    e.special = f.special;
    e.size = f.size;
    e.nlink = f.nlink;
    f.times.Describe(e);
    if (op != Op::Read) return;
    if (e.size > kMaxFileBytes) {
      e = {};
      (target.status ? *target.status : failure) = Error(KYTESTORE_REQUEST_TOO_LARGE);
    } else if (f.first.length) {
      auto p = f.first.At(0);
      if (locate)
        data_.Locate(reply, target.row, e.size, {p, &target.data, 0, 0, p.length == e.size ? 0u : p.length});
      else
        reads.push_back({p, &target.data});
    } else
      target.data = f.small;
  };
  auto s = ProbeRows(
      journal_, targets.size(), [&](size_t i) -> const RowKey& { return targets[i].key; }, describe);
  if (!s.ok()) return s;
  if (!failure.ok()) return failure;
  if (op != Op::Read) return {};
  if (locate) {
    // Page probes may run in physical order. Restore row order for FIFO splitting.
    std::sort(reply.extents.begin(), reply.extents.end(), [](auto& a, auto& b) { return a.row < b.row; });
    size_t next = 0;
    for (size_t i = 0; i < reply.results.size(); ++i) {
      if (next < reply.extents.size() && reply.extents[next].row == i) {
        ++next;
      } else if (auto& item = reply.results[i]; item.status.ok()) {
        item.data.resize(item.entry.size, 0);
      }
    }
    return {};
  }
  s = data_.Read(reads);
  if (s.ok())
    for (auto& item : reply.results)
      if (item.status.ok()) item.data.resize(item.entry.size, 0);
  return s;
}
Status FileSystem::ReadGroup(std::span<const Request* const> requests, Reply& out) {
  if (intents_.Global()) return Error(KYTESTORE_BUSY);
  if (!requests.empty() && requests.front()->op == Op::PRead) return ReadRanges(requests, out);
  if (!requests.empty() && requests.front()->op == Op::ReadRanges) return RangeBatch(requests, out);
  auto s = ReadNames(requests, out);
  if (!s.ok() || requests.front()->limit == kLookupIdentity) return s;
  return Describe(out, requests.front()->op, false, requests.front()->locate);
}
Status FileSystem::ReadNames(std::span<const Request* const> requests, Reply& out) {
  auto s = Directory::ReadGroup(requests, out);
  if (!s.ok()) return s;
  if (intents_.NamePending(requests.front()->parent)) {
    size_t i = 0;
    auto check = [&](const std::string& name) {
      if (intents_.NamePending(requests.front()->parent, &name)) out.results[i] = {Error(KYTESTORE_BUSY), {}, {}};
      ++i;
    };
    for (auto* request : requests) {
      if (request->batch.empty())
        check(request->name);
      else
        for (const auto& row : request->batch) check(row.name);
    }
  }
  return {};
}
Status FileSystem::Single(const Request& r, Reply& out) {
  // A mount pin and all writers acquired through it must belong to a
  // registered SDK. CheckOpen below verifies the pin before CheckWriters
  // and Grant in the same shard FIFO turn.
  if (r.op == Op::OpenFile && (r.token || (r.limit & kOpenWritePin)) && !r.sender)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!r.direct && intents_.NamePending(r.parent, &r.name)) return Error(KYTESTORE_BUSY);
  auto access = Mutates(r.op) ? Tables::Access::Edit : Tables::Access::Point;
  if (r.op == Op::PRead && r.limit > kMaxFileBytes) access = Tables::Access::Scan;
  Tables t(journal_, access, Mutates(r.op) ? Now() : 0);
  Files files(t, data_, config_.inlined_filesize_upper_limit);
  Inode id = r.parent;
  auto directory = [&](Inode dir) -> Status {
    if (r.op == Op::SetTimes && Local(dir)) {
      if (IsStriped(dir)) return Error(KYTESTORE_UNSUPPORTED);
      auto s = UpdateDirectoryTime(t, dir, r.destination);
      return s.ok() ? t.Stage(config_.capacity) : s;
    }
    out.entries.push_back({r.name, dir, true, 0});
    return Describe(out, Op::Lookup);
  };
  if (r.direct && r.limit && (r.op == Op::SetTimes || r.op == Op::Lookup)) {
    if (!parents_.Contains(id)) return Error(KYTESTORE_NOT_FOUND);
    return directory(id);
  }
  if (!r.direct) {
    if (!parents_.Contains(r.parent)) return Error(KYTESTORE_NOT_FOUND);
    Record entry;
    if (r.op == Op::OpenFile && (r.limit & kOpenCreate)) {
      // Only an absent row permits creation. Propagate any failure to load
      // its page, and reuse the loaded leaf for the insert. Exclusivity is
      // decided here even if the inode now lives on a different shard.
      const Record* row;
      auto s = t.Fetch(r.parent, Key(r.name), row);
      if (!s.ok()) return s;
      if (!row) return CreateAndOpen(t, r, out);
      if (r.limit & kOpenExclusive) return Error(KYTESTORE_ALREADY_EXISTS);
      if (r.limit & kOpenReplace) {
        if (row->directory) return Error(KYTESTORE_INVALID_ARGUMENT);
        // Dropping a foreign link would need a coordinated create transaction. Do not
        // redirect this request to the old inode or fall back to in-place truncation.
        if (!Local(row->inode)) return Error(KYTESTORE_UNSUPPORTED);
        s = CheckWriters(t, row->inode, r.limit);
        if (!s.ok()) return s;
        s = DropLink(t, row->inode);
        return s.ok() ? CreateAndOpen(t, r, out) : s;
      }
      entry = *row;
    } else {
      auto s = t.Find(r.parent, Key(r.name), entry);
      if (!s.ok()) return s;
    }
    // Check the name before a redirect. A stale recovery must never follow a replacement inode.
    if (r.op == Op::RecoverLease && entry.inode != r.destination) return Error(KYTESTORE_CONFLICT);
    if (r.op == Op::Lookup && r.limit == kLookupIdentity) {
      out.entries.push_back(entry.Describe(r.name));
      return {};
    }
    if (entry.directory) {
      if (r.op != Op::Lookup && r.op != Op::SetTimes)
        return Error(IsStriped(entry.inode) && r.op == Op::Write ? KYTESTORE_UNSUPPORTED : KYTESTORE_INVALID_ARGUMENT);
      return directory(entry.inode);
    }
    id = entry.inode;
    if (static_cast<uint16_t>(id) != config_.shard) {
      out.entries.push_back({r.name, id, false, 0});
      return {};
    }
  }
  if (r.token) {
    if ((r.op == Op::PRead || r.op == Op::Lookup || r.op == Op::SeekExtent) && !readers_.Deadline(id, r.token)) {
      // Both keys are known before the first read. A gather still checks
      // the lease before using any address from the inode.
      auto inode = NumberKey(id);
      RowKey token{kOpenFiles, NumberKey(id, r.token)};
      auto s = t.Prefetch(kInodes, {&inode, 1}, {&token, 1});
      if (!s.ok()) return s;
    }
    auto check = CheckOpen(t, id, r.token, r.sender);
    if (!check.ok()) return check;
    // A surviving token pins the inode through unlink. Renewal edits just the
    // lease. Close inspects the inode once, after removing this token.
    if (r.op == Op::RenewFile) return UpdateLease(t, id, r.token, r.sender);
    if (r.op == Op::CloseFile) return ReleaseLease(t, id, r.token);
  } else if (r.op == Op::Write || r.op == Op::Append || r.op == Op::PWrite || r.op == Op::Truncate) {
    // A live writable token already passed admission. Path writes and
    // redirected writes have no such proof and must check the inode here.
    auto s = CheckWriters(t, id);
    if (!s.ok()) return s;
  }
  if (r.op == Op::Write) {
    const Files::Contents input{id, r.data};
    FileView original;
    auto s = files.PrepareReplacement(id, original);
    if (s.ok()) s = files.Assign({&input, 1}, Op::Write, {&original, 1});
    return s.ok() ? t.Stage(config_.capacity) : s;
  }
  if (r.op == Op::Lookup && !r.token) {
    // A point Stat needs only EOF and link state. Decode inline bytes in place,
    // just as for a batched lookup. Never copy them or open a Data Blob here.
    return ProbeRow(journal_, kInodes, NumberKey(id), [&](const RecordView& row) {
      FileView file;
      if (!DecodeInode(row, file)) return Error(KYTESTORE_CORRUPTION);
      if (!file.nlink) return Error(KYTESTORE_NOT_FOUND);
      out.entries.push_back({r.name, id, false, file.size, file.nlink});
      out.entries.back().symlink = file.symlink;
      out.entries.back().special = file.special;
      file.times.Describe(out.entries.back());
      return Status{};
    });
  }
  File file;
  auto s = files.Load(id, file);
  if (!s.ok()) return s;
  if (!file.nlink && !r.token) return Error(KYTESTORE_NOT_FOUND);
  if (r.op == Op::ReadLink) {
    // A name may have been rebound between FUSE LOOKUP and READLINK. Only
    // the inode owner may supply the target for the original lookup.
    if (r.destination && id != r.destination) return Error(KYTESTORE_CLOSED);
    if (!file.symlink) return Error(KYTESTORE_INVALID_ARGUMENT);
    out.data = std::move(file.small);
    return {};
  }
  if (file.NonData()) return Error(KYTESTORE_UNSUPPORTED);
  if (WriterLeaseOp(r.op)) return InspectWriters(t, id, r, out);
  if (r.op == Op::Lookup) {
    // An open lease still pins this identity after replacement or unlink.
    out.entries.push_back({r.name, id, false, file.size, file.nlink});
    file.times.Describe(out.entries.back());
    return {};
  }
  if (r.op == Op::OpenFile) {
    s = CheckWriters(t, id, r.limit);
    if (!s.ok()) return s;
    if (r.limit & kOpenTruncate) {
      s = files.Resize(id, file, 0);
      if (!s.ok()) return s;
    }
    if (r.limit & kOpenInfo) {
      // No second name walk. Resolve all fallible metadata before pinning
      // this inode. A remote name only redirects to this owner.
      Entry info{{}, id, false, file.size, file.nlink};
      file.times.Describe(info);
      std::string header;
      if (r.limit & kOpenAttributes) {
        s = AttributeHeader(t, id, false, header);
        if (!s.ok()) return s;
      }
      auto image = EncodeOpenInfo(info, header);
      if (r.limit & kOpenLayout) image += OpenLayout::Encode(file.small, file.first);
      s = Grant(t, id, journal_.Next(), r.limit, out, r.sender);
      if (s.ok()) out.data += image;
      return s;
    }
    // This edit already loaded the inode. Return its EOF without a second
    // descriptor lookup or a race with another appender after lease creation.
    return Grant(t, id, journal_.Next(), r.limit, out, r.sender,
                 (r.limit & kOpenAtEnd) ? std::optional(file.size) : std::nullopt);
  }
  switch (r.op) {
    case Op::Read:
      if (file.size > kMaxFileBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
      return files.Read(id, file, 0, file.size, out.data, r.locate ? &out : nullptr);
    case Op::PRead:
      return files.Read(id, file, r.destination, r.limit, out.data, r.locate ? &out : nullptr);
    case Op::SeekExtent: {
      if (r.destination >= file.size) return Error(KYTESTORE_NOT_FOUND);
      const bool data = r.limit == kSeekData;
      uint64_t found = data ? r.destination : file.size;
      if (file.small.empty()) {
        s = ExtentIndex::Seek(journal_, id, file.first, file.size, r.destination, data, found);
        if (!s.ok()) return s;
      }
      // Return EOF from this same owner snapshot for client validation.
      Encoder e;
      e.U64(found);
      e.U64(file.size);
      out.data = std::move(e.bytes);
      return {};
    }
    case Op::PWrite:
      s = r.WriteBatch() ? files.WriteMany(id, file, r.batch) : files.Write(id, file, r.destination, r.Bytes());
      break;
    case Op::Append: {
      Encoder e;
      e.U64(file.size);
      out.data = std::move(e.bytes);
      s = files.Write(id, file, file.size, r.Bytes());
      break;
    }
    case Op::SetTimes:
      file.times.modified = r.destination;
      s = files.Store(id, file);
      break;
    case Op::Truncate:
      if (r.limit == kShrinkOnly && r.destination > file.size) return Error(KYTESTORE_INVALID_ARGUMENT);
      s = files.Resize(id, file, r.destination);
      break;
    case Op::AllocateRange:
      s = files.AllocateRange(id, file, r.destination, Decoder(r.Bytes()).U64(), static_cast<sdk::RangeMode>(r.limit));
      break;
    default:
      return Error(KYTESTORE_INVALID_ARGUMENT);
  }
  return s.ok() ? t.Stage(config_.capacity) : s;
}
Status FileSystem::Batch(const Request& r, Reply& out) {
  const bool many = !r.batch.empty();
  const auto n = many ? r.batch.size() : 1;
  if (!parents_.Contains(r.parent)) {
    if (!many) return Error(KYTESTORE_NOT_FOUND);
    out.results.resize(n);
    for (auto& item : out.results) item.status = Error(KYTESTORE_NOT_FOUND);
    return {};
  }
  Tables t(journal_, Tables::Access::Edit, Now());
  Files files(t, data_, config_.inlined_filesize_upper_limit);
  std::vector<Position> keys;
  keys.reserve(n);
  if (many)
    for (auto& item : r.batch) keys.push_back(Key(item.name));
  else
    keys.push_back(Key(r.name));
  auto s = t.Prefetch(r.parent, keys);
  if (!s.ok()) return s;
  auto next = journal_.Next();
  std::vector<BatchResult> results(n);
  std::vector<Files::Contents> writes;
  std::vector<FileView> originals;
  if (r.op == Op::Write) originals.reserve(n);
  folly::F14ValueMap<Inode, size_t> replaced;
  if (r.op != Op::Unlink) writes.reserve(n);
  if (r.op != Op::Create && many) {
    std::vector<Position> ids;
    ids.reserve(n);
    for (auto& key : keys) {
      const Record* row;
      s = t.Fetch(r.parent, key, row);
      if (!s.ok()) return s;
      if (row && !row->directory && Local(row->inode)) ids.push_back(NumberKey(row->inode));
    }
    s = t.Prefetch(kInodes, ids);
    if (!s.ok()) return s;
  }
  for (size_t i = 0; i < n; ++i) {
    auto& result = results[i];
    const auto bytes = many ? r.batch[i].Bytes() : std::string_view(r.data);
    if (many && r.op != Op::Write && intents_.BlocksItem(r.op, r.parent, r.batch[i].name, bytes)) {
      result.status = Error(KYTESTORE_BUSY);
      continue;
    }
    const Record* row;
    s = t.Fetch(r.parent, keys[i], row);
    if (!s.ok()) return s;
    if (r.op == Op::Create) {
      if (row) {
        result.status = Error(KYTESTORE_ALREADY_EXISTS);
        continue;
      }
      if (next >= kSequenceLimit) {
        result.status = Error(KYTESTORE_NO_SPACE);
        continue;
      }
      auto id = (next++ << 16) | config_.shard;
      writes.push_back({id, bytes});
      s = t.Set(r.parent, keys[i], Record{id, false, {}});
      result.entry = {keys[i].name, id, false, bytes.size(), 1};
      Times::New(t.EditTime()).Describe(result.entry);
    } else {
      if (!row) {
        result.status = Error(KYTESTORE_NOT_FOUND);
        continue;
      }
      if (r.op == Op::Unlink && !bytes.empty() && row->inode != ExpectedInode(bytes)) {
        result.status = Error(KYTESTORE_CONFLICT);
        continue;
      }
      if (row->directory) {
        result.status = Error(IsStriped(row->inode) ? KYTESTORE_UNSUPPORTED : KYTESTORE_INVALID_ARGUMENT);
        continue;
      }
      auto id = row->inode;
      if (static_cast<uint16_t>(id) != config_.shard) {
        if (r.op == Op::Unlink)
          result.status = Error(KYTESTORE_UNSUPPORTED);
        else
          result.entry = {keys[i].name, id, false, 0};
        continue;
      }
      if (r.op == Op::Unlink) {
        s = DropLink(t, id);
        if (s.code == KYTESTORE_BUSY) {
          result.status = s;
          continue;
        }
        if (s.ok()) s = t.Set(r.parent, keys[i], std::nullopt);
      } else {
        s = CheckWriters(t, id);
        if (s.code == KYTESTORE_BUSY) {
          result.status = s;
          continue;
        }
        if (!s.ok()) return s;
        // All rows in this edit are whole-file overwrites. A repeated
        // destination has no intervening reader, so store only its last value.
        if (auto pos = replaced.find(id); pos != replaced.end()) {
          writes[pos->second].bytes = bytes;
          continue;
        }
        // A link rejects only its own row, even if an unrelated SDK's
        // replacement shares this owner's batch. The inode is prefetched.
        FileView old;
        s = files.PrepareReplacement(id, old);
        if (s.code == KYTESTORE_UNSUPPORTED) {
          result.status = s;
          continue;
        }
        if (!s.ok()) return s;
        replaced.emplace(id, writes.size());
        originals.push_back(old);
        writes.push_back({id, bytes});
      }
    }
    if (!s.ok()) return s;
  }
  if (!writes.empty()) {
    s = files.Assign(writes, r.op, originals);
    if (!s.ok()) return s;
  }
  s = t.Stage(config_.capacity);
  if (!s.ok()) return s;
  journal_.AdvanceTo(next);
  if (many)
    out.results = std::move(results);
  else {
    auto& item = results.front();
    if (item.entry.inode) out.entries.push_back(std::move(item.entry));
    return item.status;
  }
  return {};
}
Status FileSystem::EditDirectory(const Request& r, Reply& out) {
  if (!parents_.Contains(r.parent)) return Error(KYTESTORE_NOT_FOUND);
  if (r.op == Op::CheckDirectory) return {};
  if (r.op != Op::Rmdir && r.op != Op::Mkdir && r.op != Op::MkdirStriped && r.op != Op::Symlink && r.op != Op::MakeNode)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  Tables t(journal_, Tables::Access::Edit, Now());
  const Record* row;
  auto key = Key(r.name);
  auto s = t.Fetch(r.parent, key, row);
  if (!s.ok()) return s;
  if (r.op == Op::Rmdir) {
    if (!row) return Error(KYTESTORE_NOT_FOUND);
    auto id = row->inode;
    if (!r.data.empty() && id != ExpectedInode(r.data)) return Error(KYTESTORE_CONFLICT);
    if (!row->directory) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!Local(id) || IsStriped(id) || intents_.Draining(id)) return Error(KYTESTORE_UNSUPPORTED);
    if (intents_.ParentInUse(id)) return Error(KYTESTORE_BUSY);
    if (auto empty = RequireEmpty(id); !empty.ok()) return empty;
    s = t.Drop(kDirectoryTimes, id);
    if (s.ok()) s = t.Set(r.parent, std::move(key), std::nullopt);
    if (s.ok()) s = t.Stage(config_.capacity);
    if (s.ok()) parents_.Erase(id);
    return s;
  }
  if (row) return Error(KYTESTORE_ALREADY_EXISTS);
  auto sequence = journal_.Next();
  const bool striped = r.op == Op::MkdirStriped;
  if (striped) {
    auto count = config_.options.shard_count;
    sequence = StripedSequence(sequence, count, r.stripe_count ? r.stripe_count : count);
  }
  if (sequence >= kSequenceLimit) return Error(KYTESTORE_NO_SPACE);
  auto id = (sequence << 16) | config_.shard | (striped ? kStriped : 0);
  const auto times = Times::New(t.EditTime());
  if (r.op == Op::MakeNode) {
    FileView file{};
    file.times = times;
    file.special = {static_cast<sdk::NodeKind>(r.limit), static_cast<uint32_t>(r.destination)};
    s = InitialAttributes(t, id, r.Bytes());
    if (s.ok()) s = t.Put(kInodes, id, 0, file.Encode());
    if (s.ok()) s = t.Set(r.parent, std::move(key), Record{id, false, {}});
    if (s.ok()) s = t.Stage(config_.capacity);
    if (!s.ok()) return s;
    journal_.AdvanceTo(sequence + 1);
    out.entries.push_back({r.name, id, false, 0, 1});
    out.entries.back().special = file.special;
    times.Describe(out.entries.back());
    return {};
  }
  if (r.op == Op::Symlink) {
    if (!config_.symbolic_links) return Error(KYTESTORE_UNSUPPORTED);
    // Publish the name and the complete target in a single ordinary WAL edit.
    // Targets are opaque, may dangle, and never allocate a data extent.
    FileView link{r.Bytes().size(), times, r.Bytes(), {}, 1, true};
    if (r.limit == kSymlinkOwner) {
      s = InitialAttributes(t, id,
                            attributes::Creation({0777, uint32_t(r.destination >> 32), uint32_t(r.destination)}));
      if (!s.ok()) return s;
    }
    s = t.Put(kInodes, id, 0, link.Encode());
    if (s.ok()) s = t.Set(r.parent, std::move(key), Record{id, false, {}});
    if (s.ok()) s = t.Stage(config_.capacity);
    if (!s.ok()) return s;
    journal_.AdvanceTo(sequence + 1);
    out.entries.push_back({r.name, id, false, link.size, 1});
    out.entries.back().symlink = true;
    times.Describe(out.entries.back());
    return {};
  }
  s = t.Put(kDirectoryTimes, id, 0, times.EncodeDirectory());
  if (s.ok()) s = InitialAttributes(t, id, r.Bytes());
  if (s.ok()) s = t.Set(r.parent, std::move(key), Record{id, true, {}});
  if (s.ok()) s = t.Stage(config_.capacity);
  if (!s.ok()) return s;
  journal_.AdvanceTo(sequence + 1);
  if (!parents_.Insert(id, r.parent)) return Error(KYTESTORE_CORRUPTION);
  out.entries.push_back({r.name, id, true, 0});
  times.Describe(out.entries.back());
  return {};
}
Status FileSystem::Apply(const Request& r, Reply& out, ChangedInodes* published) {
  if (r.op == Op::Transaction) return Participate(r, out);
  if (BlockedByGlobalEdit(r.op)) return Error(KYTESTORE_BUSY);
  if (r.op == Op::Maintain || r.op == Op::AllocateData) {
    auto now = Now();
    if (journal_.blobs.Expire(now)) data_.ReconsiderGarbage();
  }
  if (r.op == Op::Maintain) return Maintain(r.limit != 0, out, published);
  if (r.op == Op::ReadRanges) {
    const Request* one = &r;
    return RangeBatch({&one, 1}, out);
  }
  auto valid = Validate(r, config_.shard, config_.options.shard_count);
  if (!valid.ok()) return valid;
  if (DataOperation(r.op)) return DataRequest(r, out, published);
  if ((Mutates(r.op) || r.op == Op::CheckDirectory) && intents_.Blocks(r)) return Error(KYTESTORE_BUSY);
  if (r.op == Op::StatNode) return StatNode(r, out);
  if (r.op == Op::GetLock || r.op == Op::SetLock) return LockFile(r, out);
  if (r.op == Op::GetAttributes || r.op == Op::SetAttributes || r.op == Op::DirectoryActivity)
    return Attributes(r, out);
  if (r.op == Op::SyncTokens) return {};  // The FIFO leader stamps the committed group.
  if (r.op == Op::RenewFile && !r.batch.empty()) return RenewBatch(r, out);
  if (r.op == Op::CloseFile && !r.batch.empty()) {
    // Validate checked the entire batch before any pin is removed. Only a
    // volatile reader can be retired here. Never touch durable descriptions
    // (including a reader promoted by a lock) or an orphan marker.
    out.results.resize(r.batch.size());
    const auto now = Now();
    for (size_t i = 0; i < r.batch.size(); ++i) {
      OpenToken h;
      DecodeHandle(r.batch[i].name, h);
      if (readers_.Deadline(h.inode, h.token) > now)
        readers_.Remove(h.inode, h.token);
      else
        out.results[i].status = Error(KYTESTORE_CLOSED);
    }
    return {};
  }
  if (r.direct && !r.batch.empty() && !r.WriteBatch()) {
    for (auto& item : r.batch) {
      Decoder d(item.name);
      out.results.push_back({{}, Entry{"", d.U64(), item.name.size() == 9, 0}, {}});
    }
    return Describe(out, r.op, true, r.locate);
  }
  if (r.op == Op::Stats) {
    auto sample = journal_.Counters();
    sample.file_count = journal_.inodes.files;
    sample.directory_count = parents_.Links().size() - (config_.shard != 0);
    sample.user_bytes = std::min<__uint128_t>(UINT64_MAX, journal_.inodes.bytes);
    sample.data_ready = journal_.blobs.Ready();
    sample.data_writing = journal_.blobs.writing.size();
    for (const auto& [id, grant] : journal_.blobs.writing) sample.data_unpublished += !grant.end;
    out.data = EncodeStats(sample);
    return {};
  }
  if (r.op == Op::List) {
    // An empty index is also the on-disk state of a removed directory.
    if (!parents_.Contains(r.parent)) return Error(KYTESTORE_NOT_FOUND);
    if (intents_.NamePending(r.parent)) return Error(KYTESTORE_BUSY);
    auto s = List(r, out);
    if (s.ok()) s = Describe(out, Op::Lookup);
    return s.ok() && (r.limit & kListWithAttributes) ? ListAttributes(out) : s;
  }
  if (r.op == Op::Link) return Link(r);
  if (IsRename(r.op)) return Rename(r, out);
  if (!r.batch.empty() && (r.op == Op::Lookup || r.op == Op::Read)) {
    const Request* req = &r;
    return ReadGroup({&req, 1}, out);
  }
  auto mark = data_.Save();
  Status s;
  if (r.op == Op::Create || r.op == Op::Unlink || (!r.batch.empty() && r.op == Op::Write))
    s = Batch(r, out);
  else if (r.op == Op::Ingest)
    s = Ingest(r, out);
  else if (Addressable(r.op))
    s = Single(r, out);
  else
    return EditDirectory(r, out);
  if (!s.ok()) data_.Rollback(mark);
  return s;
}
}  // namespace neofs
