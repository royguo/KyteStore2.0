#include "format/attributes.h"
#include "fsck/scan.h"
#include "index/advisory_locks.h"
#include "index/lease_record.h"
#include "transaction/participant.h"

namespace neofs::fsck {
Status Transactions(Journal& journal, const Config& config, Report& report) {
  const auto count = config.options.shard_count;
  using namespace transaction;
  return Scan(journal, kTransactions, [&](uint64_t family, uint64_t key, std::string_view bytes) {
    if (family == kParticipant) {
      Receipt receipt;
      if (!receipt.Restore(key, bytes, config)) return Corrupt();
      if (receipt.lock != Lock::Released) ++report.transactions;
    } else {
      NamespaceEdit edit;
      if (!edit.Decode(bytes, count)) return Corrupt();
      if (family == kDecision) {
        if (config.shard || key != EditSlot(edit.serial)) return Corrupt();
        if (edit.state != Decision::Idle) ++report.transactions;
      } else {
        if (family != kFrozen || edit.state != Decision::Committed || edit.edit.op != Op::FreezeDirectory ||
            edit.source != key || !edit.Participates(config.shard, count))
          return Corrupt();
        ++report.transactions;
      }
    }
    return Status{};
  });
}

Status Namespace::Pins(Journal& journal) {
  return Scan(journal, kOpenFiles, [&](Inode id, uint64_t token, std::string_view bytes) {
    return Mark(id, false, [&](Node& n) {
      if (!n.file || n.retired || static_cast<uint16_t>(id) != out_.shard) return Corrupt();
      if (token == kOrphanPin) {
        if (n.nlink || n.upload || bytes != kOrphanValue) return Corrupt();
        n.pinned = true;
        return Status{};
      }
      uint64_t deadline = 0, peer = 0;
      if (auto s = Expiration(bytes, deadline, !token, &peer); !s.ok()) return s;
      if (!token) {
        if (n.nlink) return Corrupt();
        n.upload = true;
      } else {
        const auto sequence = IsWritePin(token) ? token & ~kWritePin : token & ~(kReadOnlyPin | kSingleWriterToken);
        if (!sequence || sequence >= journal.Next() || n.upload) return Corrupt();
        if (token & kSingleWriterToken) {
          if (n.writer || (token & kReadOnlyPin)) return Corrupt();
          n.writer = true;
        } else if (IsWritePin(token) != bool(peer)) {
          return Corrupt();
        }
      }
      n.pinned = true;
      return Status{};
    });
  });
}

Status Namespace::Collect(Journal& journal, const Config& config, const Parents& parents) {
  out_.stage = "directory_home";
  for (auto [id, parent] : parents.Links()) {
    if (id == kRoot) continue;
    auto s = Mark(id, true, [&](Node& n) {
      if (n.parent) return Corrupt();
      n.parent = parent;
      ++out_.directories;
      return Status{};
    });
    if (!s.ok()) return s;
  }
  auto s = Scan(journal, kDirectoryTimes, [&](Inode id, uint64_t sub, std::string_view bytes) {
    return Mark(id, true, [&](Node& n) {
      Times times;
      if (sub || !n.parent || static_cast<uint16_t>(id) != config.shard || !times.DecodeDirectory(bytes))
        return Corrupt();
      n.times = true;
      return Status{};
    });
  });
  if (!s.ok()) return s;
  out_.stage = "file_inode";
  s = Scan(journal, kInodes, [&](Inode id, uint64_t sub, std::string_view bytes) {
    return Mark(id, false, [&](Node& n) {
      FileView file;
      if (sub || n.file || !file.Decode(bytes)) return Corrupt();
      n.file = true;
      n.nlink = file.nlink;
      ++out_.files;
      return Status{};
    });
  });
  if (!s.ok()) return s;
  out_.stage = "inode_attributes";
  s = Scan(journal, kAttributes, [&](Inode id, uint64_t sub, std::string_view bytes) {
    sdk::InodeAttributes attributes;
    if (sub || !config.inode_attributes || (id == kRoot ? 0 : uint16_t(id)) != config.shard ||
        !attributes::Decode(bytes, attributes) || (!IsStriped(id) && attributes.directory_time_ms >= 0))
      return Corrupt();
    if (id == kRoot) return Status{};
    auto node = nodes_.find(id);
    if (node == nodes_.end() || (!node->second.file && !node->second.times)) return Corrupt();
    return Status{};
  });
  if (!s.ok()) return s;
  out_.stage = "retirement";
  s = Scan(journal, kRetiredFiles, [&](Inode id, uint64_t sub, std::string_view bytes) {
    return Mark(id, false, [&](Node& n) {
      if (sub || !n.file || n.nlink || static_cast<uint16_t>(id) != config.shard) return Corrupt();
      Record row;
      auto status = journal.Rows().Lookup(kInodes, NumberKey(id), row);
      if (!status.ok()) return status;
      Decoder d(bytes);
      FileView f;
      if (!f.Decode(row.data) || d.U64() != f.size || !d.Done()) return Corrupt();
      n.retired = true;
      ++out_.retired;
      return Status{};
    });
  });
  if (!s.ok()) return s;
  out_.stage = "open_file";
  if (auto status = Pins(journal); !status.ok()) return status;
  out_.stage = "directory_activity";
  s = Scan(journal, kDirectoryActivity, [&](Inode id, uint64_t sub, std::string_view bytes) {
    Decoder d(bytes);
    const auto stamp = d.U64();
    if (sub || !config.inode_attributes || !ValidDirectory(id, config.options.shard_count) || !IsStriped(id) ||
        !Placement(id, config.options.shard_count).Contains(config.shard) || !d.Done() || !stamp || stamp > INT64_MAX)
      return Corrupt();
    return id == kRoot ? Status{} : Mark(id, true, [](Node&) { return Status{}; });
  });
  if (!s.ok()) return s;
  out_.stage = "file_locks";
  s = Scan(journal, kFileLocks, [&](Inode id, uint64_t sub, std::string_view bytes) {
    locks::Grants grants;
    if (sub || !config.inode_attributes || IsStriped(id) || uint16_t(id) != config.shard || !grants.Restore(bytes))
      return Corrupt();
    for (const auto& grant : grants.Rows()) {
      Record pin;
      if ((grant.token & kSingleWriterToken) || grant.token == kOrphanPin) return Corrupt();
      auto status = journal.Rows().Lookup(kOpenFiles, NumberKey(id, grant.token), pin);
      if (status.code == KYTESTORE_NOT_FOUND) return Corrupt();
      if (!status.ok()) return status;
    }
    return Status{};
  });
  if (!s.ok()) return s;
  out_.stage = "name_index";
  out_.inode = 0;
  return journal.Rows().VisitBindings([&](Inode parent, const Record& r) {
    ++out_.names;
    if (parent != kRoot) {
      if (auto status = Mark(parent, true, [](Node&) { return Status{}; }); !status.ok()) return status;
    }
    if (static_cast<uint16_t>(r.inode) >= config.options.shard_count) return Corrupt();
    return Mark(r.inode, r.directory, [&](Node& n) {
      if (r.directory) n.binding = parent;
      ++n.refs;
      return Status{};
    });
  });
}

Status Namespace::Verify() {
  out_.stage = "links";
  for (auto& [id, n] : nodes_) {
    out_.inode = id;
    out_.shard = static_cast<uint16_t>(id);
    if (!n.directory) {
      if (!n.file || n.refs != n.nlink || (!n.nlink && !n.pinned && !n.retired))
        return {KYTESTORE_CORRUPTION, "missing inode, link count mismatch or unpinned orphan"};
      continue;
    }
    if (!n.times || !n.parent || n.refs != 1 || n.binding != n.parent)
      return {KYTESTORE_CORRUPTION, "directory parent, binding or timestamps disagree"};
  }
  // No recursion or repeated root walks, even with adversarial directory depth.
  out_.stage = "ancestry";
  for (auto& [id, n] : nodes_) {
    if (!n.directory || n.reached) continue;
    auto cursor = id;
    while (cursor != kRoot) {
      out_.inode = cursor;
      out_.shard = static_cast<uint16_t>(cursor);
      auto it = nodes_.find(cursor);
      if (it == nodes_.end() || !it->second.directory || it->second.checking) return Corrupt();
      if (it->second.reached) break;
      it->second.checking = true;
      cursor = it->second.parent;
    }
    for (cursor = id; cursor != kRoot;) {
      auto& node = nodes_.at(cursor);
      if (node.reached) break;
      node.checking = false;
      node.reached = true;
      cursor = node.parent;
    }
  }
  return {};
}
}  // namespace neofs::fsck
