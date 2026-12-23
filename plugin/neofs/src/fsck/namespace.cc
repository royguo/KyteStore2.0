#include "fsck/scan.h"
#include "index/directory_transaction/intents.h"
#include "index/lease_record.h"

namespace neofs::fsck {
Status Transactions(Journal& journal, const Config& config, Report& report) {
  const auto count = config.options.shard_count;
  using namespace directory_transaction;
  return Scan(journal, kTransactions, [&](uint64_t family, uint64_t key, std::string_view bytes) {
    if (family == kParticipant) {
      Receipt receipt;
      if (!receipt.Decode(bytes, count) || EditSlot(receipt.serial) != key ||
          (receipt.intent.serial && !receipt.intent.Participates(config.shard, count)))
        return Corrupt();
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
      uint64_t deadline = 0, peer = 0;
      if (auto s = Expiration(bytes, deadline, !token, &peer); !s.ok()) return s;
      if (!token) {
        if (n.nlink) return Corrupt();
        n.upload = true;
      } else {
        const auto sequence = token & ~(kReadOnlyPin | kSingleWriterToken);
        if (!sequence || sequence >= journal.Next() || n.upload) return Corrupt();
        if (token & kSingleWriterToken) {
          if (n.writer || (token & kReadOnlyPin)) return Corrupt();
          n.writer = true;
        } else if (peer) {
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
