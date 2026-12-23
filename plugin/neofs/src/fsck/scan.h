#pragma once

#include "fsck/replay.h"
#include "index/files.h"

namespace neofs::fsck {
// These tables are ordered by (type, inode or resource, subkey). Resume
// from the entire key so a page boundary within one inode cannot skip rows.
Status Scan(Journal& journal, Inode table, auto visit) {
  Position after;
  for (;;) {
    ScanRows rows;
    if (auto s = journal.Rows().Scan(table, after, kScanRows, rows, true); !s.ok()) return s;
    for (auto& [key, row] : rows) {
      if (!NumericKey(key.name) || !row.embedded) return Corrupt();
      if (auto s = visit(key.rank, NumberAt(key.name, 9), row.data); !s.ok()) return s;
    }
    if (rows.size() < kScanRows) return {};
    after = rows.rbegin()->first;
  }
}

class Namespace {
 public:
  Namespace(Report& out, uint64_t limit) : out_(out), limit_(limit) {}
  Status Collect(Journal&, const Config&, const Parents&);
  Status Verify();

 private:
  struct Node {
    Inode parent = 0;   // Parent recorded at the directory home.
    Inode binding = 0;  // Independently observed parent of its only name.
    uint64_t refs = 0;
    uint32_t nlink = 0;
    bool file = false;
    bool directory = false;
    bool times = false;
    bool pinned = false;
    bool retired = false;
    bool writer = false;
    bool upload = false;
    bool checking = false;
    bool reached = false;
  };
  Status Mark(Inode id, bool directory, auto update) {
    out_.inode = id;
    if (!Sequence(id) || (!directory && IsStriped(id))) return Corrupt();
    if (nodes_.size() >= limit_ && !nodes_.contains(id))
      return {KYTESTORE_NO_SPACE, "increase the inode census budget"};
    auto& n = nodes_[id];
    if (directory) n.directory = true;
    if (n.directory && (!directory || n.file)) return Corrupt();
    return update(n);
  }
  Status Pins(Journal&);
  Report& out_;
  const uint64_t limit_;
  std::map<Inode, Node> nodes_;
};

Status VerifyData(Source&, ReplayBackend&, Journal&, const Config&, Report&);
Status Transactions(Journal&, const Config&, Report&);
}  // namespace neofs::fsck
