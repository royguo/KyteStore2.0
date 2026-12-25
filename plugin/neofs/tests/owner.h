#pragma once

#include "index/filesystem.h"
#include "memory.h"

namespace neofs::test {
// Exercise the same request, reply and durability boundaries as a single FIFO.
struct Owner {
  Config config;                   // One shard, with full verification on restart.
  Memory disk;                     // Published heads survive all simulated restarts.
  uint64_t now = 100000;           // Lease clock in milliseconds.
  std::unique_ptr<FileSystem> fs;  // Only volatile state replaced by Restart.
  Owner() {
    config.cache_pages = 0;
    config.verify_on_open = true;
    Restart();
  }
  void Restart() {
    fs.reset();
    fs = std::make_unique<FileSystem>(config, disk, [&] { return now; });
    OK(fs->Open());
  }
  Reply Call(const Request& r, kytestore_status_t expected = KYTESTORE_OK) {
    Request wire;
    CHECK(DecodeRequest(EncodeRequest(r), wire));
    Reply out;
    wire.sender = r.sender;  // Membership is carried by the RPC envelope, never the operation bytes.
    fs->Attach(wire);
    auto s = fs->Apply(wire, out);
    if (s.code != expected)
      std::fprintf(stderr, "op=%d name=%s status=%d expected=%d\n", int(r.op), r.name.c_str(), s.code, expected);
    CHECK(s.code == expected);
    if (s.ok() && Mutates(wire.op)) OK(fs->Commit(1));
    Reply decoded;
    CHECK(DecodeReply(EncodeReply(out, s.code), decoded, BatchLimit(r.op), r.op == Op::ReadRanges, r.locate, 0,
                      r.op == Op::StatNode)
              .code == expected);
    return decoded;
  }
  Entry Stat(std::string name) { return Call({Op::Lookup, kRoot, name}).entries.at(0); }
};
}  // namespace neofs::test
