#include "format/attributes.h"
#include "owner.h"

namespace neofs::test {
static void LinkImages() {
  File f;
  f.size = sdk::kMaxSymlinkBytes;
  f.small.assign(f.size, 'x');
  f.symlink = true;
  f.times = {123, 456};
  f.nlink = UINT32_MAX;
  auto bytes = f.Encode();
  CHECK(bytes.size() <= MetadataLimit(kInodes));
  FileView decoded;
  CHECK(decoded.Decode(bytes) && decoded.symlink && decoded.small == f.small && decoded.nlink == UINT32_MAX);
  CHECK(!decoded.Decode(bytes + "x"));
  CHECK(!decoded.Decode(std::string_view(bytes).substr(0, bytes.size() - 1)));
  bytes.back() = 0;
  CHECK(!decoded.Decode(bytes));
  f.nlink = 0;
  CHECK(!decoded.Decode(f.Encode()));
  f.nlink = 1;
  f.small += 'x';
  ++f.size;
  CHECK(!decoded.Decode(f.Encode()));
  // An ordinary user file with the same bytes can never turn into a link.
  f.symlink = false;
  f.small = "target";
  f.size = f.small.size();
  CHECK(decoded.Decode(f.Encode()) && !decoded.symlink);
}

static void Lifecycle() {
  Owner owner;
  owner.Call({Op::Create, kRoot, "original", 0, "preserved"});
  owner.Call({Op::ReadLink, kRoot, "original"}, KYTESTORE_INVALID_ARGUMENT);
  owner.Call({Op::Symlink, kRoot, "a", 0, ""}, KYTESTORE_INVALID_ARGUMENT);
  owner.Call({Op::Symlink, kRoot, "a", 0, std::string("x\0y", 3)}, KYTESTORE_INVALID_ARGUMENT);
  owner.Call({Op::Symlink, kRoot, "a", 0, std::string(sdk::kMaxSymlinkBytes + 1, 't')}, KYTESTORE_INVALID_ARGUMENT);
  owner.Call({Op::Symlink, kRoot, "original", 0, "dst"}, KYTESTORE_ALREADY_EXISTS);
  const auto link = owner.Call({Op::Symlink, kRoot, "a", 0, "../not/here"}).entries.at(0);
  CHECK(link.symlink && !link.directory && link.size == 11 && link.nlink == 1);
  CHECK(owner.Stat("a").symlink);
  owner.Call({Op::Link, kRoot, "a", kRoot, "alias"});
  CHECK(owner.Stat("alias").nlink == 2);
  owner.Call({Op::Rename, kRoot, "a", kRoot, "moved"});
  owner.Call({Op::Unlink, kRoot, "alias"});
  const std::string longest(sdk::kMaxSymlinkBytes, 't');
  owner.Call({Op::Symlink, kRoot, "long", 0, longest});
  owner.Restart();
  CHECK(owner.Call({Op::ReadLink, kRoot, "long"}).data == longest);
  CHECK(owner.Call({Op::ReadLink, kRoot, "moved", link.inode}).data == "../not/here");
  owner.Call({Op::ReadLink, kRoot, "moved", link.inode + 65536}, KYTESTORE_CLOSED);
  for (auto op : {Op::OpenFile, Op::Read, Op::Truncate}) owner.Call({op, kRoot, "moved"}, KYTESTORE_UNSUPPORTED);
  for (auto op : {Op::Write, Op::Append, Op::PWrite})
    owner.Call({op, kRoot, "moved", 0, "other"}, KYTESTORE_UNSUPPORTED);
  Request lookup{Op::Lookup, kRoot};
  lookup.batch = {{"moved"}, {"original"}};
  auto result = owner.Call(lookup);
  CHECK(result.results.at(0).entry.symlink && !result.results.at(1).entry.symlink);
  lookup.op = Op::Read;
  result = owner.Call(lookup);
  CHECK(result.results.at(0).status.code == KYTESTORE_UNSUPPORTED && result.results.at(1).data == "preserved");
  owner.Call({Op::Create, kRoot, "other", 0, "before"});
  Request write{Op::Write, kRoot};
  write.batch = {{"moved", "damaged"}, {"other", "updated"}, {"moved", "again"}, {"other", "last"}};
  result = owner.Call(write);
  for (size_t i : {0, 2}) CHECK(result.results.at(i).status.code == KYTESTORE_UNSUPPORTED);
  for (size_t i : {1, 3}) OK(result.results.at(i).status);
  CHECK(owner.Call({Op::Read, kRoot, "other"}).data == "last");
  CHECK(owner.Call({Op::ReadLink, kRoot, "moved"}).data == "../not/here");
  owner.Call({Op::Unlink, kRoot, "moved"});
  owner.Call({Op::Symlink, kRoot, "moved", 0, "original"});
  owner.Call({Op::ReadLink, kRoot, "moved", link.inode}, KYTESTORE_CLOSED);
  owner.Call({Op::Unlink, kRoot, "moved"});
  // A recently fenced owner may have cached data handles but never
  // descriptors for symlinks or special nodes. Neither admits nlink=0.
  owner.fs->DrainPreviousMappings();
  owner.Call({Op::Unlink, kRoot, "long"});
  owner.Restart();
  CHECK(owner.Call({Op::Read, kRoot, "original"}).data == "preserved");
  owner.config.symbolic_links = false;
  owner.Restart();
  owner.Call({Op::Symlink, kRoot, "old", 0, "original"}, KYTESTORE_UNSUPPORTED);
  owner.Call({Op::Create, kRoot, "old"});
}
static void SpecialFiles() {
  Owner owner;
  for (auto kind : {NodeKind::kFifo, NodeKind::kSocket, NodeKind::kBlock, NodeKind::kCharacter}) {
    const SpecialNode spec{kind, (kind == NodeKind::kBlock || kind == NodeKind::kCharacter) ? 0xabcde123u : 0u};
    auto args = Request{
        Op::MakeNode, kRoot, "node", spec.device, attributes::Creation({0644, 1, 2}), static_cast<uint32_t>(kind)};
    auto created = owner.Call(args).entries.front();
    CHECK(created.special == spec && !created.symlink && !created.directory && !created.size);
    owner.Call(args, KYTESTORE_ALREADY_EXISTS);
    owner.Call({Op::Read, kRoot, "node"}, KYTESTORE_UNSUPPORTED);
    owner.Call({Op::OpenFile, kRoot, "node"}, KYTESTORE_UNSUPPORTED);
    owner.Call({Op::Write, kRoot, "node", 0, "misplaced"}, KYTESTORE_UNSUPPORTED);
    owner.Call({Op::Link, kRoot, "node", kRoot, "alias"});
    owner.Call({Op::Unlink, kRoot, "node"});
    owner.Restart();
    auto after = owner.Stat("alias");
    CHECK(after.special == spec && after.inode == created.inode && after.nlink == 1);
    owner.fs->DrainPreviousMappings();
    owner.Call({Op::Unlink, kRoot, "alias"});
    auto invalid = args;
    invalid.destination = UINT64_MAX;
    owner.Call(invalid, KYTESTORE_INVALID_ARGUMENT);
    invalid = args;
    invalid.limit = 257;
    owner.Call(invalid, KYTESTORE_INVALID_ARGUMENT);
  }
  File f;
  f.times = {123, 234};
  f.special = {NodeKind::kFifo, 0};
  FileView v;
  CHECK(v.Decode(f.Encode()) && v.special == f.special && v.NonData());
  f.special.device = 1;
  CHECK(!v.Decode(f.Encode()));
  f.special = {NodeKind::kSocket, 0};
  f.size = 1;
  CHECK(!v.Decode(f.Encode()));
}
}  // namespace neofs::test

int main() {
  neofs::test::SpecialFiles();
  neofs::test::LinkImages();
  neofs::test::Lifecycle();
}
