#include <array>
#include <filesystem>
#include <fstream>

#include "warmup.h"
#include "workload.h"

namespace neofs::sdk::bench {
void Workload::ApiRound(uint32_t round) {
  round_ = round;
  auto& setup = *clients_.front();
  const auto shards = options_.shard_count;
  auto local = std::max(65536u, count_);
  FilesystemInfo format;
  Verify(setup.GetFilesystemInfo(format), "format");
  Phase("GetFilesystemInfo", local, [&](Client& s, size_t) {
    FilesystemInfo info;
    Verify(s.GetFilesystemInfo(info), "format");
    Require(info == format, "filesystem identity");
  });
  Phase("GetClientStats", local,
        [&](Client& s, size_t) { Require(s.GetClientStats().max_calls > 0, "client limits"); });
  Phase("GetDirectoryShards", local, [&](Client& s, size_t) {
    std::vector<uint16_t> result;
    Verify(s.GetDirectoryShards("/", result), "root shards");
    Require(result.size() == shards, "root width");
  });
  Phase("ShardFor", local, [&](Client& s, size_t i) {
    uint16_t shard = 0;
    Verify(s.ShardFor("/", names_[i], shard), "placement");
    Require(shard < shards, "placement bounds");
  });
  std::vector<uint64_t> hashes;
  for (const auto& name : names_) hashes.push_back(DirectoryHash(name));
  Phase("DirectoryHash", local,
        [&](Client&, size_t i) { Require(DirectoryHash(names_[i]) == hashes[i], "stable hash"); });
  Phase("Mkdir", count_, [&](Client& s, size_t i) {
    Entry e;
    Verify(s.Mkdir("/", names_[i], e, DirectoryOptions{1}), "local directory");
    Require(e.directory && !e.IsStriped(), "local layout");
  });
  Phase("Rmdir", count_, [&](Client& s, size_t i) { Verify(s.Rmdir("/", names_[i]), "local removal"); });
  std::vector<DirectoryHandle> created(count_);
  Phase("Mkdir.handle", count_, [&](Client& s, size_t i) {
    Entry e;
    Verify(s.Mkdir("/", names_[i], e, created[i], DirectoryOptions{1}), "create and bind directory");
  });
  Phase("Stat.handle", count_, [&](Client& s, size_t i) {
    DirectoryHandle found;
    FileInfo info;
    Verify(s.Stat("/", names_[i], info, found), "look up and bind directory");
    Require(info.directory && found == created[i], "stable directory binding");
  });
  Phase("Rmdir.handle", count_, [&](Client& s, size_t i) { Verify(s.Rmdir("/", names_[i]), "remove directory"); });
  // Keep the striped directories as the rest of this round's working set.
  auto width = std::min(128u, count_);
  std::vector<Entry> dirs(width);
  const auto prefix = "api-" + std::to_string(round) + "-";
  Phase("Mkdir.layout", width, [&](Client& s, size_t i) {
    Verify(s.Mkdir("/", prefix + names_[i], dirs[i], DirectoryLayout::kStriped), "striped directory");
    Require(dirs[i].directory && dirs[i].IsStriped(), "striped layout");
  });
  Phase("IsStriped", local, [&](Client&, size_t i) { Require(dirs[i % width].IsStriped(), "striped bit"); });
  DirectoryHandle dir;
  const auto path = "/" + dirs.front().name;
  Verify(setup.OpenDir(path, dir), "open dataset");
  Phase("OpenDir", count_, [&](Client& s, size_t) {
    DirectoryHandle opened;
    Verify(s.OpenDir(path, opened), "open directory");
  });
  Phase(
      "FSync.directory", 1, [&](Client& s, size_t) { Verify(s.FSync(dir), "directory barrier"); }, 1, 1);
  Paths(prefix);
  FilesByName(dir);
  Lists(dir);
  FilesByHandle(dir);
  Moves(dir);
  Batches(dir, path);
  Listing empty;
  Verify(setup.ListFiles(dir, "", 1, empty), "final listing");
  Require(empty.entries.empty() && empty.next.empty(), "residual files");
}

// Use local directories to keep renames within one shard. Exclude file path
// construction and setup from the timings, include ancestor resolution.
void Workload::Paths(const std::string& prefix) {
  const unsigned n = std::min(count_, 256u);
  std::vector<std::string> dirs, paths, moved;
  for (unsigned i = 0; i < n; ++i) {
    dirs.push_back("/" + prefix + "path-" + names_[i]);
    paths.push_back(dirs.back() + "/item");
    moved.push_back(dirs.back() + "/moved");
  }
  Phase("Mkdir.path", n, [&](Client& s, size_t i) {
    Entry e;
    Verify(s.Mkdir(dirs[i], e), "create parent");
  });
  std::vector<std::string> temp_dirs, temp_names;
  std::vector<FileHandle> temporary(n);
  for (const auto& dir : dirs) {
    temp_dirs.push_back(dir + "/temp-dir-XXXXXX");
    temp_names.push_back(dir + "/temp-file-XXXXXX");
  }
  Phase("Mkdtemp", n, [&](Client& s, size_t i) { Verify(s.Mkdtemp(temp_dirs[i]), "temporary directory"); });
  Phase("Mkstemp", n, [&](Client& s, size_t i) { Verify(s.Mkstemp(temp_names[i], temporary[i]), "temporary file"); });
  for (unsigned i = 0; i < n; ++i) {
    Verify(clients_.front()->CloseFile(temporary[i]), "close temporary");
    Verify(clients_.front()->Unlink(temp_names[i]), "remove temporary");
    Verify(clients_.front()->Rmdir(temp_dirs[i]), "remove temporary directory");
  }
  Phase("Mkdir.existing", n, [&](Client& s, size_t i) { Verify(s.Mkdir(dirs[i]), "ensure directory"); });
  Phase("Mkdir.path.layout", n, [&](Client& s, size_t i) {
    Entry e;
    Verify(s.Mkdir(dirs[i] + "/child", e, DirectoryLayout::kLocal), "create child");
  });
  Phase("CreateFile.path", n, [&](Client& s, size_t i) {
    Entry e;
    Verify(s.CreateFile(paths[i], e, value_), "create by path");
  });
  const auto deadline = Clock::now() + std::chrono::seconds(10);
  Verify(InitialSpaceReports([&](SpaceUsage& u) { return clients_.front()->GetSpaceUsage(u, 0); },
                             [&] {
                               if (Clock::now() >= deadline) return false;
                               std::this_thread::sleep_for(std::chrono::milliseconds(100));
                               return true;
                             }),
         "initial space reports");
  Phase(
      "StatFS", 1,
      [&](Client& s, size_t) {
        FilesystemUsage usage;
        Verify(s.StatFS(usage), "reachable storage");
        Require(usage.logical_bytes && usage.physical_bytes >= usage.logical_bytes, "retained bytes");
      },
      1, 1);
  const auto local = std::max(65536u, count_);
  Phase("GetScheme", local, [&](Client& s, size_t) {
    std::string x;
    Verify(s.GetScheme(x), "scheme");
    Require(x == "neofs", "wrong scheme");
  });
  Phase("GetUri", local, [&](Client& s, size_t) {
    std::string x;
    Verify(s.GetUri(x), "URI");
  });
  Phase("GetWorkingDirectory", local, [&](Client& s, size_t) {
    std::string x;
    Verify(s.GetWorkingDirectory(x), "cwd");
  });
  Phase("SetWorkingDirectory", local, [&](Client& s, size_t) { Verify(s.SetWorkingDirectory("/"), "use root"); });
  Phase("ResolvePath", local, [&](Client& s, size_t) {
    std::string x;
    Verify(s.ResolvePath("./file", x), "resolve");
  });
  Phase("MakeQualified", local, [&](Client& s, size_t) {
    std::string x;
    Verify(s.MakeQualified("./file", x), "qualify");
  });
  Phase("GetDefaultBlockSize", local, [&](Client& s, size_t) { Require(s.GetDefaultBlockSize() > 0, "split size"); });
  Phase("GetDefaultReplication", local,
        [&](Client& s, size_t) { Require(s.GetDefaultReplication() > 0, "replication"); });
  Phase(
      "GetConfigJson", 1,
      [](Client& s, size_t) {
        std::string text;
        Verify(s.GetConfigJson(text), "local configuration");
        Require(text.find("extent-cache-capacity-bytes") != text.npos, "configuration snapshot");
      },
      1, 1);
  Phase(
      "GetMetricsText", 1,
      [](Client& s, size_t) {
        std::string text;
        Verify(s.GetMetricsText(text), "local metrics");
      },
      1, 1);
  Phase(
      "GetSpaceUsage", 1,
      [&](Client& s, size_t) {
        SpaceUsage usage;
        Verify(s.GetSpaceUsage(usage, 0), "filesystem space");
        Require(usage.Complete(), "incomplete shard reports");
      },
      1, 1);
  Phase(
      "GetStatus", 1,
      [&](Client& s, size_t) {
        FilesystemStatus x;
        Verify(s.GetStatus(x), "usage");
      },
      1, 1);
  Phase("SetTimes", n, [&](Client& s, size_t i) { Verify(s.SetTimes(paths[i], 1000), "mtime"); });
  auto accept = [](std::string_view, const FileInfo&) { return Status{}; };
  Phase("IsFile", n, [&](Client& s, size_t i) {
    bool file;
    Verify(s.IsFile(paths[i], file), "file type");
    Require(file, "regular file");
  });
  Phase("IsDirectory", n, [&](Client& s, size_t i) {
    bool directory;
    Verify(s.IsDirectory(dirs[i], directory), "directory type");
    Require(directory, "directory");
  });
  Phase("ResolveExistingPath", n, [&](Client& s, size_t i) {
    std::string absolute;
    Verify(s.ResolveExistingPath(paths[i], absolute), "resolve existing");
  });
  Phase("HasPathCapability", local, [&](Client& s, size_t) {
    bool supported;
    Verify(s.HasPathCapability("/", "fs.capability.paths.append", supported), "feature probe");
    Require(supported, "append");
  });
  Phase("ListStatusIterator", n, [&](Client& s, size_t i) {
    StatusIterator it;
    Verify(s.ListStatusIterator(dirs[i], it), "paged listing");
    std::string path;
    std::optional<FileInfo> info;
    Verify(it.Next(path, info), "first entry");
    Require(info.has_value(), "nonempty directory");
  });
  Phase("CreateEmptyFile", n, [&](Client& s, size_t i) {
    bool created;
    Verify(s.CreateEmptyFile(paths[i], created), "existing empty create");
    Require(!created, "existing name");
  });
  Phase("GetFileBlocks", n, [&](Client& s, size_t i) {
    BlockList blocks;
    Verify(s.GetFileBlocks(paths[i], 0, UINT64_MAX, blocks), "logical blocks");
    Require(blocks.count == 1 && blocks.At(0)->length == value_.size(), "block length");
  });
  Phase("GlobStatus", n, [&](Client& s, size_t i) { Verify(s.GlobStatus(dirs[i] + "/it*", accept), "glob"); });
  Phase("Shrink", n, [&](Client& s, size_t i) { Verify(s.Shrink(paths[i], 1), "shrink"); });
  Phase("CreateOrReplace", n,
        [&](Client& s, size_t i) { Verify(s.CreateOrReplace(paths[i], temporary[i]), "replace existing file"); });
  for (const auto& handle : temporary) Verify(clients_.front()->CloseFile(handle), "close replacement");
  Phase("CreateStream", n, [&](Client& s, size_t i) {
    Verify(s.CreateStream(paths[i], temporary[i], true, true), "exclusive replacement");
  });
  Phase("Write.confirmed", n, [&](Client& s, size_t i) {
    size_t bytes;
    Verify(s.Write(temporary[i], {}, bytes), "confirmed empty write");
    Require(!bytes, "empty write");
  });
  // Exclusive streams belong to the opening peer. Match the phase's worker
  // assignment, even when the benchmark runs several SDKs in one process.
  Phase("CloseFile.stream", n, [&](Client& s, size_t i) { Verify(s.CloseFile(temporary[i]), "close stream"); });
  std::vector<WriterLeaseInfo> leases(n);
  auto open_exclusive = [&] {
    for (size_t i = 0; i < n; ++i)
      Verify(clients_.front()->OpenAppend(paths[i], temporary[i], WriterMode::kExclusive), "open exclusive writer");
  };
  auto check_revoked = [&] {
    for (const auto& handle : temporary)
      Require(clients_.front()->CloseFile(handle).code == KYTESTORE_CLOSED, "writer fenced");
  };
  open_exclusive();
  Phase("GetWriterLease", n, [&](Client& s, size_t i) {
    Verify(s.GetWriterLease(paths[i], leases[i]), "writer lease");
    Require(leases[i].active && leases[i].exclusive, "exclusive lease");
  });
  Phase("RecoverLease.conditional", n,
        [&](Client& s, size_t i) { Verify(s.RecoverLease(paths[i], leases[i].lease_id), "conditional recovery"); });
  check_revoked();
  open_exclusive();
  Phase("RecoverLease.path", n, [&](Client& s, size_t i) {
    bool recovered = false;
    Verify(s.RecoverLease(paths[i], recovered), "path recovery");
    Require(recovered, "writer recovered");
  });
  check_revoked();
  Phase("IsFileClosed", n, [&](Client& s, size_t i) {
    bool closed = false;
    Verify(s.IsFileClosed(paths[i], closed), "check lease");
    Require(closed, "no writable lease");
  });
  Phase("OpenAppend", n, [&](Client& s, size_t i) { Verify(s.OpenAppend(paths[i], temporary[i]), "open for append"); });
  for (const auto& handle : temporary) {
    Verify(clients_.front()->Write(handle, value_), "restore data");
    Verify(clients_.front()->CloseFile(handle), "close appended file");
  }
  for (size_t i = 0; i < n; ++i) {
    Entry file;
    Verify(clients_.front()->MkdirAll(temp_dirs[i]), "make move destination");
    Verify(clients_.front()->CreateFile(temp_names[i], file), "make move source");
  }
  Phase("Move", n, [&](Client& s, size_t i) { Verify(s.Move(temp_names[i], temp_dirs[i]), "move"); });
  Phase("RemoveTree", n, [&](Client& s, size_t i) { Verify(s.RemoveTree(temp_dirs[i]), "delete temporary tree"); });
  Phase("RemoveTree.absent", n, [&](Client& s, size_t i) {
    bool removed;
    Verify(s.RemoveTree(temp_dirs[i], removed), "retry tree removal");
    Require(!removed, "unexpected temporary tree");
  });
  Phase("ListStatus", n, [&](Client& s, size_t i) { Verify(s.ListStatus(dirs[i], accept), "direct"); });
  Phase("ListFiles.recursive", n,
        [&](Client& s, size_t i) { Verify(s.ListFiles(dirs[i], true, accept), "recursive"); });
  Phase("GetContentSummary", n, [&](Client& s, size_t i) {
    ContentSummary x;
    Verify(s.GetContentSummary(dirs[i], x), "summary");
  });
  Phase("Exists", n, [&](Client& s, size_t i) {
    bool exists;
    Verify(s.Exists(paths[i], exists), "exists");
    Require(exists, "file found");
  });
  Phase("MkdirAll", n, [&](Client& s, size_t i) { Verify(s.MkdirAll(dirs[i] + "/child/nested"), "create nested"); });
  Phase("Remove", n, [&](Client& s, size_t i) { Verify(s.Remove(dirs[i] + "/child/nested"), "remove nested"); });
  auto walks = std::make_unique<DirectoryStream[]>(n);
  Phase("OpenDir.stream", n, [&](Client& s, size_t i) { Verify(s.OpenDir(dirs[i], walks[i]), "open walk"); });
  Phase("ReadDir", n, [&](Client& s, size_t i) {
    std::optional<FileInfo> entry;
    Verify(s.ReadDir(walks[i], entry), "read directory");
    Require(entry && (entry->name == "item" || entry->name == "child"), "directory entry");
  });
  std::vector<DirectoryHandle> resolved(n);
  std::vector<DirectoryPosition> positions(n);
  Phase("GetDirHandle", n, [&](Client& s, size_t i) { Verify(s.GetDirHandle(walks[i], resolved[i]), "walk handle"); });
  Phase("TellDir", n, [&](Client& s, size_t i) { Verify(s.TellDir(walks[i], positions[i]), "save cursor"); });
  Phase("SeekDir", n, [&](Client& s, size_t i) { Verify(s.SeekDir(walks[i], positions[i]), "restore cursor"); });
  Phase("RewindDir", n, [&](Client& s, size_t i) { Verify(s.RewindDir(walks[i]), "rewind"); });
  Phase("ReadDir.child", n, [&](Client& s, size_t i) {
    std::optional<FileInfo> entry;
    DirectoryHandle child;
    Verify(s.ReadDir(walks[i], entry, child), "directory entry and child handle");
    Require(entry && entry->directory == (child != DirectoryHandle{}), "listed child identity");
  });
  Phase("CloseDir", n, [&](Client& s, size_t i) { Verify(s.CloseDir(walks[i]), "close walk"); });
  Phase("OpenDir.handle", n,
        [&](Client& s, size_t i) { Verify(s.OpenDir(resolved[i], walks[i]), "walk from handle"); });
  for (unsigned i = 0; i < n; ++i) Verify(clients_.front()->CloseDir(walks[i]), "close second walk");
  Phase("Stat.path", n, [&](Client& s, size_t i) {
    FileInfo info;
    Verify(s.Stat(paths[i], info), "stat by path");
    Require(info.name == "item" && info.size == value_.size() && !info.directory, "stat attributes");
  });
  std::vector<FileHandle> handles(n);
  auto check = [&](const FileHandle& h, const FileInfo& info) {
    Require(h.token && h.inode == info.inode && info.name == "item" && info.size == value_.size(), "open attributes");
  };
  Phase("OpenRead.path", n, [&](Client& s, size_t i) {
    FileInfo info;
    Verify(s.OpenRead(paths[i], handles[i], info), "read-only open by path");
    check(handles[i], info);
  });
  for (auto& h : handles) Verify(clients_.front()->CloseFile(h), "release path reader");
  Phase("OpenRead.handle", n, [&](Client& s, size_t i) {
    FileInfo info;
    Verify(s.OpenRead(resolved[i], "item", handles[i], info), "read-only open by directory");
    check(handles[i], info);
  });
  for (auto& h : handles) Verify(clients_.front()->CloseFile(h), "release directory reader");
  Phase("ReadFile.path", n, [&](Client& s, size_t i) {
    std::string data;
    Verify(s.ReadFile(paths[i], data), "read by path");
    Require(data == value_, "path contents");
  });
  Phase("ReadFileAsync.path", n, [&](Client& s, size_t i) {
    auto result = s.ReadFileAsync(paths[i]).get();
    Verify(result.status, "async read by path");
    Require(result.data == value_, "async path contents");
  });
  Phase("WriteFile.path", n,
        [&](Client& s, size_t i) { Verify(s.WriteFile(paths[i], replacement_), "write by path"); });
  Phase("PWrite.path", n, [&](Client& s, size_t i) { Verify(s.PWrite(paths[i], 0, value_), "positioned write"); });
  Phase("PRead.path", n, [&](Client& s, size_t i) {
    std::string data;
    Verify(s.PRead(paths[i], 0, value_.size(), data), "positioned read");
    Require(data == value_, "positioned contents");
  });
  Phase("PReadAsync.path", n, [&](Client& s, size_t i) {
    auto result = s.PReadAsync(paths[i], 0, value_.size()).get();
    Verify(result.status, "async read by path");
    Require(result.data == value_, "async path contents");
  });
  Phase("Append.path", n, [&](Client& s, size_t i) {
    uint64_t offset;
    Verify(s.Append(paths[i], "x", offset), "append by path");
    Require(offset == value_.size(), "path append offset");
  });
  Phase("Truncate.path", n, [&](Client& s, size_t i) { Verify(s.Truncate(paths[i], 0), "truncate by path"); });
  Phase("OpenFile.path", n, [&](Client& s, size_t i) { Verify(s.OpenFile(paths[i], handles[i]), "open by path"); });
  for (auto h : handles) Verify(clients_.front()->CloseFile(h), "release file");
  FilesystemInfo format;
  Verify(clients_.front()->GetFilesystemInfo(format), "link support");
  if (format.inode_attributes) {
    Phase("MakeNode", n, [&](Client& s, size_t i) {
      FileInfo info;
      Verify(s.MakeNode(resolved[i], "fifo", {NodeKind::kFifo}, {0600, 0, 0}, info), "create named pipe");
      Require(info.special.kind == NodeKind::kFifo, "pipe attributes");
    });
    for (auto dir : resolved) Verify(clients_.front()->Unlink(dir, "fifo"), "remove pipe");
  }
  if (format.symbolic_links) {
    Phase("Symlink.path", n, [&](Client& s, size_t i) {
      FileInfo info;
      Verify(s.Symlink("item", dirs[i] + "/link", info), "create symbolic link by path");
      Require(info.symlink && info.size == 4, "link attributes");
    });
    Phase("ReadLink.path", n, [&](Client& s, size_t i) {
      std::string target;
      Verify(s.ReadLink(dirs[i] + "/link", target), "read symbolic link by path");
      Require(target == "item", "link target");
    });
    for (auto dir : resolved) Verify(clients_.front()->Unlink(dir, "link"), "remove symbolic link");
    std::vector<Inode> links(n);
    Phase("Symlink.name", n, [&](Client& s, size_t i) {
      FileInfo info;
      Verify(s.Symlink("missing", resolved[i], "link", info), "create dangling link by name");
      links[i] = info.inode;
    });
    Phase("ReadLink.name", n, [&](Client& s, size_t i) {
      std::string target;
      Verify(s.ReadLink(resolved[i], "link", target, links[i]), "read dangling link by name");
      Require(target == "missing", "dangling target");
    });
    for (auto dir : resolved) Verify(clients_.front()->Unlink(dir, "link"), "remove dangling link");
  }
  Phase("Link.path", n, [&](Client& s, size_t i) { Verify(s.Link(paths[i], moved[i]), "link by path"); });
  for (auto& link : moved) Verify(clients_.front()->Unlink(link), "remove alias");
  Phase("Rename.path", n, [&](Client& s, size_t i) { Verify(s.Rename(paths[i], moved[i]), "rename by path"); });
  Phase("Unlink.path", n, [&](Client& s, size_t i) { Verify(s.Unlink(moved[i]), "unlink by path"); });
  Phase("Rmdir.path", n, [&](Client& s, size_t i) { Verify(s.Rmdir(dirs[i] + "/child"), "remove child"); });
  for (auto& dir : dirs) Verify(clients_.front()->Rmdir(dir), "remove path parent");
}

void Workload::FilesByName(DirectoryHandle dir) {
  Phase("CreateFile", count_, [&](Client& s, size_t i) {
    Entry e;
    Verify(s.CreateFile(dir, names_[i], e, value_), "create");
    Require(!e.directory && e.size == value_.size() && e.inode, "create attributes");
    ids_[i] = e.inode;
  });
  Require(std::unordered_set<Inode>(ids_.begin(), ids_.end()).size() == count_, "unique identities");
  auto reads = count_ * passes_;
  Phase("Stat", reads, [&](Client& s, size_t i) {
    Entry e;
    Verify(s.Stat(dir, names_[i], e), "lookup");
    Require(e.inode == ids_[i] && e.size == value_.size(), "lookup identity");
  });
  std::vector<std::string> absent;
  for (const auto& name : names_) absent.push_back("no-" + name);
  Phase("Stat.miss", reads, [&](Client& s, size_t i) {
    Entry e;
    Require(s.Stat(dir, absent[i], e).code == KYTESTORE_NOT_FOUND, "absent lookup");
  });
  Phase("ReadFile", reads, [&](Client& s, size_t i) {
    std::string bytes;
    Verify(s.ReadFile(dir, names_[i], bytes), "whole read");
    Require(bytes == value_, "whole read bytes");
  });
  Phase("WriteFile", count_,
        [&](Client& s, size_t i) { Verify(s.WriteFile(dir, names_[i], replacement_), "replace"); });
  Phase("PRead.name", reads, [&](Client& s, size_t i) {
    std::string bytes;
    Verify(s.PRead(dir, names_[i], 0, value_.size(), bytes), "positioned read");
    Require(bytes == replacement_, "replaced bytes");
  });
  Phase("PWrite.name", count_,
        [&](Client& s, size_t i) { Verify(s.PWrite(dir, names_[i], 0, value_), "positioned overwrite"); });
  Phase("PWrite.partial", count_,
        [&](Client& s, size_t i) { Verify(s.PWrite(dir, names_[i], value_.size() / 2, "p"), "partial overwrite"); });
  Phase("Append.name", count_, [&](Client& s, size_t i) {
    uint64_t offset;
    Verify(s.Append(dir, names_[i], replacement_, offset), "append");
    Require(offset == value_.size(), "append offset");
  });
  auto expected = value_;
  expected[value_.size() / 2] = 'p';
  expected += replacement_;
  Phase("PRead.extended", reads, [&](Client& s, size_t i) {
    std::string data;
    Verify(s.PRead(dir, names_[i], 0, expected.size(), data), "two ranges");
    Require(data == expected, "append bytes");
  });
  Phase("Truncate.name", count_,
        [&](Client& s, size_t i) { Verify(s.Truncate(dir, names_[i], value_.size()), "truncate"); });
  // Cover both block-aligned replacement and two partial boundary blocks.
  const auto n = std::min(count_, 64u);
  std::string large(128u << 10, 'b');
  Phase("PWrite.128KiB", n,
        [&](Client& s, size_t i) { Verify(s.PWrite(dir, names_[i], 0, large), "large overwrite"); });
  std::string middle(large.size() - 2, 'c');
  Phase("PWrite.unaligned", n,
        [&](Client& s, size_t i) { Verify(s.PWrite(dir, names_[i], 1, middle), "unaligned overwrite"); });
  large.replace(1, middle.size(), middle);
  Phase("PRead.128KiB", n * passes_, [&](Client& s, size_t i) {
    std::string data;
    Verify(s.PRead(dir, names_[i % n], 0, large.size(), data), "large read");
    Require(data == large, "boundary contents");
  });
  expected.resize(value_.size());
  for (unsigned i = 0; i < n; ++i)
    Verify(clients_.front()->WriteFile(dir, names_[i], expected), "restore small contents");
  Phase("GetStats", count_, [&](Client& s, size_t i) {
    Stats stats;
    Verify(s.GetStats(i % options_.shard_count, stats), "owner statistics");
    Require(stats.segments > 0, "active segment");
  });
}

void Workload::FilesByHandle(DirectoryHandle dir) {
  std::vector<FileHandle> handles(count_);
  Phase("OpenFile", count_, [&](Client& s, size_t i) {
    Verify(s.OpenFile(dir, names_[i], handles[i]), "open");
    Require(handles[i].inode == ids_[i] && handles[i].token, "open identity");
  });
  auto expected = value_;
  expected[value_.size() / 2] = 'p';
  Phase("ReadFully", count_, [&](Client& s, size_t i) {
    std::string bytes;
    Verify(s.ReadFully(handles[i], 0, expected.size(), bytes), "read fully");
    Require(bytes == expected, "read fully contents");
  });
  Phase("RenewFile", count_, [&](Client& s, size_t i) { Verify(s.RenewFile(handles[i]), "renew"); });
  Phase("AllocateRange", count_, [&](Client& s, size_t i) {
    Verify(s.AllocateRange(handles[i], 0, expected.size(), RangeMode::kKeepSize), "verify range");
  });
  FilesystemInfo features;
  Verify(clients_.front()->GetFilesystemInfo(features), "attributes capability");
  if (features.inode_attributes) {
    Phase("FileLock", count_, [&](Client& s, size_t i) {
      AdvisoryLock request{LockType::kRead}, conflict;
      Verify(s.FileLock(handles[i], request, &conflict), "query record lock");
      Require(conflict.type == LockType::kUnlock, "unlocked file");
    });
    Phase("SetAttributes", count_, [&](Client& s, size_t i) {
      AttributeChange change;
      change.owner.mode = 0640;
      Verify(s.SetAttributes(handles[i].inode, change), "set permissions");
    });
    Phase("GetAttributes", count_, [&](Client& s, size_t i) {
      InodeAttributes record;
      Verify(s.GetAttributes(handles[i].inode, record), "get permissions");
      Require(record.owner.mode == 0640, "permissions");
    });
  }
  Phase("SetModificationTime", count_,
        [&](Client& s, size_t i) { Verify(s.SetModificationTime(handles[i], 1234), "handle mtime"); });
  Phase("FStat", count_, [&](Client& s, size_t i) {
    FileInfo info;
    Verify(s.FStat(handles[i], info), "handle stat");
    Require(info.modification_time_ms == 1234, "handle mtime");
    Require(info.inode == ids_[i] && info.size == expected.size(), "handle identity and size");
  });
  Phase(
      "FStatFS", 1,
      [&](Client& s, size_t i) {
        FilesystemUsage usage;
        Verify(s.FStatFS(handles[i], usage), "reachable storage by handle");
        Require(usage.logical_bytes && usage.physical_bytes >= usage.logical_bytes, "retained bytes");
      },
      1, 1);
  std::vector<FileHandle> duplicates(count_);
  Phase("Dup", count_, [&](Client& s, size_t i) { Verify(s.Dup(handles[i], duplicates[i]), "duplicate handle"); });
  Phase("SetAppend", count_, [&](Client& s, size_t i) { Verify(s.SetAppend(duplicates[i], true), "enable append"); });
  Phase("GetFileFlags", count_, [&](Client& s, size_t i) {
    FileFlags flags;
    Verify(s.GetFileFlags(handles[i], flags), "flags");
    Require(flags.append && flags.access == FileAccess::kReadWrite, "shared append");
  });
  for (const auto& h : duplicates) {
    Verify(clients_.front()->SetAppend(h, false), "restore flags");
    Verify(clients_.front()->CloseFile(h), "close duplicate");
  }
  Phase("Seek.hole", count_, [&](Client& s, size_t i) {
    uint64_t pos;
    Verify(s.Seek(handles[i], 0, SeekWhence::kHole, pos), "seek implicit hole");
    Require(pos == expected.size(), "hole at eof");
  });
  Phase("Seek.data", count_, [&](Client& s, size_t i) {
    uint64_t pos;
    Verify(s.Seek(handles[i], 0, SeekWhence::kData, pos), "seek data");
    Require(!pos, "data at zero");
  });
  Phase("Read", count_, [&](Client& s, size_t i) {
    std::string data;
    Verify(s.Read(handles[i], expected.size() + 1, data), "sequential read");
    Require(data == expected, "sequential bytes");
  });
  Phase("ReadStream", count_, [&](Client& s, size_t i) {
    std::string bytes;
    Verify(s.ReadStream(handles[i], kMaxRangeBytes + 1, bytes), "stream EOF");
    Require(bytes.empty(), "expected EOF");
  });
  Phase("PReadStream", count_, [&](Client& s, size_t i) {
    std::string bytes;
    Verify(s.PReadStream(handles[i], 0, kMaxRangeBytes + 1, bytes), "positioned stream");
    Require(bytes == expected, "stream payload");
  });
  Phase("Tell", count_, [&](Client& s, size_t i) {
    uint64_t pos;
    Verify(s.Tell(handles[i], pos), "tell");
    Require(pos == expected.size(), "short read position");
  });
  Phase("Seek", count_, [&](Client& s, size_t i) {
    uint64_t pos;
    Verify(s.Seek(handles[i], 0, SeekWhence::kSet, pos), "rewind");
    Require(!pos, "rewound position");
  });
  Phase("Available", count_, [&](Client& s, size_t i) {
    uint64_t bytes;
    Verify(s.Available(handles[i], bytes), "remaining");
    Require(bytes == expected.size(), "remaining bytes");
  });
  Phase("ReadRanges", count_, [&](Client& s, size_t i) {
    const auto split = static_cast<uint32_t>(expected.size() / 2);
    const ReadRange ranges[]{{split, static_cast<uint32_t>(expected.size() - split)}, {0, split}};
    std::vector<std::string> rows;
    Verify(s.ReadRanges(handles[i], std::span(ranges, split ? 2 : 1), rows), "exact ranges");
    Require(rows.front() == expected.substr(split), "range order");
  });
  Phase("Skip", count_, [&](Client& s, size_t i) {
    uint64_t bytes;
    Verify(s.Skip(handles[i], 1, bytes), "skip");
    Require(bytes == 1, "skipped byte");
  });
  for (const auto& handle : handles) {
    uint64_t pos;
    Verify(clients_.front()->Seek(handle, 0, SeekWhence::kSet, pos), "restore cursor");
  }
  Phase("Write", count_, [&](Client& s, size_t i) { Verify(s.Write(handles[i], expected), "sequential write"); });
  Phase("FDataSync", count_, [&](Client& s, size_t i) { Verify(s.FDataSync(handles[i]), "datasync"); });
  Phase("Flush", count_, [&](Client& s, size_t i) { Verify(s.Flush(handles[i]), "local flush"); });
  Phase("FSync", count_, [&](Client& s, size_t i) { Verify(s.FSync(handles[i]), "sync"); });
  auto vectors = [](std::string& buffer) {
    const auto split = buffer.size() / 2;
    return std::array<iovec, 2>{{{buffer.data(), split}, {buffer.data() + split, buffer.size() - split}}};
  };
  Phase("PReadV", count_, [&](Client& s, size_t i) {
    std::string bytes(expected.size(), 0);
    uint32_t n;
    Verify(s.PReadV(handles[i], 0, vectors(bytes), n), "scatter read");
    Require(bytes == expected && n == bytes.size(), "scatter contents");
  });
  const auto parts = vectors(expected);
  Phase("PWriteV", count_, [&](Client& s, size_t i) { Verify(s.PWriteV(handles[i], 0, parts), "gather write"); });
  Phase("MultiPWrite", count_, [&](Client& s, size_t i) {
    const auto view = std::string_view(expected);
    const size_t split = view.size() / 2;
    const WriteRange ranges[]{{split, view.substr(split)}, {0, view.substr(0, split)}};
    Verify(s.MultiPWrite(handles[i], std::span(ranges, split ? 2 : 1)), "positioned writes");
  });
  Phase("CopyFileRange", count_, [&](Client& s, size_t i) {
    uint64_t n;
    Verify(s.CopyFileRange(handles[i], 0, handles[i], expected.size(), expected.size(), n), "copy range");
    Require(n == expected.size(), "copied bytes");
  });
  Phase("ReadV", count_, [&](Client& s, size_t i) {
    std::string bytes(expected.size(), 0);
    uint32_t n;
    Verify(s.ReadV(handles[i], vectors(bytes), n), "sequential scatter");
    Require(bytes == expected && n == bytes.size(), "copied contents");
  });
  Phase("WriteV", count_, [&](Client& s, size_t i) { Verify(s.WriteV(handles[i], parts), "sequential gather"); });
  for (const auto& h : handles) Verify(clients_.front()->Truncate(h, expected.size()), "restore after copy");
  Phase("PRead.handle", count_ * passes_, [&](Client& s, size_t i) {
    std::string data;
    Verify(s.PRead(handles[i], 0, value_.size() + 1, data), "handle read");
    Require(data == expected, "truncated bytes");
  });
  Phase("PReadAsync.handle", count_ * passes_, [&](Client& s, size_t i) {
    auto read = s.PReadAsync(handles[i], 0, value_.size() + 1).get();
    Verify(read.status, "async handle read");
    Require(read.data == expected, "async handle bytes");
  });
  Phase("PReadAsync.callback", count_ * passes_, [&](Client& s, size_t i) {
    std::promise<ReadResult> reply;
    auto result = reply.get_future();
    Verify(s.PReadAsync(handles[i], 0, value_.size() + 1, [&](ReadResult r) { reply.set_value(std::move(r)); }),
           "submit callback read");
    auto read = result.get();
    Verify(read.status, "callback read");
    Require(read.data == expected, "callback contents");
  });
  // Queue independent handle reads before collecting any result, even with
  // one caller. Keep the original one-at-a-time phase for comparison.
  const auto windows = count_ / batch_;
  Phase(
      "PReadAsync.handle.window", windows * passes_,
      [&](Client& s, size_t i) {
        const auto first = (i % windows) * batch_;
        std::vector<std::future<ReadResult>> pending;
        pending.reserve(batch_);
        for (size_t j = first; j < first + batch_; ++j) pending.push_back(s.PReadAsync(handles[j], 0, value_.size()));
        for (auto& future : pending) {
          auto result = future.get();
          Verify(result.status, "queued handle read");
          Require(result.data == expected, "queued handle bytes");
        }
      },
      batch_);
  Phase("PWriteAsync.handle", count_,
        [&](Client& s, size_t i) { Verify(s.PWriteAsync(handles[i], 0, value_).get(), "async positioned write"); });
  Phase("PWrite.handle", count_,
        [&](Client& s, size_t i) { Verify(s.PWrite(handles[i], 0, replacement_), "handle overwrite"); });
  Phase("Append.handle", count_, [&](Client& s, size_t i) {
    uint64_t offset;
    Verify(s.Append(handles[i], value_, offset), "handle append");
    Require(offset == value_.size(), "handle append offset");
  });
  expected = replacement_ + value_;
  Phase("PRead.handle.extended", count_, [&](Client& s, size_t i) {
    std::string data;
    Verify(s.PRead(handles[i], 0, expected.size(), data), "handle extended");
    Require(data == expected, "handle append bytes");
  });
  Phase("Truncate.handle", count_,
        [&](Client& s, size_t i) { Verify(s.Truncate(handles[i], value_.size()), "handle truncate"); });
  Phase("CloseFile", count_, [&](Client& s, size_t i) { Verify(s.CloseFile(handles[i]), "close"); });
}

void Workload::Lists(DirectoryHandle dir) {
  auto& setup = *clients_.front();
  // Collect real cursors in a stable directory. Time only full pages and
  // verify every listing against its expected identities.
  for (bool local : {false, true}) {
    struct Page {
      uint16_t owner;          // Shard for a local walk, ignored for a global walk.
      std::string cursor;      // Exclusive start returned by the previous page.
      std::vector<Inode> ids;  // Expected listing order before the next mutation.
    };
    std::vector<Page> pages;
    std::unordered_set<Inode> seen;
    const auto width = std::min<uint32_t>(64, std::max(1u, count_ / options_.shard_count));
    auto list = [&](Client& s, const Page& page, Listing& out) {
      Verify(local ? s.ListShard(dir, page.owner, page.cursor, width, out) : s.ListFiles(dir, page.cursor, width, out),
             "list");
    };
    for (uint16_t shard = 0; shard < (local ? options_.shard_count : 1); ++shard) {
      std::string cursor;
      do {
        Page page{shard, cursor, {}};
        Listing out;
        list(setup, page, out);
        for (auto& entry : out.entries) {
          Require(!entry.directory && entry.size == value_.size() && seen.insert(entry.inode).second,
                  "listed identity");
          page.ids.push_back(entry.inode);
        }
        if (page.ids.size() == width) pages.push_back(std::move(page));
        cursor = std::move(out.next);
      } while (!cursor.empty());
    }
    Require(!pages.empty() && seen == std::unordered_set<Inode>(ids_.begin(), ids_.end()), "complete listing");
    Phase(
        local ? "ListShard" : "ListFiles", count_ * passes_,
        [&](Client& s, size_t i) {
          auto& page = pages[i % pages.size()];
          Listing out;
          list(s, page, out);
          Require(out.entries.size() == width, "page width");
          for (size_t j = 0; j < width; ++j) Require(out.entries[j].inode == page.ids[j], "page order");
        },
        width);
  }
}

void Workload::Moves(DirectoryHandle dir) {
  auto& setup = *clients_.front();
  // A cross-owner move reserves entire participating shards. Measure
  // serialized transactions separately, without hiding BUSY behind retries.
  if (options_.shard_count > 1) {
    auto n = std::min(count_, 32u);
    std::vector<std::string> away;
    for (unsigned i = 0; i < n; ++i) away.push_back(Target(dir, names_[i], true));
    Phase(
        "Link.cross", n, [&](Client& s, size_t i) { Verify(s.Link(dir, names_[i], dir, away[i]), "link out"); }, 1, 1);
    for (auto& link : away) Verify(setup.Unlink(dir, link), "remove foreign alias");
    Phase(
        "Rename.cross", n, [&](Client& s, size_t i) { Verify(s.Rename(dir, names_[i], dir, away[i]), "move out"); }, 1,
        1);
    Phase("ReadFile.moved", n * passes_, [&](Client& s, size_t i) {
      std::string data;
      Verify(s.ReadFile(dir, away[i % n], data), "read after move");
      Require(data == replacement_, "foreign contents");
    });
    for (unsigned i = 0; i < n; ++i) Verify(setup.Rename(dir, away[i], dir, names_[i]), "move back");
  }
  std::vector<std::string> renamed;
  for (auto& name : names_) renamed.push_back(Target(dir, name));
  Phase("Link", count_, [&](Client& s, size_t i) { Verify(s.Link(dir, names_[i], dir, renamed[i]), "local link"); });
  for (auto& link : renamed) Verify(setup.Unlink(dir, link), "remove alias");
  Phase("Rename", count_,
        [&](Client& s, size_t i) { Verify(s.Rename(dir, names_[i], dir, renamed[i]), "local rename"); });
  for (unsigned i = 0; i < count_; ++i) {
    Entry e;
    Verify(setup.Stat(dir, renamed[i], e), "after rename");
    Require(e.inode == ids_[i] && e.size == value_.size(), "renamed identity");
  }
  Phase("Unlink", count_, [&](Client& s, size_t i) { Verify(s.Unlink(dir, renamed[i]), "unlink"); });
}

static void CheckBatch(const Status& s, const std::vector<BatchResult>& rows, unsigned width, const char* name) {
  Verify(s, name);
  Require(rows.size() == width, name);
  for (const auto& row : rows) Verify(row.status, name);
}
void Workload::Batches(DirectoryHandle dir, const std::string& path) {
  struct Input {
    std::vector<std::string> names;     // Original names in caller order.
    std::vector<std::string> absolute;  // Full NeoFS paths for StatPaths.
    std::vector<std::string> moved;     // Same-shard targets.
    std::vector<FileInput> files;       // Owned inputs, reused after create for overwrite.
    std::vector<std::string> paths;     // Prepared local inputs, excluded from the timed section.
    std::vector<FileSource> sources;    // Callback sources used for the final ingest.
    std::vector<RangeInput> ranges;     // Full first block of each file.
    std::vector<RenameInput> moves;     // One distinct pair per file.
  };
  const auto n = count_ / batch_;
  std::vector<Input> groups(n);
  for (unsigned i = 0; i < count_; ++i) {
    auto& g = groups[i / batch_];
    auto& name = names_[i];
    g.names.push_back(name);
    g.absolute.push_back(path + "/" + name);
    g.files.push_back({name, value_});
    g.sources.push_back({name, value_.size(), [this](uint64_t p, uint32_t count, std::string& data) {
                           data.assign(value_, p, count);
                           return Status{};
                         }});
    g.ranges.push_back({name, 0, static_cast<uint32_t>(value_.size())});
    g.moved.push_back(Target(dir, name));
    g.moves.push_back({name, g.moved.back()});
  }
  auto phase = [&](const char* label, auto call, unsigned passes = 1) {
    Phase(
        label, n * passes,
        [&](Client& s, size_t i) {
          std::vector<BatchResult> rows;
          auto status = call(s, groups[i % n], rows);
          CheckBatch(status, rows, batch_, label);
        },
        batch_);
  };
  phase("CreateFiles", [&](Client& s, const Input& g, auto& out) { return s.CreateFiles(dir, g.files, out); });
  auto verify = [&](auto& rows, const auto& g, const auto& data) {
    Require(rows.size() == batch_, "read count");
    for (unsigned j = 0; j < batch_; ++j)
      Require(rows[j].entry.name == g.names[j] && rows[j].data == data, "ordered data");
  };
  Phase(
      "StatPaths", n * passes_,
      [&](Client& s, size_t i) {
        const auto& g = groups[i % n];
        std::vector<PathInfo> rows;
        Verify(s.StatPaths(g.absolute, rows), "stat paths");
        Require(rows.size() == batch_, "stat paths count");
        for (unsigned j = 0; j < batch_; ++j)
          Require(rows[j].path == g.absolute[j] && rows[j].file.name == g.names[j], "ordered path attributes");
      },
      batch_);
  phase(
      "StatMany",
      [&](Client& s, const Input& g, auto& out) {
        auto status = s.StatMany(dir, g.names, out);
        if (status.ok()) verify(out, g, std::string{});
        return status;
      },
      passes_);
  phase(
      "PRead.files",
      [&](Client& s, const Input& g, auto& out) {
        auto status = s.PRead(dir, g.names, out);
        if (status.ok()) verify(out, g, value_);
        return status;
      },
      passes_);
  // Match the explicit read window with independent submissions. All futures must
  // be outstanding before waiting on the first, including with a single caller.
  auto points = [&](const char* label, bool ranged, const std::string& expected) {
    Phase(
        label, n * passes_,
        [&](Client& s, size_t i) {
          const auto& group = groups[i % n];
          std::vector<std::future<ReadResult>> pending;
          pending.reserve(group.names.size());
          for (const auto& name : group.names)
            pending.push_back(ranged ? s.PReadAsync(dir, name, 0, expected.size()) : s.ReadFileAsync(dir, name));
          for (auto& future : pending) {
            auto result = future.get();
            Verify(result.status, label);
            Require(result.data == expected, "async point data");
          }
        },
        batch_);
  };
  points("ReadFileAsync", false, value_);
  phase(
      "PReadAsync.files",
      [&](Client& s, const Input& g, auto& out) {
        auto result = s.PReadAsync(dir, g.names).get();
        out = std::move(result.rows);
        if (result.status.ok()) verify(out, g, value_);
        return result.status;
      },
      passes_);
  for (auto& group : groups)
    for (auto& file : group.files) file.data = replacement_;
  phase("WriteFiles", [&](Client& s, const Input& g, auto& out) { return s.WriteFiles(dir, g.files, out); });
  phase(
      "MultiPRead",
      [&](Client& s, const Input& g, auto& out) {
        auto status = s.MultiPRead(dir, g.ranges, out);
        if (status.ok()) verify(out, g, replacement_);
        return status;
      },
      passes_);
  points("PReadAsync.name", true, replacement_);
  phase(
      "MultiPReadAsync",
      [&](Client& s, const Input& g, auto& out) {
        auto result = s.MultiPReadAsync(dir, g.ranges).get();
        out = std::move(result.rows);
        if (result.status.ok()) verify(out, g, replacement_);
        return result.status;
      },
      passes_);
  phase("RenameMany", [&](Client& s, const Input& g, auto& out) { return s.RenameMany(dir, dir, g.moves, out); });
  phase("UnlinkMany", [&](Client& s, const Input& g, auto& out) { return s.UnlinkMany(dir, g.moved, out); });
  {
    auto prefix = (std::filesystem::temp_directory_path() / "neofs-ingest-XXXXXX").string();
    Require(mkdtemp(prefix.data()) != nullptr, "local input directory");
    for (auto& g : groups) {
      for (const auto& f : g.files) {
        g.paths.push_back(prefix + "/" + f.name);
        std::ofstream file(g.paths.back(), std::ios::binary);
        file.write(f.data.data(), f.data.size());
        file.close();
        Require(file.good(), "local input");
      }
    }
    phase("IngestFiles.local", [&](Client& s, const Input& g, auto& out) { return s.IngestFiles(dir, g.paths, out); });
    std::filesystem::remove_all(prefix);
  }
  auto check_and_remove = [&](const std::string& expected) {
    auto& setup = *clients_.front();
    for (auto& g : groups) {
      std::vector<BatchResult> rows;
      Verify(setup.PRead(dir, g.names, rows), "ingest verification");
      verify(rows, g, expected);
      auto status = setup.UnlinkMany(dir, g.names, rows);
      CheckBatch(status, rows, batch_, "cleanup");
    }
  };
  check_and_remove(replacement_);
  phase("IngestFiles.callback",
        [&](Client& s, const Input& g, auto& out) { return s.IngestFiles(dir, g.sources, out); });
  check_and_remove(value_);
}
}  // namespace neofs::sdk::bench
