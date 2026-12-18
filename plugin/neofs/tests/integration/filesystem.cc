// Hadoop workload semantics exercised through public C++ headers only.
#include <chrono>
#include <thread>

#include "../check.h"

namespace neofs::test {
void FilesystemOperations(Client& a, Client& b) {
  std::string path, base, uri;
  OK(a.GetUri(uri));
  OK(a.GetWorkingDirectory(base));
  CHECK(base == "/" && uri.starts_with("neofs://"));
  OK(a.SetWorkingDirectory("/not-a-template-XXXXXX"));
  FileHandle temporary;
  for (std::string name : std::vector<std::string>{".", "tmp-XXXXXX/", uri + "/file-XXXXX%58"}) {
    const auto before = a.GetClientStats().peer_rpcs;
    const auto original = name;
    CHECK(a.Mkstemp(name, temporary).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(a.Mkdtemp(name).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(a.GetClientStats().peer_rpcs == before && name == original);
  }
  OK(a.SetWorkingDirectory("/"));
  // This case tests directory mtime, which requires an explicitly local directory.
  OK(a.MkdirAll("/hdfs/data", {1}));
  OK(a.MkdirAll("hdfs//data/./sub/../parts"));
  OK(a.SetWorkingDirectory("hdfs/data"));
  OK(a.MakeQualified("./parts/../x", path));
  CHECK(path == uri + "/hdfs/data/x");
  OK(b.GetWorkingDirectory(base));
  CHECK(base == "/");
  OK(b.ResolvePath(path, base));
  CHECK(base == "/hdfs/data/x");
  CHECK(a.ResolvePath("neofs://other/a", path).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.ResolvePath("../../../a", path).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.ResolvePath(std::string("bad\0name", 8), path).code == KYTESTORE_INVALID_ARGUMENT);
  FileInfo file, info;
  OK(a.CreateFile("./x", file, "data"));
  CHECK(file.creation_time_ms > 0 && file.creation_time_ms == file.modification_time_ms);
  CHECK(file.access_time_ms == -1 && file.Replication() == a.GetDefaultReplication() &&
        file.BlockSize() == a.GetDefaultBlockSize());
  OK(a.SetTimes("x", 17));
  CHECK(b.SetTimes(path, 13, 0).code == KYTESTORE_UNSUPPORTED);
  CHECK(a.SetTimes("x", -2).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.SetTimes("/", 21).code == KYTESTORE_UNSUPPORTED);
  OK(b.Stat(path, info));
  CHECK(info.modification_time_ms == 17 && info.creation_time_ms == file.creation_time_ms);
  auto initial = b.GetClientStats().peer_rpcs;
  OK(b.SetWorkingDirectory("not-yet-created"));
  OK(b.SetWorkingDirectory("/"));
  CHECK(initial == b.GetClientStats().peer_rpcs);
  CHECK(!a.SetWorkingDirectory("../../../invalid").ok());
  auto read = a.ReadFileAsync("./x");
  OK(a.SetWorkingDirectory("../"));
  CHECK(read.get().data == "data");
  OK(a.GetWorkingDirectory(base));
  CHECK(base == "/hdfs");
  OK(a.SetTimes("data", 1));
  OK(a.Rename("data/x", "data/parts/f"));
  OK(a.Stat("data", info));
  CHECK(info.modification_time_ms > 1 && info.creation_time_ms > 0);
  OK(a.Stat("data/parts/f", info));
  CHECK(info.creation_time_ms == file.creation_time_ms && info.modification_time_ms == 17);
  OK(a.Link("data/parts/f", "data/link"));
  OK(a.WriteFile("data/link", "ok"));
  OK(a.Stat("data/parts/f", info));
  CHECK(info.creation_time_ms == file.creation_time_ms && info.modification_time_ms > 17 && info.nlink == 2);
  OK(a.SetTimes("data/link", 0));
  FileHandle handle;
  OK(a.OpenFile("data/parts/f", handle));
  OK(a.FStat(handle, info));
  CHECK(info.modification_time_ms == 0 && info.creation_time_ms == file.creation_time_ms);
  std::string payload(kMaxRangeBytes, 'a'), result;
  payload[31] = 0;
  OK(a.Write(handle, payload));
  OK(a.Write(handle, "tail"));
  const auto reads = a.GetClientStats().read_rpcs;
  OK(a.ReadFully(handle, 0, payload.size() + 4, result));
  CHECK(a.GetClientStats().read_rpcs == reads + 1);
  CHECK(result == payload + "tail");
  CHECK(a.ReadFully(handle, 1, payload.size() + 4, result).code == KYTESTORE_READ_PAST_END &&
        result == payload + "tail");
  uint64_t position;
  OK(a.Tell(handle, position));
  CHECK(position == payload.size() + 4);
  OK(a.ReadFully(handle, position, 0, result));
  CHECK(result.empty());
  CHECK(a.ReadFully(handle, INT64_MAX, 2, result).code == KYTESTORE_INVALID_ARGUMENT);
  OK(a.CloseFile(handle));
  CHECK(a.ReadFully(handle, 0, 1, result).code == KYTESTORE_CLOSED);

  std::vector<FileSource> sources;
  for (unsigned i = 0; i < 519; ++i) sources.push_back({"empty-" + std::to_string(i), 0, {}});
  std::vector<BatchResult> rows;
  OK(a.IngestFiles("data/parts", sources, rows));
  for (const auto& row : rows) CHECK(row.status.ok() && row.entry.creation_time_ms > 0);
  size_t seen = 0;
  auto visit = [&](std::string_view name, const FileInfo& x) {
    CHECK(name.starts_with("/hdfs/data/") && x.creation_time_ms > 0);
    ++seen;
    return Status{};
  };
  OK(a.ListStatus("data", visit));
  CHECK(seen == 2);
  seen = 0;
  OK(a.ListFiles("data", false, visit));
  CHECK(seen == 1);
  seen = 0;
  OK(a.ListFiles("data", true, visit));
  CHECK(seen == 521);
  seen = 0;
  OK(a.ListStatus("data/link", visit));
  CHECK(seen == 1);
  CHECK(a.ListStatus("data", [](auto, auto&) { return Status{KYTESTORE_CANCELLED, {}}; }).code == KYTESTORE_CANCELLED);
  ContentSummary summary;
  OK(a.GetContentSummary("data", summary));
  CHECK(summary.file_count == 521 && summary.directory_count == 2 && summary.length == 2 * position);
  CHECK(a.GetContentSummary("missing", summary).code == KYTESTORE_NOT_FOUND && summary.file_count == 521);
  OK(a.GetContentSummary("data/link", summary));
  CHECK(summary.file_count == 1 && summary.directory_count == 0 && summary.length == position);
  OK(a.SetWorkingDirectory("/"));

  // Move a directory and a file away from their inode homes. The single,
  // batched and paginated forms must all resolve attributes from the home.
  auto place = [&](std::string prefix, uint16_t want) {
    for (unsigned i = 0;; ++i) {
      auto name = prefix + std::to_string(i);
      uint16_t owner;
      OK(a.ShardFor("/", name, owner));
      if (owner == want) return name;
    }
  };
  auto from = place("hdfs-dir-", 0), to = place("other-dir-", 1);
  auto alias = place("hdfs-file-", 1);
  OK(a.Mkdir("/" + from, info, DirectoryLayout::kLocal));
  const auto created = info.creation_time_ms;
  OK(a.CreateFile("/" + from + "/child", file, "xx"));
  OK(a.Link("/" + from + "/child", "/" + alias));
  OK(a.Rename("/" + from, "/" + to));
  OK(b.SetTimes("/" + to, 321));
  OK(b.SetTimes("/" + alias, 123));
  OK(a.Stat("/" + to, info));
  CHECK(info.directory && info.creation_time_ms == created && info.modification_time_ms == 321);
  OK(a.StatMany("/", {alias, to, to}, rows));
  CHECK(rows.size() == 3 && rows[0].status.ok() && rows[0].entry.modification_time_ms == 123);
  CHECK(rows[1].status.ok() && rows[2].entry.directory && rows[2].entry.modification_time_ms == 321);
  Listing listing;
  OK(a.ListShard("/", 1, {}, kMaxList, listing));
  seen = 0;
  for (const auto& item : listing.entries) {
    if (item.name == alias || item.name == to) {
      ++seen;
      CHECK(item.modification_time_ms == (item.name == alias ? 123 : 321));
    }
  }
  CHECK(seen == 2);
  OK(a.Mkdir("/hdfs-striped", info, {2}));
  CHECK(info.creation_time_ms > 0 && info.modification_time_ms == kTimeUnavailable);
  CHECK(a.SetTimes("/hdfs-striped", 1).code == KYTESTORE_UNSUPPORTED);
}

// Optional wall-clock test. A manual and an automatic lease idle on the
// same inode for longer than a full owner TTL.
void IdleLease(const Options& options, Client& a) {
  Client manual;
  auto opts = options;
  opts.auto_renew_files = false;
  OK(manual.Open(opts));
  FileHandle first, duplicate, unmanaged;
  OK(a.OpenFile("/idle", first, {.create = true}));
  OK(a.Dup(first, duplicate));
  OK(a.CloseFile(first));
  OK(manual.OpenFile("/idle", unmanaged));
  FileHandle abandoned_writer, renewed_writer, successor;
  OpenOptions writer{.create = true, .writer_mode = WriterMode::kExclusive};
  OK(manual.OpenFile("/manual-writer", abandoned_writer, writer));
  OK(a.OpenFile("/auto-writer", renewed_writer, writer));
  WriterLeaseInfo initial;
  OK(manual.GetWriterLease("/auto-writer", initial));
  CHECK(initial.active && initial.exclusive);
  CHECK(a.OpenFile("/manual-writer", successor, writer).code == KYTESTORE_BUSY);
  // A closed alias must not keep a discarded duplicate registered.
  Client abandoned;
  OK(abandoned.Open(options));
  FileHandle closed;
  OK(abandoned.OpenFile("/idle", closed));
  {
    FileHandle discarded;
    OK(abandoned.Dup(closed, discarded));
    OK(abandoned.CloseFile(closed));
  }
  const auto idle_start = abandoned.GetClientStats().token_renewal_batches;
  std::vector<FileHandle> many(69);
  for (auto& h : many) OK(a.OpenFile("/idle", h));
  const auto start = a.GetClientStats().token_renewal_batches;
  std::this_thread::sleep_for(std::chrono::milliseconds(kFileLeaseMs + 2500));
  FileInfo info;
  CHECK(abandoned.GetClientStats().token_renewal_batches == idle_start);
  CHECK(abandoned.FStat(closed, info).code == KYTESTORE_CLOSED);
  auto rpc = a.GetClientStats().token_renewal_batches - start;
  CHECK(rpc >= 4 && rpc < 20);  // Batched renewals for 70 leases on one owner and one extra writer.
  for (auto& h : many) {
    OK(a.FStat(h, info));
    OK(a.CloseFile(h));
  }
  OK(a.FStat(duplicate, info));
  CHECK(manual.FStat(unmanaged, info).code == KYTESTORE_CLOSED);
  OK(a.CloseFile(duplicate));
  OK(a.Unlink("/idle"));
  CHECK(manual.OpenFile("/auto-writer", successor, writer).code == KYTESTORE_BUSY);
  OK(a.Write(renewed_writer, "still live"));
  OK(a.OpenFile("/manual-writer", successor, writer));
  CHECK(manual.Write(abandoned_writer, "stale").code == KYTESTORE_CLOSED);
  CHECK(manual.RenewFile(abandoned_writer).code == KYTESTORE_CLOSED);
  OK(a.Write(successor, "new"));
  OK(a.CloseFile(successor));
  // The pre-renewal ID still identifies this writer after a full lease lifetime.
  WriterLeaseInfo current;
  OK(a.GetWriterLease("/auto-writer", current));
  CHECK(current.lease_id == initial.lease_id);
  OK(manual.RecoverLease("/auto-writer", initial.lease_id));
  CHECK(a.RenewFile(renewed_writer).code == KYTESTORE_CLOSED);
  CHECK(a.CloseFile(renewed_writer).code == KYTESTORE_CLOSED);
  OK(a.Unlink("/auto-writer"));
  OK(a.Unlink("/manual-writer"));
}
}  // namespace neofs::test
