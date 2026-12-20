#include "service/partition/layout.h"

#include <fcntl.h>
#include <sys/stat.h>

#include <filesystem>
#include <set>

#include "protocol/metadata_encoding.h"
#include "service/partition/resources.h"

namespace kyte::v2::local {
namespace {
using E = MetadataEncoding;
constexpr size_t header = 56, checksum = 4;
constexpr auto magic = "KYPART01";  // v1 fixes hash, byte order and image naming together.
Result ReadTable(const ChunkServerConfig& c, std::string& data) {
  auto path = std::filesystem::path(c.disk_meta_dir) / DiskLayout::kFile;
  IoUtil::Fd fd{open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
  if (fd.value < 0) {
    if (errno != ENOENT) return IoUtil::Error("open partition table");
    if (std::filesystem::exists(std::filesystem::path(c.disk_meta_dir) / "part-0") ||
        std::filesystem::exists(c.spdk.address + ".part-1"))
      return IoUtil::Corrupt("missing partition table");
    return {};
  }
  struct stat st {};
  if (fstat(fd.value, &st) < 0) return IoUtil::Error("stat partition table");
  if (!S_ISREG(st.st_mode) || st.st_size < off_t(header + 64 + checksum) ||
      st.st_size > off_t(header + 32 * kytestore::wire::RtcRoute::kMaxPartitions + checksum))
    return IoUtil::Corrupt("partition table length");
  data.resize(st.st_size);
  auto r = IoUtil::ReadAll(fd.value, data.data(), data.size());
  if (!r.ok()) return r;
  const auto payload = data.size() - checksum;
  if (data.compare(0, 8, magic) || E::Get(data.data() + 8, 8) != c.spdk.device_bytes ||
      E::Get(data.data() + 16, 8) != (payload - header) / 32 || (payload - header) % 32 ||
      E::Get(data.data() + payload, 4) != Crc32c({data.data(), payload}))
    return IoUtil::Corrupt("partition table format, image size or CRC mismatch");
  return {};
}
}  // namespace
Result DiskLayout::Inspect(ChunkServerConfig& c, unsigned available_workers) {
  unsigned count = 1;
  if (c.spdk.format) {
    count = c.partitions ? c.partitions : c.StoresChunksInFiles() ? 1 : Derive(c.spdk.device_bytes, c.partition_gib);
  } else {
    std::string data;
    auto r = ReadTable(c, data);
    if (!r.ok()) return r;
    if (!data.empty()) count = E::Get(data.data() + 16, 8);
    if (c.partitions && c.partitions != count) return {Code::kConflict, "partition-count differs from formatted disk"};
  }
  // The registry cannot know the on-disk hash domain before preflight.
  // Narrow only computed values. An explicit worker count remains a requirement.
  auto derived = [&](const char* key) {
    const auto it = c.origins.find(key);
    return it != c.origins.end() && it->second == ConfigOrigin::Derived;
  };
  if (!available_workers) return {Code::kBusy, "no RTC core outside helper CPUs"};
  const unsigned limit = std::min(count, available_workers);
  if (derived("rtc-workers") && c.placement.rtc_workers > limit) {
    c.placement.rtc_workers = limit;
    const auto memory = c.memory.limit_bytes >> 20;
    if (derived("spdk-memory-mib")) c.spdk.memory_mib = DiskResources::SpdkMiB(limit, memory);
    if (derived("request-dma-mib")) c.spdk.request_dma_mib = DiskResources::DmaMiB(c.spdk.memory_mib);
    if (derived("io-depth"))
      c.spdk.max_inflight_io = DiskResources::Depth(limit, memory, c.spdk.memory_mib, c.spdk.batch_pages);
    if (derived("max-inflight")) c.rpc.admission.max_inflight = DiskResources::Inflight(c.spdk.max_inflight_io);
    auto valid = ChunkServerConfigLoader::Validate(c);
    if (!valid.ok()) return valid;
  }
  const auto w = c.placement.rtc_workers;
  if (!w || w > count) return {Code::kInvalidArgument, "rtc-workers exceeds partition count on this disk"};
  if (c.rpc.admission.max_inflight < w || c.rpc.admission.max_inflight_bytes < w)
    return {Code::kInvalidArgument, "insufficient admission budget for rtc-workers"};
  if (w > 1 && c.rpc.listen_mode != kytestore::ChunkListenerMode::Tcp)
    return {Code::kUnsupported, "multi-RTC requires TCP"};
  if (count > 1) {
    if (c.StoresChunksInFiles() || c.io_engine == ChunkIoEngine::SpdkUring)
      return {Code::kUnsupported, "partitioned disks require SPDK AIO"};
    auto s = c.spdk;
    s.request_dma_mib /= w;
    s.max_inflight_io /= w;
    auto valid = SpdkOptionsValidator::Validate(s, false);
    if (!valid.ok()) return {Code::kInvalidArgument, "insufficient per-RTC budget: " + valid.message};
  }
  if (!c.partitions) c.origins["partition-count"] = ConfigOrigin::Derived;
  c.partitions = count;
  return {};
}
Result DiskLayout::Mount(const ChunkServerConfig& c, DiskMetadataDirectory& disk) {
  owner = disk.node_id();
  const auto n = c.partitions;
  std::string data;
  if (!c.spdk.format) {
    auto r = ReadTable(c, data);
    if (!r.ok()) return r;
    if (data.size() != header + 32 * n + checksum || data.compare(24, 32, disk.disk_id()))
      return IoUtil::Corrupt("partition table disk identity mismatch");
    std::set<std::string> unique;
    for (unsigned i = 0; i < n; ++i) {
      auto id = data.substr(header + i * 32, 32);
      if (!E::ValidStorageId(id) || !unique.insert(id).second) return IoUtil::Corrupt("invalid partition identity");
      ids.push_back(std::move(id));
    }
    return {};
  }
  data.resize(header);
  data.replace(0, 8, magic);
  E::Put(data.data() + 8, c.spdk.device_bytes, 8);
  E::Put(data.data() + 16, n, 8);
  data.replace(24, 32, disk.disk_id());
  for (unsigned i = 0; i < n; ++i) {
    ids.emplace_back();
    auto r = StoreIdentity::RandomId(ids.back());
    if (!r.ok()) return r;
    data += ids.back();
  }
  const uint32_t crc = Crc32c(data);
  data.resize(data.size() + checksum);
  E::Put(data.data() + data.size() - checksum, crc, 4);
  // Format is exclusive. A torn table or an incomplete set of children
  // must fail recovery, never fall through to the legacy single-store format.
  IoUtil::Fd fd{openat(disk.fd(), kFile, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600)};
  if (fd.value < 0) return IoUtil::Error("create partition table");
  auto r = IoUtil::WriteDirect(fd.value, data.data(), data.size(), 0, "write partition table");
  if (r.ok()) r = IoUtil::Sync(fd.value);
  return r.ok() ? IoUtil::Sync(disk.fd(), true) : r;
}
Result DiskLayout::Open(unsigned p, ChunkServerConfig& c, DiskMetadataDirectory& identity) const {
  const auto w = c.placement.rtc_workers;
  auto& s = c.spdk;
  s.partition = p;
  s.partitions = c.partitions;
  s.workers = w;
  s.request_dma_mib /= w;
  s.max_inflight_io /= w;
  s.handles.max_open_handles = std::max<size_t>(1, s.handles.max_open_handles / c.partitions);
  s.handle_cache_bytes /= c.partitions;
  c.journal.owner_io = true;
  c.store.tail_cache_bytes /= c.partitions;
  auto part = std::string("part-") + std::to_string(p);
  const auto dir = std::filesystem::path(c.disk_meta_dir) / part;
  s.address = Image(s.address, p);
  if (s.format) {
    if (p) {
      IoUtil::Fd file{open(s.address.c_str(), O_CREAT | O_EXCL | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600)};
      if (file.value < 0 || ftruncate(file.value, s.device_bytes) || fsync(file.value))
        return IoUtil::Error("create sparse partition");
      IoUtil::Fd parent{open(c.disk_data_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
      if (parent.value < 0 || fsync(parent.value)) return IoUtil::Error("sync image directory");
    }
    if (mkdir(dir.c_str(), 0700)) return IoUtil::Error("create partition metadata directory");
    IoUtil::Fd parent{open(c.disk_meta_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
    if (parent.value < 0 || fsync(parent.value)) return IoUtil::Error("sync partition metadata directory");
  }
  struct stat st {};
  if (lstat(s.address.c_str(), &st) || !S_ISREG(st.st_mode) || uint64_t(st.st_size) != s.device_bytes)
    return IoUtil::Corrupt("missing or resized partition image");
  if (lstat(dir.c_str(), &st) || !S_ISDIR(st.st_mode)) return IoUtil::Corrupt("missing partition metadata directory");
  c.disk_meta_dir = dir;
  return identity.Open(c.disk_meta_dir, owner, s.format, ids.at(p));
}
PhotonChunkServerOptions DiskLayout::Rpc(const PhotonChunkServerOptions& input, unsigned index) {
  auto o = input;
  const unsigned workers = o.rtc_cpus.size();
  if (workers < 2) return o;
  auto share = [&](auto v) { return v / workers + (index < v % workers); };
  o.connections.max_connections = share(o.connections.max_connections);
  o.admission.max_inflight = share(o.admission.max_inflight);
  o.admission.max_inflight_bytes = share(o.admission.max_inflight_bytes);
  for (auto* r : {&o.admission.control, &o.admission.read, &o.admission.write}) {
    if (r->max_qps) r->max_qps = std::max<uint64_t>(1, share(r->max_qps));
    if (r->mib_per_second) r->mib_per_second = std::max<uint64_t>(1, share(r->mib_per_second));
  }
  return o;
}
}  // namespace kyte::v2::local
