#include "server/inspect.h"

#include <cstdio>

#include "inspection/page.h"
#include "sdk/path/path.h"

namespace neofs::inspection {
static_assert(kPath == sdk::kMaxPathBytes);
// Hex names preserve arbitrary filename bytes. String IDs and offsets avoid
// losing precision in JavaScript. Never echo the query path.
static std::string Num(uint64_t n) { return '"' + std::to_string(n) + '"'; }
static std::string Blob(SegmentId id) {
  char hex[33];
  std::snprintf(hex, sizeof(hex), "%016lx%016lx", id.high, id.low);
  return '"' + std::string(hex) + '"';
}

static void AppendPage(const Page& p, std::string& out) {
  out += ",\"meta_blob\":" + Blob(p.head.head) + ",\"published\":" + Num(p.head.length) + ",\"files\":" + Num(p.files) +
         ",\"directories\":" + Num(p.directories) + ",\"user_bytes\":" + Num(p.user_bytes) +
         ",\"meta_bytes\":" + Num(p.meta_bytes) + ",\"data_bytes\":" + Num(p.data_bytes) + ",\"next\":" + Num(p.next) +
         ",\"items\":[";
  for (auto& i : p.items) {
    if (&i != p.items.data()) out += ',';
    out += "{\"inode\":" + Num(i.id) + ",\"size\":" + Num(i.size) + ",\"links\":" + Num(i.links) +
           ",\"created\":" + Num(i.created) + ",\"modified\":" + Num(i.modified) +
           ",\"inline_bytes\":" + Num(i.inline_bytes) + ",\"first_shard\":" + Num(i.first_shard) +
           ",\"width\":" + Num(i.width) + "}";
  }
  out += "],\"extents\":[";
  for (auto& e : p.extents) {
    if (&e != p.extents.data()) out += ',';
    out += "{\"offset\":" + Num(e.block * kMaxFileBytes) + ",\"length\":" + Num(e.length) +
           ",\"blob\":" + Blob(e.segment) + ",\"payload\":" + Num(e.offset) +
           ",\"start\":" + Num(e.offset - kDataHeader) + ",\"stored\":" + Num(e.Stored()) + "}";
  }
  out += "]";
}

// Walk the same (placement slot, exclusive name) order as ListDirectory.
// Release the home FIFO before issuing any List RPC, including a local one.
// Never fan out to all inode owners. A remote size is unknown until selected.
static Status Children(const Query& q, uint16_t count, auto call, std::string& out) {
  auto range = Placement(q.inode, count);
  if (q.after >= range.Size()) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto slot = static_cast<uint16_t>(q.after);
  auto after = q.cursor;
  if (!after.empty() && (!ValidName(after) || Route(q.inode, after, count) != range.At(slot)))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  size_t remaining = kPage;
  out += ",\"entries\":[";
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1200);
  for (unsigned calls = 0; remaining && slot < range.Size() && calls < 32; ++calls) {
    if (calls && std::chrono::steady_clock::now() >= deadline) break;
    const auto shard = range.At(slot);
    Reply reply;
    Request req{Op::List, q.inode, after, 0, {}, uint32_t(remaining)};
    if (auto s = call(shard, req, reply); !s.ok()) return s;
    if (reply.entries.size() > remaining || (reply.more && reply.entries.size() != remaining))
      return Error(KYTESTORE_PROTOCOL_ERROR);
    for (const auto& e : reply.entries) {
      if (!ValidName(e.name) || e.inode == kRoot || !ValidDirectory(e.inode, count) ||
          (!e.directory && IsStriped(e.inode)) || Route(q.inode, e.name, count) != shard)
        return Error(KYTESTORE_PROTOCOL_ERROR);
      const auto home = static_cast<uint16_t>(e.inode);
      if (remaining != kPage) out += ',';
      --remaining;
      out += "{\"name\":\"" + Hex(e.name) + "\",\"inode\":" + Num(e.inode) +
             ",\"directory\":" + (e.directory ? "true" : "false") + ",\"shard\":" + Num(home) +
             ",\"name_shard\":" + Num(shard);
      if (shard == home && !e.directory) out += ",\"size\":" + Num(e.size);
      if (shard == home && e.modification_time_ms >= 0) out += ",\"modified\":" + Num(e.modification_time_ms);
      out += "}";
    }
    if (reply.more)
      after = reply.entries.back().name;
    else {
      after.clear();
      ++slot;
    }
  }
  out += "]";
  if (slot < range.Size()) out += ",\"resume\":{\"after\":" + Num(slot) + ",\"cursor\":\"" + Hex(after) + "\"}";
  return {};
}

static std::string Json(std::string_view status, const std::string& body) {
  return "HTTP/1.1 " + std::string(status) +
         "\r\nContent-Type: application/json\r\nConnection: close\r\n"
         "Cache-Control: no-store\r\nContent-Length: " +
         std::to_string(body.size()) + "\r\n\r\n" + body;
}

static std::string Http(kytestore_status_t code, const std::string& body) {
  using kytestore::plugin::ErrorReply;
  switch (code) {
    case KYTESTORE_OK:
      return Json("200 OK", body);
    case KYTESTORE_INVALID_ARGUMENT:
      return ErrorReply("400 Bad Request");
    case KYTESTORE_NOT_FOUND:
      return Json("404 Not Found", R"({"error":"not_found"})");
    case KYTESTORE_REQUEST_TOO_LARGE:
      return ErrorReply("414 URI Too Long");
    case KYTESTORE_CONFLICT:
      return ErrorReply("409 Conflict");
    case KYTESTORE_BUSY:
      return ErrorReply("429 Too Many Requests");
    case KYTESTORE_CORRUPTION:
    case KYTESTORE_CRC_FAILED:
      return ErrorReply("500 Internal Server Error");
    default:
      return ErrorReply("503 Service Unavailable");
  }
}
kytestore::plugin::ManagementGet Endpoint::Handler(bool enabled) {
  if (!enabled) return {};
  return [this](std::string_view target, kytestore::plugin::Response& result) -> std::string {
    if (!target.starts_with(kPrefix)) return kytestore::plugin::ErrorReply("404 Not Found");
    Query q;
    if (!Query::Parse(target, q)) return Http(KYTESTORE_INVALID_ARGUMENT, {});
    if (active_.valid() && active_.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
      return Http(KYTESTORE_BUSY, {});
    auto promise = std::make_shared<std::promise<std::string>>();
    auto response = promise->get_future().share();
    auto s = runtime_.Post([this, q = std::move(q), promise](kytestore_status_t code) noexcept {
      try {
        std::string json;
        if (!code) code = manager_.Inspect(info_, q, json).code;
        promise->set_value(Http(code, json));
      } catch (...) {
        promise->set_exception(std::current_exception());
      }
    });
    if (!s.ok()) return Http(s.code, {});
    result = active_ = std::move(response);
    return {};
  };
}
}  // namespace neofs::inspection

namespace neofs {
Status ShardManager::Inspect(const FilesystemInfo& info, const inspection::Query& q, std::string& out) {
  using inspection::Num;
  if (!node_.inspection || !q.Valid() || q.shard >= info.shard_count) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (q.cluster != info.cluster_id || q.ns != info.namespace_id || q.filesystem != info.filesystem_id ||
      q.nm != info_.sdk_id)
    return Error(KYTESTORE_CONFLICT);
  uint16_t shard = q.shard;
  Inode inode = kRoot;
  bool directory = true;
  if (q.view == "path") {
    // Names can be remote from their inodes after a hard link or move.
    // Only resolve identities here. Fetch details from the current home.
    if (!sdk::internal::ValidPath(q.path)) return Error(KYTESTORE_INVALID_ARGUMENT);
    std::string_view path(q.path);
    if (path == "/") path = {};
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1700);
    // Limit the number of queued lookups even for paths of one-byte names.
    size_t budget = 256;
    while (!path.empty()) {
      if (!budget) return Error(KYTESTORE_REQUEST_TOO_LARGE);
      --budget;
      if (!directory) return Error(KYTESTORE_NOT_FOUND);
      if (std::chrono::steady_clock::now() >= deadline) return Error(KYTESTORE_DEADLINE_EXCEEDED);
      auto name = sdk::internal::NextName(path);
      Reply reply;
      auto s = Call(Route(inode, name, info.shard_count),
                    {Op::Lookup, inode, std::string(name), 0, {}, kLookupIdentity}, reply);
      if (!s.ok()) return s;
      if (reply.entries.size() != 1 || reply.entries[0].name != name) return Error(KYTESTORE_PROTOCOL_ERROR);
      inode = reply.entries[0].inode;
      directory = reply.entries[0].directory;
      if (inode == kRoot || !ValidDirectory(inode, info.shard_count)) return Error(KYTESTORE_CORRUPTION);
    }
    shard = inode == kRoot ? 0 : uint16_t(inode);
  }
  uint64_t owner = 0, fence = 0;
  if (!routes_.Owner(shard, owner, &fence).ok()) return Error(KYTESTORE_UNAVAILABLE);
  out = "{\"cluster\":" + Num(q.cluster) + ",\"ns\":" + Num(q.ns) + ",\"filesystem\":" + Num(q.filesystem) +
        ",\"nm\":" + Num(q.nm) + ",\"shard\":" + Num(shard) + ",\"owner\":" + Num(owner) + ",\"fence\":" + Num(fence);
  if (q.view == "path") {
    out += ",\"inode\":" + Num(inode) + ",\"directory\":" + (directory ? "true" : "false");
  } else {
    if (owner != q.nm || (q.fence && fence != q.fence)) return Error(KYTESTORE_CONFLICT);
    auto local = Lookup(shard);
    auto live = [&] {
      return local && local->backend.Fence() == fence && local->backend.Live() && local->service.Healthy() &&
             routes_.Matches(shard, fence);
    };
    if (!live()) return Error(KYTESTORE_UNAVAILABLE);
    if (q.view == "space") {
      // Read only the existing shard-zero reports. A handoff can invalidate
      // a slot before its stale timer expires. Do not attribute it to the new NM.
      if (q.after >= info.shard_count) return Error(KYTESTORE_INVALID_ARGUMENT);
      const size_t count = std::min<uint64_t>(64, info.shard_count - q.after);
      std::vector<space::Sample> reports(count);
      local->registry->ReadPage(q.after, reports, ShardLeases::Now());
      out += ",\"total\":" + Num(info.shard_count) + ",\"reports\":[";
      for (size_t i = 0; i < count; ++i) {
        if (i) out += ',';
        const auto& r = reports[i];
        uint64_t nm = 0, lease = 0;
        if (!r.fence || !routes_.Owner(r.shard, nm, &lease).ok() || lease != r.fence) {
          out += "null";
          continue;
        }
        out += "{\"shard\":" + Num(r.shard) + ",\"owner\":" + Num(nm) + ",\"user\":" + Num(r.usage.user_bytes) +
               ",\"physical\":" + Num(space::Physical(r.usage)) + ",\"gc\":" + Num(space::Backlog(r.usage)) +
               ",\"files\":" + Num(r.usage.file_count) + "}";
      }
      out += "]}";
      return live() ? Status{} : Error(KYTESTORE_CONFLICT);
    }
    inspection::Page page(q);
    auto s = local->service.Inspect(page);
    if (!live()) return Error(KYTESTORE_CONFLICT);
    if (!s.ok()) return s;
    inspection::AppendPage(page, out);
    if (q.view == "children") {
      auto list = [&](uint16_t target, const Request& r, Reply& reply) { return Call(target, r, reply); };
      s = inspection::Children(q, info.shard_count, list, out);
      if (!live()) return Error(KYTESTORE_CONFLICT);
      if (!s.ok()) return s;
    }
  }
  out += "}";
  return {};
}
}  // namespace neofs
