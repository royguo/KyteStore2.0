#include "catalog.h"

#include <sys/random.h>

#include <array>
#include <cerrno>
#include <filesystem>

namespace kytestore_rocksdb {
IOStatus ToIO(const kytestore::Status& s, const std::string& op) {
  if (s.ok()) return IOStatus::OK();
  std::string detail = op + " (" + kytestore_status_label(s.code) + ")";
  if (s.cause_code != KYTESTORE_OK) detail += std::string(" caused by ") + kytestore_status_label(s.cause_code);
  switch (s.code) {
    case KYTESTORE_NOT_FOUND:
      return IOStatus::NotFound(detail);
    case KYTESTORE_INVALID_ARGUMENT:
      return IOStatus::InvalidArgument(detail);
    case KYTESTORE_UNSUPPORTED:
      return IOStatus::NotSupported(detail);
    case KYTESTORE_NO_SPACE:
      return IOStatus::NoSpace(detail);
    case KYTESTORE_CORRUPTION:
    case KYTESTORE_CRC_FAILED:
      return IOStatus::Corruption(detail);
    case KYTESTORE_BUSY:
    case KYTESTORE_ALREADY_EXISTS:
    case KYTESTORE_CONFLICT:
      return IOStatus::Busy(detail);
    default:
      return IOStatus::IOError(detail);
  }
}

bool SameId(kytestore::BlobId x, kytestore::BlobId y) { return x.high == y.high && x.low == y.low; }

static std::string Hex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : bytes) {
    result += digits[byte >> 4];
    result += digits[byte & 15];
  }
  return result;
}

IOStatus Catalog::Connect(const Connection& c, bool create_missing_namespace) {
  std::filesystem::path path(c.directory);
  for (const auto& component : path) {
    if (component == "..") return IOStatus::InvalidArgument("parent traversal in database directory");
  }
  auto directory = path.relative_path().lexically_normal().generic_string();
  while (!directory.empty() && directory.back() == '/') directory.pop_back();
  if (directory.empty() || directory == "." || directory.size() > 192 || directory.find('\0') != std::string::npos ||
      c.endpoints.empty() || !c.replicas || c.replicas > KYTESTORE_BLOB_MAX_GROUP_UNITS) {
    return IOStatus::InvalidArgument("invalid database directory (1..192 bytes), endpoints or replica count");
  }
  root_ = "rocksdb/v1/" + Hex(directory) + "/";
  replicas_ = c.replicas;
  namespace_id_ = kytestore::ResolveNamespaceId(c.namespace_id);
  if (c.namespace_name.size() > KYTESTORE_NAMESPACE_NAME_MAX || c.namespace_name.find('\0') != std::string::npos)
    return IOStatus::InvalidArgument("invalid namespace name");
  kytestore::SdkOptions options;
  options.coordinator_endpoints = c.endpoints;
  auto s = ToIO(sdk_.Initialize(options), "initialize SDK");
  return s.ok() ? OpenNamespace(c.namespace_name, create_missing_namespace) : s;
}

IOStatus Catalog::OpenNamespace(const std::string& name, bool create_missing) {
  if (namespace_id_ == KYTESTORE_DEFAULT_NAMESPACE_ID) {
    if (!name.empty() && name != "default") return IOStatus::InvalidArgument("namespace 1 is named default");
    return IOStatus::OK();
  }
  const auto label = "namespace " + std::to_string(namespace_id_);
  bool found = false;
  const auto lookup = [&]() -> IOStatus {
    // List starts strictly after the cursor. Read one entry even at the maximum ID.
    kytestore::NamespacePage page;
    auto s = sdk_.ListNamespaces(namespace_id_ - 1, 1, page);
    if (!s.ok()) return ToIO(s, "look up " + label);
    found = !page.entries.empty() && page.entries.front().id == namespace_id_;
    if (found && !name.empty() && name != page.entries.front().name)
      return IOStatus::InvalidArgument(label + " is named " + page.entries.front().name, name);
    return IOStatus::OK();
  };
  auto s = lookup();
  if (!s.ok() || found) return s;
  if (!create_missing) return IOStatus::NotFound(label);
  if (name.empty()) return IOStatus::NotFound(label + " is missing; supply its name to create it");
  auto created = sdk_.CreateNamespace(namespace_id_, name);
  if (created.code != KYTESTORE_ALREADY_EXISTS && created.code != KYTESTORE_OUTCOME_UNKNOWN)
    return ToIO(created, "create " + label);
  // Another opener can win either unique claim, or our own reply can be lost. Confirm the exact binding.
  s = lookup();
  if (!s.ok() || found) return s;
  if (created.code == KYTESTORE_ALREADY_EXISTS) return IOStatus::InvalidArgument("namespace name already in use", name);
  return ToIO(created, "create " + label);
}

IOStatus Catalog::Find(const std::string& name, kytestore::BlobId* id) const {
  return ToIO(sdk_.LookupBlobId(root_ + name, *id, namespace_id_), name);
}

IOStatus Catalog::Create(const std::string& name, kytestore::BlobId* id, bool data) {
  const auto path = root_ + name;
  kytestore::BlobCreateOptions opts;
  opts.blob_name = path;
  opts.capacity_bytes = data ? KYTESTORE_BLOB_MAX_CAPACITY_BYTES : 1;
  opts.expected_blob_size_bytes = data ? 4U << 20 : 1;
  opts.replica_count = replicas_;
  opts.namespace_id = namespace_id_;
  return ToIO(sdk_.CreateBlob(opts, *id), name);
}

IOStatus Catalog::Link(kytestore::BlobId id, const std::string& name) {
  return ToIO(sdk_.HardLinkBlob(id, root_ + name), name);
}
IOStatus Catalog::Unlink(kytestore::BlobId id, const std::string& name) {
  return ToIO(sdk_.UnlinkBlob(id, root_ + name), name);
}
IOStatus Catalog::Rename(kytestore::BlobId id, const std::string& from, const std::string& to, bool replace) {
  return ToIO(sdk_.RenameBlob(id, root_ + from, root_ + to,
                              replace ? kytestore::RenameMode::ReplaceExisting : kytestore::RenameMode::NoReplace),
              from + " -> " + to);
}

IOStatus Catalog::List(const std::string& prefix, std::vector<kytestore::BlobBinding>* items) const {
  items->clear();
  kytestore::BlobListPage page;
  std::string cursor;
  do {
    auto s = ToIO(sdk_.ListBlobs(root_ + prefix, cursor, KYTESTORE_BLOB_NAME_PAGE_MAX, page, namespace_id_), prefix);
    if (!s.ok()) return s;
    if (!page.entries.empty()) cursor = page.entries.back().name;
    for (auto& entry : page.entries) {
      entry.name.erase(0, root_.size());
      items->push_back(std::move(entry));
    }
  } while (page.has_more);
  return IOStatus::OK();
}

IOStatus Catalog::Acquire(const std::string& name) {
  auto s = Create(name, &identity_);
  if (s.ok()) registration_ = name;
  return s;
}

IOStatus Catalog::CheckMaintenance() const {
  kytestore::BlobId id{};
  auto s = Find("maintenance", &id);
  if (s.IsNotFound()) return IOStatus::OK();
  return s.ok() ? IOStatus::Busy("offline maintenance owns the directory") : s;
}

IOStatus Catalog::Enter(Mode mode) {
  auto s = CheckMaintenance();
  if (!s.ok()) return s;
  std::string name = "members/primary";
  if (mode == Mode::Secondary) {
    std::array<char, 16> bytes{};
    ssize_t count;
    do {
      count = getrandom(bytes.data(), bytes.size(), 0);
    } while (count == -1 && errno == EINTR);
    if (count != static_cast<ssize_t>(bytes.size())) return IOStatus::IOError("getrandom for Secondary registration");
    name = "members/secondary-" + Hex({bytes.data(), bytes.size()});
  }
  s = Acquire(name);
  if (!s.ok()) return s;
  // Either the collector sees our registration, or this second lookup sees its gate before RocksDB can read.
  s = CheckMaintenance();
  if (!s.ok()) {
    auto cleanup = Leave();
    if (!cleanup.ok()) return cleanup;
  }
  return s;
}

IOStatus Catalog::Leave() {
  if (registration_.empty()) return IOStatus::OK();
  auto s = Unlink(identity_, registration_);
  if (s.ok() || s.IsNotFound()) {
    registration_.clear();
    return IOStatus::OK();
  }
  return s;
}

std::string Catalog::Temporary() {
  return "staging/" + std::to_string(identity_.high) + "-" + std::to_string(identity_.low) + "-" +
         std::to_string(sequence_.fetch_add(1));
}

IOStatus Catalog::Owners(std::vector<Owner>* result) {
  result->clear();
  std::vector<kytestore::BlobBinding> members;
  auto s = List("members/", &members);
  if (!s.ok()) return s;
  kytestore::BlobId gate{};
  s = Find("maintenance", &gate);
  if (s.ok())
    members.push_back({"maintenance", gate});
  else if (!s.IsNotFound())
    return s;
  for (const auto& member : members) {
    std::string id;
    s = ToIO(kytestore::FormatBlobId(member.id, id), "format owner ID");
    if (!s.ok()) return s;
    result->push_back({member.name, id});
  }
  return IOStatus::OK();
}

IOStatus Catalog::Release(const Owner& owner) {
  auto prefix = std::string_view("members/secondary-");
  bool secondary = owner.name.starts_with(prefix) && owner.name.size() == prefix.size() + 32 &&
                   owner.name.find_first_not_of("0123456789abcdef", prefix.size()) == std::string::npos;
  if (!secondary && owner.name != "members/primary" && owner.name != "maintenance")
    return IOStatus::InvalidArgument("unknown registration");
  kytestore::BlobId id{};
  auto s = ToIO(kytestore::ParseBlobId(owner.id, id), "parse expected owner ID");
  if (!s.ok()) return s;
  if (kytestore_blob_namespace_id(id) != namespace_id_)
    return IOStatus::InvalidArgument("owner ID belongs to a different namespace");
  return Unlink(id, owner.name);
}

IOStatus Catalog::CollectPrefix(const std::string& prefix) {
  kytestore::BlobListPage page;
  do {
    // The gate prevents new entries. Each completed page removes the names at the start of this prefix.
    auto s = ToIO(sdk_.ListBlobs(root_ + prefix, {}, KYTESTORE_BLOB_NAME_PAGE_MAX, page, namespace_id_), prefix);
    if (!s.ok()) return s;
    for (const auto& file : page.entries) {
      s = ToIO(sdk_.UnlinkBlob(file.id, file.name), file.name);
      if (!s.ok()) return s;
    }
  } while (page.has_more);
  return IOStatus::OK();
}

IOStatus Catalog::Collect() {
  auto s = Acquire("maintenance");
  if (!s.ok()) return s;
  kytestore::BlobListPage members;
  s = ToIO(sdk_.ListBlobs(root_ + "members/", {}, 1, members, namespace_id_), "check registrations");
  if (s.ok() && !members.entries.empty()) s = IOStatus::Busy("database instances are registered");
  if (s.ok()) s = CollectPrefix("retired/");
  if (s.ok()) s = CollectPrefix("staging/");
  auto unlock = Leave();
  return s.ok() ? unlock : s;
}
}  // namespace kytestore_rocksdb
