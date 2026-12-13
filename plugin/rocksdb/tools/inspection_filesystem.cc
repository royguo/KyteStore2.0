#include <rocksdb/env.h>
#include <rocksdb/utilities/object_registry.h>

#include <cstdio>
#include <cstdlib>
#include <string_view>

#include "filesystem.h"
#include "inspection.h"
#include "namespace_args.h"

namespace kytestore_rocksdb {
class InspectionLogger final : public rocksdb::Logger {
 public:
  InspectionLogger() : Logger(rocksdb::InfoLogLevel::WARN_LEVEL) {}
  void Logv(const rocksdb::InfoLogLevel level, const char* format, va_list args) override {
    if (level >= rocksdb::InfoLogLevel::WARN_LEVEL && level != rocksdb::InfoLogLevel::HEADER_LEVEL) Logv(format, args);
  }
  void Logv(const char* format, va_list args) override {
    std::vfprintf(stderr, format, args);
    std::fputc('\n', stderr);
  }
};

// Upstream Secondary opens a private diagnostic LOG. Route that single virtual directory to stderr.
class InspectionFileSystem final : public rocksdb::FileSystemWrapper {
 public:
  explicit InspectionFileSystem(std::shared_ptr<Catalog> catalog)
      : FileSystemWrapper(NewFileSystem(std::move(catalog), Mode::Secondary)) {}
  const char* Name() const override { return kInspectionFs; }
  rocksdb::IOStatus GetAbsolutePath(const std::string& path, const rocksdb::IOOptions& opts, std::string* result,
                                    rocksdb::IODebugContext* dbg) override {
    if (path != kInspectionLog) return target()->GetAbsolutePath(path, opts, result, dbg);
    *result = path;
    return rocksdb::IOStatus::OK();
  }
  rocksdb::IOStatus CreateDirIfMissing(const std::string& path, const rocksdb::IOOptions& opts,
                                       rocksdb::IODebugContext* dbg) override {
    return path == kInspectionLog ? rocksdb::IOStatus::OK() : target()->CreateDirIfMissing(path, opts, dbg);
  }
  rocksdb::IOStatus FileExists(const std::string& path, const rocksdb::IOOptions& opts,
                               rocksdb::IODebugContext* dbg) override {
    return path == log_file_ ? rocksdb::IOStatus::NotFound(path) : target()->FileExists(path, opts, dbg);
  }
  rocksdb::IOStatus NewLogger(const std::string& path, const rocksdb::IOOptions& opts,
                              std::shared_ptr<rocksdb::Logger>* result, rocksdb::IODebugContext* dbg) override {
    if (path != log_file_) return target()->NewLogger(path, opts, result, dbg);
    *result = std::make_shared<InspectionLogger>();
    return rocksdb::IOStatus::OK();
  }

 private:
  const std::string log_file_ = std::string(kInspectionLog) + "/LOG";  // Virtual Secondary diagnostic log.
};

static rocksdb::FileSystem* OpenInspection(const std::string&, std::unique_ptr<rocksdb::FileSystem>* result,
                                           std::string* error) {
  const char* seeds = std::getenv(kInspectionSeeds);
  const char* directory = std::getenv(kInspectionDirectory);
  const char* ns = std::getenv(kInspectionNamespaceId);
  const char* owner = std::getenv(kInspectionOwner);
  if (!seeds || !directory || !owner || !std::string_view(owner).starts_with("members/secondary-")) {
    *error = "Start online tools with kyte-rocksdb-admin COORDINATOR_SEEDS DB_DIRECTORY inspect";
    return nullptr;
  }
  Connection connection{seeds, directory};
  if (!ns || !ParseNamespaceId(ns, connection.namespace_id)) {
    *error = "Missing or invalid inspection namespace ID";
    return nullptr;
  }
  auto catalog = std::make_shared<Catalog>();
  auto status = catalog->Connect(connection);
  kytestore::BlobId pin{};
  if (status.ok()) status = catalog->Find(owner, &pin);
  if (!status.ok()) {
    *error = status.ToString();
    return nullptr;
  }
  *result = std::make_unique<InspectionFileSystem>(std::move(catalog));
  return result->get();
}

static const auto inspection_factory =
    rocksdb::ObjectLibrary::Default() -> AddFactory<rocksdb::FileSystem>(kInspectionFs, OpenInspection);
}  // namespace kytestore_rocksdb
