#include <iostream>
#include <vector>

#include "../arguments.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore::tools {
static constexpr std::string_view kUsage = R"(blob_tool COMMAND [--coordinator HOST:PORT,...] [options]
  namespace-create --namespace-id ID --name NAME [--description TEXT]
  namespace-rename --namespace-id ID --name NEW
  namespace-delete --namespace-id ID
  namespace-list [--after-id ID] [--limit 1..64]
  list [--namespace-id ID] [--prefix NAME] [--after NAME] [--limit 1..256]
  lookup --name NAME [--namespace-id ID]
  stat|check --id ID
  create --name NAME --capacity BYTES [--namespace-id ID] [--layout replica|ec_aw|ec_uaw]
         [--copies N | --data N --parity N --stripe BYTES]
  link|unlink --id ID --name NAME
  rename --id ID --name OLD --new-name NEW [--mode no-replace|replace-existing]
  delete --id ID
check reads the published retained interval through the SDK. A hard link appears as a separate listing entry.
)";

static int Failed(const Status& s) {
  std::cerr << "status=" << kytestore_status_label(s.code) << " cause=" << kytestore_status_label(s.cause_code) << '\n';
  return 1;
}
static std::string Text(BlobId id) {
  std::string text;
  if (!FormatBlobId(id, text).ok()) throw std::runtime_error("invalid Blob ID from the service");
  return text;
}
// Keep one physical line per binding, including names that contain whitespace or arbitrary non-UTF-8 bytes.
static std::string Escape(std::string_view name) {
  constexpr char hex[] = "0123456789ABCDEF";
  std::string out;
  for (unsigned char c : name) {
    if (c >= 33 && c <= 126 && c != '%')
      out += static_cast<char>(c);
    else {
      out += '%';
      out += hex[c >> 4];
      out += hex[c & 15];
    }
  }
  return out;
}

static int Inspect(Sdk& sdk, BlobId id, bool read) {
  BlobStat stat;
  auto s = sdk.StatBlob(id, stat);
  if (!s.ok()) return Failed(s);
  std::cout << "id=" << Text(id) << " capacity=" << stat.capacity_bytes << " start=" << stat.first_valid_offset
            << " eof=" << stat.used_size_bytes << " links=" << stat.link_count
            << " layout=" << unsigned(stat.replica_type) << " copies=" << stat.replica_count
            << " data=" << stat.ec.data_units << " parity=" << stat.ec.parity_units
            << " stripe=" << stat.ec.stripe_size_bytes << '\n';
  if (!read) return 0;
  BlobHandle handle;
  s = sdk.OpenBlob(id, BlobOpenMode::ReadOnly, handle);
  if (!s.ok()) return Failed(s);
  // Verify the published interval captured by Stat. Read recovery and page CRC checks follow the regular SDK path.
  std::vector<char> block(1U << 20);
  for (uint64_t offset = stat.first_valid_offset; offset < stat.used_size_bytes;) {
    const auto length = std::min<uint64_t>(block.size(), stat.used_size_bytes - offset);
    size_t got = 0;
    s = handle.PRead(offset, block.data(), length, got);
    if (!s.ok() || got != length) {
      std::cerr << "offset=" << offset << " requested=" << length << " received=" << got << '\n';
      return Failed(s.ok() ? Status{KYTESTORE_LENGTH_OVERFLOW, "short read"} : s);
    }
    offset += got;
  }
  s = handle.Close();
  if (!s.ok()) return Failed(s);
  std::cout << "readable_bytes=" << stat.used_size_bytes - stat.first_valid_offset << '\n';
  return 0;
}
static int Run(std::string_view cmd, const Arguments& args) {
  Sdk sdk;
  auto s = sdk.Initialize({args.Coordinators()});
  if (!s.ok()) return Failed(s);
  if (cmd == "namespace-list") {
    args.Only({"--after-id", "--limit"});
    NamespacePage page;
    s = sdk.ListNamespaces(args.Number<uint16_t>("--after-id", 0), args.Number<uint32_t>("--limit", 64), page);
    if (!s.ok()) return Failed(s);
    std::cout << "id\tname\tsoft_deleted\tdescription\n";
    for (const auto& e : page.entries)
      std::cout << e.id << '\t' << Escape(e.name) << '\t' << (e.soft_deleted ? "true" : "false") << '\t'
                << Escape(e.description) << '\n';
    std::cout << "has_more=" << page.has_more << '\n';
    return 0;
  }
  if (cmd == "namespace-create" || cmd == "namespace-rename" || cmd == "namespace-delete") {
    const auto id = args.Number<uint16_t>("--namespace-id", 0);
    if (!id) throw std::invalid_argument("expected a positive --namespace-id");
    if (cmd == "namespace-create") {
      args.Only({"--namespace-id", "--name", "--description"});
      s = sdk.CreateNamespace(id, args.Required("--name"), args.Get("--description"));
    } else if (cmd == "namespace-rename") {
      args.Only({"--namespace-id", "--name"});
      s = sdk.RenameNamespace(id, args.Required("--name"));
    } else {
      args.Only({"--namespace-id"});
      s = sdk.SoftDeleteNamespace(id);
    }
    return s.ok() ? 0 : Failed(s);
  }
  if (cmd == "list") {
    args.Only({"--prefix", "--after", "--limit", "--namespace-id"});
    BlobListPage page;
    s = sdk.ListBlobs(args.Get("--prefix"), args.Get("--after"), args.Number<uint32_t>("--limit", 64), page,
                      args.Number<uint16_t>("--namespace-id", KYTESTORE_DEFAULT_NAMESPACE_ID));
    if (!s.ok()) return Failed(s);
    for (const auto& entry : page.entries) std::cout << Text(entry.id) << '\t' << Escape(entry.name) << '\n';
    std::cout << "has_more=" << page.has_more << '\n';
    return 0;
  }
  BlobId id{};
  if (cmd == "create" || cmd == "lookup") {
    if (cmd == "create") {
      args.Only({"--name", "--capacity", "--layout", "--copies", "--data", "--parity", "--stripe", "--namespace-id"});
      BlobCreateOptions options;
      options.namespace_id = args.Number<uint16_t>("--namespace-id", KYTESTORE_DEFAULT_NAMESPACE_ID);
      options.blob_name = args.Required("--name");
      options.capacity_bytes = args.Number<uint64_t>("--capacity", 0);
      if (!options.capacity_bytes) throw std::invalid_argument("expected positive --capacity in bytes");
      const auto layout = args.Get("--layout", "replica");
      if (layout == "ec_aw")
        options.replica_type = ReplicaType::EcAw;
      else if (layout == "ec_uaw")
        options.replica_type = ReplicaType::EcUaw;
      else if (layout != "replica")
        throw std::invalid_argument("unknown layout");
      options.replica_count = args.Number<uint16_t>("--copies", 0);
      options.ec = {args.Number<uint16_t>("--data", 0), args.Number<uint16_t>("--parity", 0),
                    args.Number<uint32_t>("--stripe", 0)};
      s = sdk.CreateBlob(options, id);
    } else {
      args.Only({"--name", "--namespace-id"});
      s = sdk.LookupBlobId(args.Required("--name"), id,
                           args.Number<uint16_t>("--namespace-id", KYTESTORE_DEFAULT_NAMESPACE_ID));
    }
    if (!s.ok()) return Failed(s);
    std::cout << Text(id) << '\n';
    return 0;
  }
  if (!ParseBlobId(args.Required("--id"), id).ok()) throw std::invalid_argument("invalid --id");
  if (cmd == "stat" || cmd == "check") {
    args.Only({"--id"});
    return Inspect(sdk, id, cmd == "check");
  }
  if (cmd == "delete") {
    args.Only({"--id"});
    s = sdk.DeleteBlob(id);
  } else if (cmd == "link" || cmd == "unlink") {
    args.Only({"--id", "--name"});
    auto name = args.Required("--name");
    s = cmd == "link" ? sdk.HardLinkBlob(id, name) : sdk.UnlinkBlob(id, name);
  } else if (cmd == "rename") {
    args.Only({"--id", "--name", "--new-name", "--mode"});
    const auto mode = args.Get("--mode", "no-replace");
    if (mode != "no-replace" && mode != "replace-existing")
      throw std::invalid_argument("--mode must be no-replace or replace-existing");
    s = sdk.RenameBlob(id, args.Required("--name"), args.Required("--new-name"),
                       mode == "no-replace" ? RenameMode::NoReplace : RenameMode::ReplaceExisting);
  } else
    throw std::invalid_argument("unknown command");
  return s.ok() ? 0 : Failed(s);
}
}  // namespace kytestore::tools
int main(int argc, char** argv) try {
  using namespace kytestore::tools;
  if (argc < 2 || std::string_view(argv[1]) == "--help") {
    std::cout << kUsage;
    return argc < 2 ? 2 : 0;
  }
  return Run(argv[1], Arguments(argc, argv));
} catch (const std::invalid_argument& e) {
  std::cerr << e.what() << '\n';
  return 2;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
