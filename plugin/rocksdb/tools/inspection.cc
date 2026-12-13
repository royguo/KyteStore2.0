#include "inspection.h"

#include <rocksdb/slice.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>

#include <cerrno>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <string_view>

#include "catalog.h"

extern char** environ;

namespace kytestore_rocksdb {
static bool PositiveCount(std::string_view text) {
  int value = 0;
  auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
  return error == std::errc{} && end == text.data() + text.size() && value > 0;
}

static std::vector<std::string> ToolArguments(int argc, char** argv) {
  if (argc < 1) return {};
  std::string_view tool = argv[0];
  std::string fs = std::string("--fs_uri=") + kInspectionFs;
  std::string secondary = std::string("--secondary_path=") + kInspectionLog;
  if (tool == "ldb" && argc >= 2) {
    std::vector<std::string> args{"ldb", fs, "--db=/db", secondary, "--try_load_options=false"};
    bool hex = std::string_view(argv[1]) == "--hex";
    if (hex) {
      if (argc < 3) return {};
      --argc;
      ++argv;
      args.push_back("--hex");
    }
    std::string_view op = argv[1];
    if (op == "get" && argc == 3) {
      std::string key = argv[2];
      if (hex) {
        std::string bytes;
        if (!key.starts_with("0x") || !rocksdb::Slice(key.data() + 2, key.size() - 2).DecodeHex(&bytes)) return {};
      } else {
        args.push_back("--key_hex");
        key = "0x" + rocksdb::Slice(key).ToString(true);
      }
      args.insert(args.end(), {"get", key});
    } else if (op == "scan" && (argc == 2 || (argc == 3 && PositiveCount(argv[2]))))
      args.insert(args.end(), {"scan", std::string("--max_keys=") + (argc == 3 ? argv[2] : "100")});
    else
      return {};
    return args;
  }
  if (tool == "sst_dump" && argc <= 2) {
    std::string file = "/db";
    if (argc == 2) {
      std::string_view name = argv[1];
      if (!name.ends_with(".sst")) return {};
      auto number = name.substr(0, name.size() - 4);
      if (number.empty() || number.find_first_not_of("0123456789") != number.npos) return {};
      file += "/" + std::string(name);
    }
    return {"sst_dump", "--kyte-verify", file};
  }
  if (tool == "db_bench" && (argc == 2 || (argc == 3 && PositiveCount(argv[2])))) {
    std::string op = argv[1];
    if (op != "readseq" && op != "readreverse" && op != "readrandom") return {};
    return {"db_bench",
            fs,
            "--db=/db",
            secondary,
            "--use_secondary_db",
            "--use_existing_db",
            "--secondary_update_interval=0",
            "--compression_type=none",
            "--open_files=-1",
            "--benchmarks=" + op,
            std::string("--reads=") + (argc == 3 ? argv[2] : "1000")};
  }
  return {};
}

// Normal termination signals cancel the tool. Keep the file pin until waitpid confirms the reader has stopped.
static bool WaitForTool(pid_t pid, const sigset_t& signals, int* result) {
  for (;;) {
    int status;
    pid_t waited = waitpid(pid, &status, WNOHANG);
    if (waited == pid) {
      *result = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
      return true;
    }
    if (waited == -1 && errno != EINTR) {
      std::cerr << "Wait for inspection: " << std::strerror(errno) << ". Check the Secondary registration.\n";
      return false;
    }
    // Also recheck if an existing SDK thread received SIGCHLD.
    const timespec timeout{1, 0};
    int signal = sigtimedwait(&signals, nullptr, &timeout);
    if (signal == SIGINT || signal == SIGTERM || signal == SIGHUP) kill(pid, signal);
  }
}

int Inspect(const Connection& connection, int argc, char** argv) {
  auto args = ToolArguments(argc, argv);
  if (args.empty()) {
    std::cerr << "Usage: kyte-rocksdb-admin COORDINATOR_SEEDS DB_DIRECTORY inspect\n"
                 "  ldb [--hex] get KEY | ldb [--hex] scan [LIMIT] | sst_dump [NUMBER.sst]\n"
                 "  db_bench readseq|readreverse|readrandom [READS]\n";
    return 2;
  }
  std::error_code error;
  auto executable = std::filesystem::read_symlink("/proc/self/exe", error).parent_path() / args.front();
  if (error) {
    std::cerr << "Locate packaged tools: " << error.message() << '\n';
    return 1;
  }
  std::vector<char*> command;
  for (auto& arg : args) command.push_back(arg.data());
  command.push_back(nullptr);

  sigset_t signals, original_mask;
  sigemptyset(&signals);
  for (int signal : {SIGCHLD, SIGINT, SIGTERM, SIGHUP}) sigaddset(&signals, signal);
  struct sigaction reap {};
  reap.sa_handler = SIG_DFL;
  sigemptyset(&reap.sa_mask);
  if (sigprocmask(SIG_BLOCK, &signals, &original_mask) != 0 || sigaction(SIGCHLD, &reap, nullptr) != 0) {
    std::cerr << "Configure inspection signals: " << std::strerror(errno) << '\n';
    return 1;
  }
  Catalog catalog;
  auto status = catalog.Connect(connection);
  if (status.ok()) status = catalog.Enter(Mode::Secondary);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }
  // Only the child receives this connection and pin. Upstream tools can call exit() during a failed operation.
  std::string seeds = std::string(kInspectionSeeds) + "=" + connection.endpoints;
  std::string directory = std::string(kInspectionDirectory) + "=" + connection.directory;
  std::string ns = std::string(kInspectionNamespaceId) + "=" +
                   std::to_string(kytestore::ResolveNamespaceId(connection.namespace_id));
  std::string owner = std::string(kInspectionOwner) + "=" + catalog.registration();
  std::vector<char*> environment{seeds.data(), directory.data(), ns.data(), owner.data()};
  for (char** entry = environ; *entry; ++entry) {
    if (!std::string_view(*entry).starts_with("KYTE_ROCKSDB_INSPECTION_")) environment.push_back(*entry);
  }
  environment.push_back(nullptr);

  int result = 1;
  pid_t pid;
  posix_spawnattr_t attrs;
  int error_code = posix_spawnattr_init(&attrs);
  if (!error_code) {
    for (int signal : {SIGINT, SIGTERM, SIGHUP}) sigdelset(&original_mask, signal);
    posix_spawnattr_setsigmask(&attrs, &original_mask);
    posix_spawnattr_setsigdefault(&attrs, &signals);
    posix_spawnattr_setflags(&attrs, POSIX_SPAWN_SETSIGMASK | POSIX_SPAWN_SETSIGDEF);
    error_code = posix_spawn(&pid, executable.c_str(), nullptr, &attrs, command.data(), environment.data());
    posix_spawnattr_destroy(&attrs);
  }
  if (error_code) {
    std::cerr << "Start " << executable << ": " << std::strerror(error_code) << '\n';
  } else if (!WaitForTool(pid, signals, &result)) {
    return 1;
  }
  status = catalog.Leave();
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }
  return result;
}
}  // namespace kytestore_rocksdb
