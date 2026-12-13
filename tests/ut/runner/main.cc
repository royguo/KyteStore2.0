#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>
#ifdef KYTE_HAS_PHOTON
#include "common/photon_memory.h"
#include "ut/common/file_io_mock.h"
#endif

namespace fs = std::filesystem;
namespace kytestore::tests {
enum class Kind { Basic, Directory, FileIo, Helper, FileIoHelper };
#define UT_CASE(name, kind) \
  namespace name {          \
  int Entry(int, char**);   \
  }
#define UT_BASIC_CASE UT_CASE
#define UT_ACCEPTANCE_CASE(name, kind, basic) UT_CASE(name, kind)
#include "cases.inc"
#undef UT_ACCEPTANCE_CASE
#undef UT_BASIC_CASE
#undef UT_CASE
struct Case {
  const char* name;           // Test case name used for selection and reporting.
  int (*entry)(int, char**);  // Entry function invoked by the unified test runner.
  Kind kind;                  // Execution category used by the runner.
  bool basic;                 // Runs without a database, storage device or live cluster.
  bool acceptance;            // Verifies a tool, package or end-to-end system outside module UT coverage.
};
const Case cases[] = {
#define UT_CASE(name, kind) {#name, name::Entry, Kind::kind, false, false},
#define UT_BASIC_CASE(name, kind) {#name, name::Entry, Kind::kind, true, false},
#define UT_ACCEPTANCE_CASE(name, kind, basic) {#name, name::Entry, Kind::kind, basic, true},
#include "cases.inc"
#undef UT_ACCEPTANCE_CASE
#undef UT_BASIC_CASE
#undef UT_CASE
};
std::string self;
int Command(std::vector<std::string> args) {
  std::vector<char*> argv;
  for (auto& s : args) argv.push_back(s.data());
  argv.push_back(nullptr);
  const pid_t pid = fork();
  if (pid < 0) return 1;
  if (pid == 0) {
    execvp(argv[0], argv.data());
    perror("execvp");
    _exit(127);
  }
  int status = 0;
  while (waitpid(pid, &status, 0) < 0)
    if (errno != EINTR) return 1;
  return WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
}
namespace aliyun_mini_cluster {
int Entry(int, char**) {
  return Command({KYTE_TEST_PYTHON, std::string(KYTE_TEST_SOURCE_DIR) + "/tests/tools/aliyun_mini_cluster.py"});
}
}  // namespace aliyun_mini_cluster
#ifdef KYTE_TEST_MINI_CLUSTER_DRIVER
namespace mini_cluster_io {
int Entry(int, char**) {
  const auto path = std::string(KYTE_TEST_SOURCE_DIR) + "/tests/";
  return Command({KYTE_TEST_PYTHON, path + "ut/integration/postgres_fixture.py", KYTE_TEST_PYTHON,
                  path + "tools/mini_cluster_io.py", KYTE_TEST_BUILD_DIR, KYTE_TEST_MINI_CLUSTER_DRIVER});
}
}  // namespace mini_cluster_io
#endif
#ifdef KYTE_TEST_POSTGRES_INTEGRATION
namespace coordinator_process {
int Entry(int, char**) {
  const auto path = std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/";
  std::vector<std::string> args{KYTE_TEST_PYTHON, path + "postgres_fixture.py", KYTE_TEST_PYTHON,
                                path + "run_coordinator.py", KYTE_TEST_COORDINATOR};
#ifdef KYTE_HAS_SPDK
  args.insert(args.end(), {KYTE_TEST_SERVER, self});
#endif
  return Command(std::move(args));
}
}  // namespace coordinator_process
namespace postgres_metastore {
int Entry(int, char**) {
  return Command({KYTE_TEST_PYTHON, std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/postgres_fixture.py",
                  self, "--case", "postgres_metastore_driver"});
}
}  // namespace postgres_metastore
#ifdef KYTE_HAS_SPDK
namespace process_dashboard {
int Entry(int, char**) {
  const auto path = std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/";
  return Command({KYTE_TEST_PYTHON, path + "postgres_fixture.py", KYTE_TEST_PYTHON, path + "process_dashboard.py",
                  KYTE_TEST_COORDINATOR, KYTE_TEST_METASERVER, KYTE_TEST_SERVER, KYTE_TEST_CLUSTER_ADMIN});
}
}  // namespace process_dashboard
namespace operator_tools {
int Entry(int, char**) {
  const auto path = std::string(KYTE_TEST_SOURCE_DIR) + "/tests/";
  std::vector<std::string> args{KYTE_TEST_PYTHON,      path + "ut/integration/postgres_fixture.py",
                                KYTE_TEST_PYTHON,      path + "tools/run_tools.py",
                                KYTE_TEST_COORDINATOR, KYTE_TEST_METASERVER,
                                KYTE_TEST_SERVER,      KYTE_TEST_BLOB_TOOL,
                                KYTE_TEST_ADMIN_TOOL};
#ifdef KYTE_TEST_FIO_TOOL
  args.emplace_back(KYTE_TEST_FIO_TOOL);
  args.emplace_back(KYTE_TEST_CHUNK_FIO);
#endif
  return Command(std::move(args));
}
}  // namespace operator_tools
namespace postgres_disk_policy {
int Entry(int, char**) {
  const auto path = std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/";
  return Command({KYTE_TEST_PYTHON, path + "postgres_fixture.py", KYTE_TEST_PYTHON, path + "run_blob_cluster.py", self,
                  KYTE_TEST_COORDINATOR, KYTE_TEST_METASERVER, KYTE_TEST_SERVER, "disk-policy"});
}
}  // namespace postgres_disk_policy
namespace postgres_blob_cluster {
int Entry(int, char**) {
  const auto path = std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/";
  return Command({KYTE_TEST_PYTHON, path + "postgres_fixture.py", KYTE_TEST_PYTHON, path + "run_blob_cluster.py", self,
                  KYTE_TEST_COORDINATOR, KYTE_TEST_METASERVER, KYTE_TEST_SERVER});
}
}  // namespace postgres_blob_cluster
#endif
#endif
#ifdef KYTE_TEST_MYSQL_INTEGRATION
#ifdef KYTE_HAS_SPDK
namespace blob_cluster {
int Entry(int, char**) {
  const auto path = std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/";
  return Command({KYTE_TEST_PYTHON, path + "mysql_fixture.py", KYTE_TEST_PYTHON, path + "run_blob_cluster.py", self,
                  KYTE_TEST_COORDINATOR, KYTE_TEST_METASERVER, KYTE_TEST_SERVER});
}
}  // namespace blob_cluster
#endif
namespace mysql_metastore {
int Entry(int, char**) {
  return Command({KYTE_TEST_PYTHON, std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/mysql_fixture.py", self,
                  "--case", "mysql_metastore_driver"});
}
}  // namespace mysql_metastore
namespace mysql_ms {
int Entry(int, char**) {
  return Command({KYTE_TEST_PYTHON, std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/run_mysql_ms.py", self});
}
}  // namespace mysql_ms
#endif
#ifdef KYTE_HAS_PHOTON
extern "C" int kytestore_test_client_c(int, char**);
namespace client_c {
int Entry(int n, char** a) { return kytestore_test_client_c(n, a); }
}  // namespace client_c
#ifdef KYTE_HAS_SPDK
int Process(const char* script) {
  return Command({KYTE_TEST_PYTHON, std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/" + script,
                  KYTE_TEST_SERVER, self, KYTE_TEST_BUILD_DIR});
}
namespace client_process {
int Entry(int, char**) { return Process("run_client_process.py"); }
}  // namespace client_process
namespace metrics_process {
int Entry(int, char**) { return Process("run_metrics_process.py"); }
}  // namespace metrics_process
namespace startup_process {
int Entry(int, char**) { return Process("run_startup_process.py"); }
}  // namespace startup_process
#ifdef KYTE_HAS_IO_ENGINES
namespace io_engine_process {
int Entry(int, char**) { return Process("run_io_engine_process.py"); }
}  // namespace io_engine_process
#endif
namespace spdk_client_process {
int Entry(int, char**) { return Process("run_spdk_process.py"); }
}  // namespace spdk_client_process
namespace chunk_tools_process {
int Entry(int, char**) { return Process("run_chunk_tools.py"); }
}  // namespace chunk_tools_process
namespace aio_demo_process {
int Entry(int, char**) {
  return Command({"bash", std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/run_aio_demo.sh", KYTE_TEST_SERVER,
                  KYTE_TEST_DEMO, KYTE_TEST_BUILD_DIR});
}
}  // namespace aio_demo_process
namespace module_boundaries {
int Entry(int, char**) {
  std::vector<std::string> args{"cmake",
                                std::string("-DNM=") + KYTE_TEST_NM,
                                std::string("-DCLIENT=") + KYTE_TEST_CLIENT,
                                std::string("-DSERVER=") + KYTE_TEST_SERVER,
                                "-DBLOB_SDK=" KYTE_TEST_BLOB_SDK,
                                "-DPACKAGE_BUILD=" KYTE_TEST_BUILD_DIR,
                                "-DIO_ENGINES=" KYTE_TEST_IO_ENGINES};
#ifdef KYTE_TEST_METASERVER
  args.emplace_back("-DMETASERVER=" KYTE_TEST_METASERVER);
#endif
#ifdef KYTE_TEST_COORDINATOR
  args.emplace_back("-DCOORDINATOR=" KYTE_TEST_COORDINATOR);
#endif
  args.insert(args.end(), {"-P", std::string(KYTE_TEST_SOURCE_DIR) + "/scripts/check-client-modules.cmake"});
  return Command(std::move(args));
}
}  // namespace module_boundaries
namespace package_contract {
int Entry(int, char**) {
  return Command(
      {KYTE_TEST_PYTHON, std::string(KYTE_TEST_SOURCE_DIR) + "/tests/tools/package_contract.py", KYTE_TEST_BUILD_DIR});
}
}  // namespace package_contract
namespace replica_repair_process {
int Entry(int argc, char** argv) {
  if (argc != 2) return 2;
  std::vector<std::string> args{
      KYTE_TEST_PYTHON, std::string(KYTE_TEST_SOURCE_DIR) + "/tools/bench_tool/replica_repair.py",
      "--build-dir",    KYTE_TEST_BUILD_DIR,
      "--data-dir",     argv[1],
      "--output",       std::string(argv[1]) + "/repair.json",
      "--mib",          "1",
      "--rounds",       "1",
      "--ec-mib",       "1"};
#ifdef KYTE_ENABLE_FAULT_INJECTION
  args.emplace_back("--crash-points");
#endif
  return Command(std::move(args));
}
}  // namespace replica_repair_process
namespace spdk_recovery_process {
int Entry(int argc, char** argv) {
  const auto coordinator = argc == 2 ? argv[1] : KYTE_TEST_BUILD_DIR;
  return Command({KYTE_TEST_PYTHON, std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/integration/run_spdk_recovery.py",
                  self, coordinator, file_io_mock::enabled ? "--case-mock-io" : "--case"});
}
}  // namespace spdk_recovery_process
#endif
#endif
int Run(const Case& test, const fs::path& directory, bool basic) {
  fs::create_directories(directory);
  fs::create_directory(directory / "data");
  std::string path = (directory / "data").string();
  const pid_t pid = fork();
  if (pid < 0) return 1;
  if (pid == 0) {
    setpgid(0, 0);
    setenv("KYTE_NODE_CONFIG_DIR", (directory / "node").c_str(), 1);
    int log = open((directory / "output.log").c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0600);
    if (log < 0) _exit(127);
    dup2(log, STDOUT_FILENO);
    dup2(log, STDERR_FILENO);
    close(log);
    if (test.kind == Kind::Directory || test.kind == Kind::FileIo)
      execl(self.c_str(), self.c_str(), basic && test.kind == Kind::FileIo ? "--case-mock-io" : "--case", test.name,
            path.c_str(), nullptr);
    else
      execl(self.c_str(), self.c_str(), "--case", test.name, nullptr);
    _exit(127);
  }
  setpgid(pid, pid);
  int status = 0;
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(180);
  for (;;) {
    auto done = waitpid(pid, &status, WNOHANG);
    if (done == pid) break;
    if (done < 0 && errno != EINTR) return 1;
    if (std::chrono::steady_clock::now() >= until) {
      kill(-pid, SIGKILL);
      waitpid(pid, &status, 0);
      return 124;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  // A failing case must not leave child server processes running.
  kill(-pid, SIGKILL);
  return WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
}
}  // namespace kytestore::tests
int main(int argc, char** argv) {
#ifdef KYTE_HAS_PHOTON
  kyte::v2::local::PhotonMemory::Install();
#endif
  using namespace kytestore::tests;
  self = fs::canonical("/proc/self/exe").string();
  const bool mock_io = argc >= 3 && std::string_view(argv[1]) == "--case-mock-io";
  if (argc >= 3 && (mock_io || std::string_view(argv[1]) == "--case")) {
    for (const auto& test : cases)
      if (test.name == std::string_view(argv[2])) {
        if (mock_io && test.kind != Kind::FileIo && test.kind != Kind::FileIoHelper) return 2;
#ifdef KYTE_HAS_PHOTON
        file_io_mock::enabled = mock_io;
#endif
        return test.entry(argc - 2, argv + 2);
      }
    std::cerr << "Unknown case: " << argv[2] << '\n';
    return 2;
  }
  if (argc == 2 && std::string(argv[1]) == "--list") {
    for (const auto& test : cases)
      std::cout << test.name << (test.kind == Kind::Helper || test.kind == Kind::FileIoHelper ? " (process role)" : "")
                << '\n';
    return 0;
  }
  const std::string suite = argc > 1 ? argv[1] : "";
  const bool acceptance_only = suite == "--acceptance";
  const bool select_suite = acceptance_only || suite == "--core";
  if (select_suite) {
    --argc;
    ++argv;
  }
  const bool basic_only = argc >= 2 && std::string_view(argv[1]) == "--basic";
  if (basic_only) {
    --argc;
    ++argv;
  }
  std::string filter;
  if (argc == 3 && std::string(argv[1]) == "--filter")
    filter = argv[2];
  else if (argc != 1) {
    std::cerr << "Usage: kytestore_ut [--list | --case name args... | [--core | --acceptance] [--basic] "
                 "[--filter substring]]\n";
    return 2;
  }
  const auto coordinator = fs::path(KYTE_TEST_BUILD_DIR) / ("ut-results-" + std::to_string(getpid()));
  fs::create_directories(coordinator);
  unsigned passed = 0, failed = 0;
  std::ofstream report(coordinator / "results.csv");
  report << "case,status,seconds\n";
  for (const auto& test : cases) {
    if (test.kind == Kind::Helper || test.kind == Kind::FileIoHelper || (basic_only && !test.basic) ||
        (select_suite && test.acceptance != acceptance_only) ||
        std::string(test.name).find(filter) == std::string::npos)
      continue;
    const auto start = std::chrono::steady_clock::now();
    const auto code = Run(test, coordinator / test.name, basic_only);
    const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    report << test.name << ',' << code << ',' << seconds << '\n';
    report.flush();
    std::cout << (code ? "FAIL " : "PASS ") << test.name << " (" << seconds << "s)" << std::endl;
    if (code) {
      ++failed;
      std::ifstream log(coordinator / test.name / "output.log");
      std::cerr << log.rdbuf();
    } else
      ++passed;
  }
  std::cout << passed << " passed, " << failed << " failed; evidence=" << coordinator << '\n';
  return (failed || !passed) ? 1 : 0;
}
