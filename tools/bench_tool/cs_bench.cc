#include "coordinator/membership.h"
#include "cs/driver.h"
#include "data_workload.h"
#include "kytestore/c/client.h"

namespace kytestore::bench {
class ChunkTarget {
 public:
  ChunkTarget(const Arguments& a, unsigned workers) : base_(a.Number<uint64_t>("--first-id", 0)), uids_(workers) {
    if (!base_ || base_ > UINT64_MAX - workers) throw std::invalid_argument("supply a fresh numeric --first-id range");
    std::vector<kyte::coordinator::ChunkServerEndpoint> endpoints;
    Check(kyte::coordinator::MembershipPolicy::ParseEndpoints(a.Required("--endpoint"), endpoints));
    if (endpoints.size() != 1) throw std::invalid_argument("expected one CS endpoint");
    kytestore_client_options_v2_t o;
    kytestore_client_options_v2_init(&o);
    o.base.host = endpoints[0].ip.c_str();
    o.base.port = endpoints[0].port;
    o.max_connections = std::min(workers, 64U);
    Status(kytestore_client_open_v2(&o, &client_, nullptr));
  }
  ~ChunkTarget() { kytestore_client_close(client_); }
  void Create(unsigned w, uint64_t capacity) {
    uint64_t uid = 0;
    Status(kytestore_chunk_create_unit(client_, base_ + w, capacity, 0, KYTESTORE_REPLICA, KYTESTORE_NO_EC_SHARD, &uid,
                                       nullptr));
    uids_[w] = uid;
  }
  void Append(unsigned w, uint64_t offset, const std::string& data) {
    Status(kytestore_chunk_append(client_, base_ + w, uids_[w], offset, data.data(), data.size(), nullptr));
  }
  void OpenReader(unsigned) {}  // CS reads address the physical instance directly without a handle.
  void Read(unsigned w, uint64_t offset, std::string& out) {
    uint64_t n = 0;
    Status(kytestore_chunk_read_unit(client_, base_ + w, uids_[w], offset, out.data(), out.size(), &n, nullptr));
    if (n != out.size()) throw std::runtime_error("short read");
  }
  bool Cleanup() {
    bool ok = true;
    for (size_t w = 0; w < uids_.size(); ++w)
      if (uids_[w]) {
        auto s = kytestore_chunk_delete(client_, base_ + w, uids_[w], nullptr);
        if (s) {
          std::cerr << "cleanup chunk " << base_ + w << " uid " << uids_[w] << ": " << kytestore_status_label(s)
                    << '\n';
          ok = false;
        }
      }
    return ok;
  }

 private:
  static void Status(kytestore_status_t s) {
    if (s) throw std::runtime_error(kytestore_status_label(s));
  }
  uint64_t base_;
  std::vector<uint64_t> uids_;
  kytestore_client_t* client_ = nullptr;
};
}  // namespace kytestore::bench
int main(int argc, char** argv) try {
  using namespace kytestore::bench;
  if (argc < 2 || std::string_view(argv[1]) == "--help") {
    std::cout << "cs_bench local --directory EMPTY_DIR [--cpus N --memory-limit-mib N --rtc-workers N --concurrency N "
                 "--bytes N]\n"
                 "cs_bench loopback --directory EMPTY_DIR [--threads N --io-depth N --iterations N]\n"
                 "cs_bench append|pread --endpoint IPv4:port --first-id N [--bytes N --working-set BLOCKS --verify "
                 "timed|after] "
              << kLoadUsage << "\nUse local --help or loopback --help for details.\n";
    return argc < 2 ? 2 : 0;
  }
  const std::string_view mode(argv[1]);
  if (mode == "local") return cs::Local(argc - 1, argv + 1);
  if (mode == "loopback") return cs::Loopback(argc - 1, argv + 1);
  if (mode != "append" && mode != "pread") throw std::invalid_argument("expected local, loopback, append or pread");
  Arguments a(argc, argv);
  Load load(a);
  a.Only({"--workers", "--operations", "--fault-ppm", "--delay-ppm", "--delay-us", "--seed", "--bytes", "--working-set",
          "--verify", "--endpoint", "--first-id"});
  ChunkTarget target(a, load.workers);
  return DataWorkload(target, argv[1], a, load);
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
