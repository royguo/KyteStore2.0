#include "data_workload.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore::bench {
class BlobTarget {
 public:
  BlobTarget(const Arguments& a, unsigned workers)
      : names_(RunName(a)), layout_(a.Get("--layout", "replica")), ids_(workers), handles_(workers), opened_(workers) {
    SdkOptions options{a.Coordinators()};
    options.cpu_budget = a.Number("--cpu-budget", options.cpu_budget);
    options.max_memory_bytes = a.Number("--max-memory-bytes", options.max_memory_bytes);
    options.io_threads = a.Number("--io-threads", options.io_threads);
    options.max_inflight_rpcs = a.Number("--max-inflight", options.max_inflight_rpcs);
    options.read_timeout_ms = a.Number("--timeout-ms", options.read_timeout_ms);
    options.write_timeout_ms = a.Number("--timeout-ms", options.write_timeout_ms);
    Check(sdk_.Initialize(options));
    if (layout_ == "replica") {
      type_ = ReplicaType::Replica;
      copies_ = a.Number("--copies", uint16_t(1));
    } else if (layout_ == "ec-aw" || layout_ == "ec-uaw") {
      type_ = layout_ == "ec-aw" ? ReplicaType::EcAw : ReplicaType::EcUaw;
      ec_ = {a.Number("--data", uint16_t(4)), a.Number("--parity", uint16_t(2)), a.Number("--stripe", 262144U)};
    } else
      throw std::invalid_argument("unknown layout");
    if ((layout_ != "replica" && !a.Get("--copies").empty()) ||
        (layout_ == "replica" &&
         (!a.Get("--data").empty() || !a.Get("--parity").empty() || !a.Get("--stripe").empty())))
      throw std::invalid_argument("layout options do not match the selected protection scheme");
  }
  void Create(unsigned w, uint64_t capacity) {
    auto name = names_ + "/" + std::to_string(w);
    BlobId fresh{};
    Check(sdk_.CreateBlob({capacity, type_, name, ec_, copies_, capacity}, fresh));
    ids_[w] = fresh;
    Check(sdk_.OpenBlob(fresh, BlobOpenMode::Append, handles_[w]));
    opened_[w] = true;
  }
  void Append(unsigned w, uint64_t offset, const std::string& data) {
    BlobAppendResult out;
    Check(handles_[w].Append(data, out));
    if (out.offset != offset || out.length != data.size()) throw std::runtime_error("unexpected append receipt");
  }
  void OpenReader(unsigned w) {
    Check(handles_[w].Close());
    opened_[w] = false;
    handles_[w] = BlobHandle{};
    Check(sdk_.OpenBlob(ids_[w], BlobOpenMode::ReadOnly, handles_[w]));
    opened_[w] = true;
  }
  void Read(unsigned w, uint64_t offset, std::string& out) {
    size_t n = 0;
    Check(handles_[w].PRead(offset, out.data(), out.size(), n));
    if (n != out.size()) throw std::runtime_error("short read");
  }
  bool Cleanup() {
    bool ok = true;
    for (size_t i = 0; i < ids_.size(); ++i)
      if (ids_[i].low) {
        if (opened_[i]) {
          auto s = handles_[i].Close();
          if (!s.ok()) {
            std::cerr << "close " << names_ << "/" << i << ": " << s.message << '\n';
            ok = false;
          }
        }
        auto s = sdk_.DeleteBlob(ids_[i]);
        if (!s.ok()) {
          std::cerr << "delete " << names_ << "/" << i << ": " << s.message << '\n';
          ok = false;
        }
      }
    return ok;
  }

 private:
  Sdk sdk_;
  std::string names_, layout_;
  ReplicaType type_;
  uint16_t copies_ = 0;
  EcLayout ec_{};
  std::vector<BlobId> ids_;
  std::vector<BlobHandle> handles_;
  std::vector<bool> opened_;
};
}  // namespace kytestore::bench

int main(int argc, char** argv) try {
  using namespace kytestore::bench;
  if (argc < 2 || std::string_view(argv[1]) == "--help") {
    std::cout << "blob_bench append|pread --coordinator IPv4:port [--layout replica|ec-aw|ec-uaw --copies N | --data D "
                 "--parity "
                 "P --stripe BYTES] "
                 "[--bytes N --working-set BLOCKS --verify timed|after --prefix NAME] [--cpu-budget N "
                 "--max-memory-bytes N --io-threads N --max-inflight N "
                 "--timeout-ms N] "
              << kLoadUsage << '\n';
    return argc < 2 ? 2 : 0;
  }
  Arguments a(argc, argv);
  Load load(a);
  a.Only({"--workers",      "--operations", "--fault-ppm",   "--delay-ppm",  "--delay-us",   "--seed",
          "--prefix",       "--bytes",      "--working-set", "--verify",     "--layout",     "--copies",
          "--data",         "--parity",     "--stripe",      "--io-threads", "--cpu-budget", "--max-memory-bytes",
          "--max-inflight", "--timeout-ms"});
  BlobTarget target(a, load.workers);
  return DataWorkload(target, argv[1], a, load);
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
