// Deterministic error-path regression matrix; random runs live in chaos/.
#define KYTESTORE_CHAOS_NO_MAIN 1
#include "../../../chaos/chunkserver_chaos.cc"
#include "ut/chunkserver/storage/trim_batch.h"
#include "ut/common/file_io_mock.h"
namespace kytestore::tests::storage_fault {
using namespace kytestore::chaos::file;
int Entry(int argc, char** argv) {
  if (argc != 2 || photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine())) return 2;
  int code = 0;
  try {
    {
      const auto path = fs::path(argv[1]) / "trim-batch";
      fs::create_directory(path);
      PhotonFileChunkFS disk(path.string());
      Check(disk.Ready());
      CheckTrimBatch(disk, "file.sync_data");
    }
    std::ofstream trace(std::string(argv[1]) + "/fault-matrix.csv");
    size_t index = 0;
    for (const auto& scenario : scenarios)
      for (uint64_t seed = 0; seed < 3; ++seed)
        Trial(fs::path(argv[1]) / std::to_string(index++), seed, scenario, trace, 1000000);
  } catch (const std::exception& e) {
    kytestore::fault::Reset();
    std::cerr << e.what() << '\n';
    code = 1;
  }
  photon::fini();
  return code;
}
}  // namespace kytestore::tests::storage_fault
