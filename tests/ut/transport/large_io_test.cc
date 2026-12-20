#include "chunkserver/file_chunk_fs.h"
#include "kytestore/chunk_sdk.h"
#include "transport/photon_chunk.h"
#include "ut/common/file_io_mock.h"
#ifdef KYTE_TEST_SPDK
#include "chunkserver/spdk_chunk.h"
#endif
#include <fcntl.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <unistd.h>

#include <atomic>
#include <cassert>
#include <cstring>
#include <iostream>
#include <thread>
#ifndef KYTESTORE_LARGE_IO_NAMESPACE
#define KYTESTORE_LARGE_IO_NAMESPACE large_io
#endif
namespace kytestore::tests::KYTESTORE_LARGE_IO_NAMESPACE {
using namespace kyte::v2::local;
template <class R>
void Check(const R& r) {
  if (!r.ok()) {
    std::cerr << r.message << '\n';
    std::abort();
  }
}
class Lifecycle : public ChunkLifecycle {
  uint64_t chunk_journal_sn = 0;
  Result Persist(uint64_t, ChunkState& state) override {
    state.chunk_journal_sn = ++chunk_journal_sn;
    return {};
  }
};
void Run(ChunkFS& fs, uint64_t capacity) {
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs, capacity);
  Lifecycle lifecycle;
  store.SetLifecycle(&lifecycle);
  PhotonChunkServerOptions server_options;
  server_options.request_timeout_us = 60000000;
  PhotonChunkServer server(store, server_options);
  Check(server.Start());
  std::atomic<bool> done{false};
  const auto port = server.port();
  std::thread caller([&] {
    kytestore::ChunkSdkOptions options;
    options.port = port;
    options.timeout_us = 60000000;
    kytestore::ChunkSdk sdk;
    Check(sdk.Open(options));
    const size_t hard = KYTESTORE_IO_HARD_LIMIT, soft = KYTESTORE_IO_SOFT_LIMIT;
    std::string data(hard + 1, '\0');
    for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>((i * 31 + i / 4096) % 251);
    uint64_t id = 100;
    for (size_t bytes : {soft, soft + 1, hard}) {
      Check(sdk.CreateChunk(++id, {bytes, false}));
      kytestore::ChunkInfo created;
      Check(sdk.GetChunkInfo(id, created));
      assert(sdk.AppendChunk(id, created.unique_id, 0, data).code == KYTESTORE_REQUEST_TOO_LARGE);
      auto written = sdk.AppendChunk(id, created.unique_id, 0, std::string_view(data.data(), bytes));
      Check(written);
      assert(written.info.assigned_offset == 0);
      std::string output;
      Check(sdk.ReadChunk(id, 0, bytes, output));
      assert(output.size() == bytes && std::memcmp(output.data(), data.data(), bytes) == 0);
      assert(sdk.ReadChunk(id, 0, hard + 1, output).code == KYTESTORE_REQUEST_TOO_LARGE && output.empty());
      kytestore::ChunkInfo info;
      Check(sdk.GetChunkInfo(id, info));
      assert(info.observed_size == bytes);
      Check(sdk.DeleteChunk(id, info.unique_id));
    }
    // Split inside an iovec at a nonzero file offset. Preserve the caller's
    // logical starting offset in the receipt, even if several frames succeeded.
    Check(sdk.CreateChunk(++id, {soft + 32, false}));
    kytestore::ChunkInfo info;
    Check(sdk.GetChunkInfo(id, info));
    Check(sdk.AppendChunk(id, info.unique_id, 0, "x"));
    iovec parts[] = {{data.data(), 17}, {data.data() + 17, soft - 11}, {data.data() + soft + 6, 2}};
    auto vector = sdk.AppendChunkV(id, info.unique_id, 1, parts, 3);
    Check(vector);
    assert(vector.info.assigned_offset == 1);
    std::string out(soft + 8, 0);
    uint64_t n = 0;
    Check(sdk.ReadChunkInto(id, 1, out.data(), out.size(), n));
    assert(n == out.size() && out == std::string_view(data).substr(0, n));
    Check(sdk.DeleteChunk(id, info.unique_id));
    // The first frame may cross the soft capacity once. Its rejected suffix must not make the
    // acknowledged prefix look safe to retry from offset zero.
    Check(sdk.CreateChunk(++id, {soft - 1, false}));
    Check(sdk.GetChunkInfo(id, info));
    auto failed = sdk.AppendChunk(id, info.unique_id, 0, std::string_view(data).substr(0, soft + 1));
    if (failed.code != KYTESTORE_OUTCOME_UNKNOWN)
      std::cerr << "split status=" << failed.code << " msg=" << failed.message << " eof=" << failed.info.observed_eof
                << std::endl;
    assert(failed.code == KYTESTORE_OUTCOME_UNKNOWN);
    Check(sdk.GetChunkInfo(id, info));
    assert(info.observed_size == soft);
    Check(sdk.DeleteChunk(id, info.unique_id));
    sdk.Close();
    done = true;
  });
  while (!done) photon::thread_usleep(100);
  caller.join();
  assert(server.GetRpcAdmissionStats().large_io_requests == 0);
  assert(server.GetRpcAdmissionStats().rpc_crc_failures == 0);
  assert(server.GetAdmissionSnapshot().inflight_bytes == 0);
  server.Stop();
  std::cout << "PASS SDK -> CRC RPC -> ChunkFS IO: 8 MiB, 8 MiB + 1, 64 MiB exact read/write; hard-limit rejection; "
               "budget released\n";
}
int Entry(int argc, char** argv) {
  assert(argc == 2 && photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  {
#ifdef KYTE_TEST_SPDK
    SpdkChunkOptions options;
    options.device = SpdkChunkOptions::Device::Aio;
    options.address = std::string(argv[1]) + "/device.img";
    options.device_bytes = 256ULL << 20;
    options.chunk_bytes = 96ULL << 20;
    options.format = true;
    options.disk_id = "0123456789abcdef0123456789abcdef";
    int fd = ::open(options.address.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    assert(fd >= 0 && ::ftruncate(fd, options.device_bytes) == 0);
    ::close(fd);
    PhotonSpdkChunkFS fs;
    Check(fs.Initialize(options));
    Run(fs, fs.LogicalCapacity());
    Check(fs.Close());
#else
    PhotonFileChunkFS fs(argv[1]);
    Check(fs.Ready());
    Run(fs, 128ULL << 20);
#endif
  }
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::KYTESTORE_LARGE_IO_NAMESPACE
