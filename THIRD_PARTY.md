# Third-party dependencies

The build links external libraries according to the enabled targets. The version or revision below identifies the upstream dependency or the version used in a recorded build. Use the license files from the exact versions included in a distribution. [Build configuration](CMakeLists.txt)

| Dependency | Source/version | Copyright/license |
|---|---|---|
| PhotonLibOS | https://github.com/alibaba/PhotonLibOS at 2c70e439dd1ca01065ff4412ad465e5a4e1aaa12 | Copyright The Photon Authors; Apache-2.0. See upstream LICENSE. |
| fio | Pinned fio 3.33 runner and external ioengine headers | The installation includes upstream COPYING and MORAL-LICENSE. [Upstream distribution](https://github.com/axboe/fio/tree/fio-3.33) |
| libaio | https://codeberg.org/jmoyer/libaio 0.3.113 | Upstream authors; LGPL-2.1-or-later. See upstream COPYING. |
| OpenSSL | system package (test: 3.5.7) | Copyright OpenSSL authors; Apache-2.0 for this version. |
| Intel ISA-L | SDK erasure coding, from the SPDK checkout or a system development package | BSD-3-Clause. [Upstream license](https://github.com/intel/isa-l/blob/6f420b14a1e3e091bc9d15f508a54f82c007483c/LICENSE) |
| zlib | system package (test: 1.3.1) | Copyright Jean-loup Gailly and Mark Adler; zlib license. |
| jemalloc | 5.3.0, built with its C allocation interface for the pinned distribution | BSD-2-Clause, subject to upstream per-file notices. [Upstream license](https://github.com/jemalloc/jemalloc/blob/5.3.0/COPYING) |
| Protocol Buffers | Metrics serialization, tested with 3.21.12 | BSD-3-Clause for protobuf, with separate notices for bundled components. [Upstream license](https://github.com/protocolbuffers/protobuf/blob/v3.21.12/LICENSE) |
| Snappy | Metrics compression and KiteCache SST and value file compression, tested with 1.1.9 | BSD-3-Clause for Snappy, with separate notices for bundled components. [Upstream license](https://github.com/google/snappy/blob/1.1.9/COPYING) |
| LibYAML | Startup configuration in the SDK, Coordinator, MS and CS | MIT. [Upstream license](https://github.com/yaml/libyaml/blob/master/License) |
| libcurl | Control transport, optional Consul publication and metrics transport, version 7.85 or newer | curl license. [Upstream license](https://curl.se/docs/copyright.html) |
| libsystemd | Native systemd journal reader for the process dashboard | LGPL-2.1-or-later. See the installed systemd copyright notice. |
| FoundationDB C client | Default control-plane metadata driver, dynamically linked | Apache License 2.0. [Upstream notices](https://github.com/apple/foundationdb/blob/7.4.8/LICENSE) |
| PostgreSQL libpq | PostgreSQL metadata driver, dynamically linked | PostgreSQL License. [Upstream license](https://www.postgresql.org/about/licence/) |
| MariaDB Connector/C | Optional control-plane MySQL driver, dynamically linked | LGPL-2.1-or-later. [Upstream license](https://github.com/mariadb-corporation/mariadb-connector-c/blob/3.4/COPYING.LIB) |
| rdma-core | Optional native Chunk RPC transport using RDMA CM and libibverbs RC SEND/RECV | The rdma-core distribution includes the license and notices for each component. [Upstream rdma-core](https://github.com/linux-rdma/rdma-core) |
| liburing | Optional experimental I/O engines | Upstream describes the LGPL and MIT licensing options and the separate kernel header notice. [Upstream license notes](https://github.com/axboe/liburing/blob/master/README#license) |

A product distributor must include required notices/licenses and comply with each
library's redistribution/linking requirements, particularly LGPL for static libaio.
This document is attribution, not a replacement for upstream license text.

The optional [Photon build patch](cmake/photon-optional-file-cache.patch) adds a CMake switch for its filesystem cache in the pinned revision. The Linux libc++ build disables that module. The patch follows Photon's Apache-2.0 license. [Build instructions](docs/design/build.md#clang-with-libc-on-linux)

## KiteCache Plugin

[KiteCache](plugin/kitecache/README.md) pins a separate, unmodified [RocksDB submodule](plugin/kitecache/third_party/rocksdb) and builds it under a private C++ namespace. Its installation includes RocksDB, LevelDB and range-tree license notices under `share/licenses/kitecache/rocksdb/`. Consumers also link the Snappy package listed above.

## NeoFS Plugin

The optional [NeoFS Java binding](plugin/neofs/bindings/java/README.md) compiles against [Apache Hadoop](https://hadoop.apache.org/) and uses [SLF4J](https://www.slf4j.org/) and [Apache Commons Logging](https://commons.apache.org/proper/commons-logging/) for tests. [Pinned versions and checksums](plugin/neofs/bindings/java/Hadoop.cmake) apply to the standalone build. Applications supply their own Hadoop runtime. The installed JAR contains only the NeoFS client and its service registration.

The [NeoFS MetaServer](plugin/neofs/README.md) statically links the container support sources from [Folly v2025.05.26.00](https://github.com/facebook/folly/tree/v2025.05.26.00). Its distribution includes the Apache 2.0 license under `share/licenses/neofs/folly/`. Building these containers requires [Boost headers](adminserver/licenses/Boost.txt). The optional numeric index test uses the header-only [SDSL v3.0.4](https://github.com/xxsds/sdsl-lite/tree/v3.0.4) under its [BSD 3-Clause license](https://github.com/xxsds/sdsl-lite/blob/v3.0.4/LICENSE). Both repositories are pinned as unmodified submodules. The plugin installs no SDSL binaries or headers.

## RocksDB distribution

The independently built RocksDB plugin pins RocksDB and gflags as Git submodules. Its archive includes the RocksDB Apache 2.0 and GPL v2 license texts, LevelDB and range-tree notices, the BSD license for gflags linked into db_bench, and the notices from the supplied KyteStore SDK. [Plugin distribution](plugin/rocksdb/README.md) · [RocksDB license terms](https://github.com/meta/rocksdb/tree/v11.14.0#license) · [gflags license](https://github.com/gflags/gflags/blob/v2.3.0/COPYING.txt)

## AdminServer distribution

AdminServer compiles Boost.Beast and Boost.JSON under the [Boost Software License](adminserver/licenses/Boost.txt). The package includes libcurl, PostgreSQL libpq, the C++ runtime and their non-glibc runtime dependencies. The packager collects corresponding notices under `licenses/`. The monitoring distribution also includes unmodified upstream Prometheus and Grafana OSS releases with their notices. Exact archive versions, source URLs and SHA-256 checksums are pinned in the [bundle manifest](adminserver/monitoring.lock). [PostgreSQL license](https://www.postgresql.org/about/licence/) · [Prometheus source](https://github.com/prometheus/prometheus/tree/v3.5.3) · [Grafana OSS source](https://github.com/grafana/grafana/tree/v13.3.2)

## ChunkServer SPDK dependency

SPDK v25.09 (`a2f2a0b2794366fe1e42b97061782aae25119457`, BSD-3-Clause)
and its pinned DPDK submodule
(`48b18008507d4d2a1fce37f11f59e6f4bc19a5c1`, primarily BSD-3-Clause)
are external build dependencies. KyteStore compiles two patched SPDK source files for
direct-only Linux AIO opens, native AIO flush and spdk blob completion status. The external checkout retains its original
sources. The patch uses SPDK's BSD-3-Clause license. Preserve the upstream per-file
copyright and license notices when distributing them. The [build patch](cmake/spdk-v25.09-aio.patch) records KyteStore's changes.
