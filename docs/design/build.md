# Build and install KyteStore

Use `./build.sh --release` to produce separate relocatable server and SDK packages for compatible Linux hosts. The [Quick Start](../../README.md#quick-start) uses the unpacked files in `output/release/`. For a host-linked installation of the services, SDK and tools under one prefix, run `./build.sh --install-only --output "$KYTESTORE_PREFIX"` after setting `KYTESTORE_PREFIX` to your installation directory. Keep the dependency build paths on the host. [Deploy a single-node cluster](quickstart.md)

Build the cluster administration console independently with `./build_admin_server.sh`. Its C++20 CMake project shares the Coordinator wire codec and uses Boost.Beast, Boost.JSON, libcurl and libpq. The [console build requirements](../../adminserver/README.md#build) are separate from the storage engines. Add `--with-monitoring` for a Linux x86-64 package containing Prometheus and Grafana OSS. Both variants ship a deployment script and write the archive and checksum under `output/release/adminserver/`. [Run the cluster console](../guides/cluster-admin.md)

The project builds with CMake 3.20 or newer and a C++20 compiler. The public Blob C++ SDK requires C++17. The internal Chunk Client C++ headers require C++20. A Linux build with `KYTE_ENABLE_PHOTON=ON` produces the TCP Client. The standalone ChunkServer also requires `KYTE_ENABLE_SPDK=ON`. [CMake targets](../../CMakeLists.txt)

Fresh standalone builds default to Clang and libc++. The native toolchain selects `clang++-16` when available, otherwise `clang++`, and uses the matching C driver. Install the Clang, libc++ and libc++abi development packages. CMake honors an explicitly selected toolchain or compiler and keeps the toolchain of an existing build directory. Use a new directory for each compiler selection.

```sh
cmake -S . -B build-clang
CC=gcc CXX=g++ cmake -S . -B build-gcc
CC=clang-16 CXX=clang++-16 cmake -S . -B build-clang-gnu -DKYTE_CXX_STDLIB=libstdcxx
```

Build Photon, protobuf and Snappy with the same C++ standard library as every KyteStore component. Applications can select their own standard library through the installed Client's C ABI. GCC 12 with libstdc++, Clang 16 with libstdc++, and Clang 16 with libc++ passed the 50-case SPDK suite. The libc++ fault-injection build passed 53 cases. Build and ABI verification (historical, `02ffad2:tests/benchmarks/results/2026-11-22-append-latency/toolchains.json`)

## Prepare a Linux build

Run the following commands from the repository root on Ubuntu 24.04 x86-64. Install the host packages and build the pinned dependencies once. The dependency builder expects an empty destination.

```sh
sudo bash scripts/ci/install-ubuntu-deps.sh --with-tests
deps="$HOME/.local/kytestore-deps"
CMAKE_BUILD_PARALLEL_LEVEL=8 bash scripts/ci/build-ut-deps.sh "$deps"
```

For native RDMA, include `--rdma` when installing system dependencies to install the RDMA CM and verbs headers.

```sh
sudo bash scripts/ci/install-ubuntu-deps.sh --with-tests --rdma
bash scripts/ci/build-ut-deps.sh "$deps"
```

Set the paths in the shell where you run `build.sh`. The private prefix supplies the matching protobuf, Snappy and liburing builds. SPDK's DPDK modules are discovered through pkg-config. The release packager uses the upstream notices collected by the dependency builder.

```sh
export PHOTON_ROOT="$deps/photon" SPDK_ROOT="$deps/spdk" KYTE_FDB_ROOT="$deps/fdb/usr"
export LIBAIO_LIBRARY="/usr/lib/$(gcc -print-multiarch)/libaio.so"
export PKG_CONFIG_PATH="$SPDK_ROOT/dpdk/build/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
export KYTE_LICENSE_DIR="$deps/licenses"
export KYTE_BUILD_DIR="$PWD/build-release"
export CMAKE_GENERATOR=Ninja
export CMAKE_PREFIX_PATH="$deps/prefix${CMAKE_PREFIX_PATH:+:$CMAKE_PREFIX_PATH}"
```

These paths apply to both the unit-test and production build trees. Run `./build.sh` as a regular user to start a private PostgreSQL instance and run the full local UT before packaging. Pass additional native dependency paths after `--` to apply them to both trees. Keep the dependency paths available when running a host-linked installation. Use `./build.sh --rdma` to package the RDMA-enabled SDK and server. Use a separate build directory for a different compiler or standard library. [Build and install](../../README.md#quick-start)

## Prerequisites

- Set `PHOTON_ROOT` to the Photon build directory containing `include/` and `output/libphoton.a`. Set `LIBAIO_LIBRARY` to the full path of the Linux libaio library. The pinned dependency revisions are recorded in the [third-party inventory](../../THIRD_PARTY.md).
- Install development files for OpenSSL, zlib, protobuf (including `protoc`), Snappy and libcurl 7.85 or newer. Executables use jemalloc by default. Set `-DKYTE_PROCESS_ALLOCATOR=system` to select the system allocator.

The SDK uses Intel ISA-L for EC encoding when its headers and library are available. The standard Linux build uses
the ISA-L archive built with SPDK. An SDK-only build can use a system ISA-L development package. CMake prints the
selected backend at configure time. Set `-DKYTE_ENABLE_ISAL=OFF` to build the portable scalar encoder. Both encoders
produce the same data, parity and UAW redo bytes. [Stripe encoder](../../src/sdk/core/stripe_encoder.cc)

On x86 with SSE4.2, builds with the ISA-L CRC header and library also use its runtime-dispatched CRC32C for buffers of 256 bytes or more. Small headers use the processor's CRC instruction. Builds without ISA-L use the existing SSE4.2 or portable CRC32C implementation. All paths produce the same on-disk and wire checksums. [Checksum implementation](../../src/common/crc32c.cc)

## Coordinator

The dependency builder stages the FoundationDB C client used by the default Coordinator and MS provider. For a custom installation, set `KYTE_FDB_ROOT` to its prefix (C API 7.3 or later). Install `libpq-dev` for the PostgreSQL provider and `libsystemd-dev` for native process journal access. Both metadata drivers are enabled by default. A SQL-only build can select `-DKYTE_ENABLE_FDB=OFF` and configure both services with `metastore-backend: postgres`. The hosted coverage build compiles the PostgreSQL backend. The test dependency installer also provides the PostgreSQL server and client programs for disposable integration tests. An optional MySQL connector build requires `-DKYTE_ENABLE_MYSQL=ON` and its development libraries. [Coordinator deployment](coordinator.md) · [Test guide](../../tests/README.md)

## Relocatable Linux bundle

The top-level CMake project supplies the version. One build compiles the servers, SDK, operator tools and benchmarks with the selected standard library and packages the two roles from that build tree. The default is `libcxx`. For a custom dependency prefix, select the library with the root script.

```sh
./build.sh --release --stdlib libcxx
./build.sh --release --stdlib libstdcxx
```

With pinned dependencies, choose the runtime once when preparing the dependency prefix. The build helper reads that choice from the prefix. Keep separate prefixes and build directories for different runtimes. The dependency build includes Photon, protobuf, Snappy and the C-only jemalloc allocator. Packaging checks every shipped ELF's resolved dependencies and rejects a second C++ runtime before publishing either archive.

```sh
runtime=libstdcxx
deps="$HOME/.local/kytestore-deps-$runtime"
bash scripts/ci/build-ut-deps.sh "$deps" "$runtime"
bash scripts/ci/build-linux.sh bundle "$deps" "$PWD/build-release-$runtime" "$PWD/output"
```

Add `--bindings=java` with a Linux JDK 17 or later to include Java in the SDK archive. The flag accepts a comma-separated list of implemented languages. Java is currently available. Selecting Python, including `--bindings=java,python`, reports an error before CMake starts. Unknown names also fail before building. Omitting the flag builds the C and C++ SDK without requiring a JDK. [Java SDK guide](../guides/java-sdk.md)

| Distribution | Release archive for v2.2.0 on x86-64 | Installed contents |
| --- | --- | --- |
| Server | `output/release/server/kytestore-server-rel-v2.2.0-x86_64-libcxx.tar.gz` | `bin/` with CS, MS and Coordinator, `libs/` with their runtime dependencies, `tools/` with native workloads in `tools/bench_tool/`, the agent guide in `aiops/skills.md`, the architecture overview in `README.md` and the `docs/` and `releases/` directories |
| SDK | `output/release/sdk/kytestore-sdk-rel-v2.2.0-x86_64-libcxx.tar.gz` | Public C and C++ Blob headers under `include/`, SDK runtime under `libs/`, the CMake package under `share/KyteStoreClient/cmake/`, examples and notices. With Java selected, `bindings/java/` contains the JAR, POM, guide and example, and `libs/libkytestore_java.so` provides JNI. |

For `libstdcxx`, both filenames end in `-libstdcxx.tar.gz`. The output profile points to the latest successful pair. Choose a second `--output` directory to keep both variants directly accessible. Debug uses `output/debug/{server,sdk}/`, the `dbg` filename marker and retains debug symbols. Each build stages and checks both packages before switching the profile to the new pair. Each role directory also contains its unpacked files. The adjacent `.tar.gz.sha256` verifies the transfer. Inside each archive, `SHA256SUMS` covers its files and `manifest.json` records the release, role, C++ runtime and source revision. Service binaries accept `--version`. The SDK exposes `KYTESTORE_VERSION_STRING` in `<kytestore/version.h>`. Library SONAMEs and protocol versions follow their own ABI rules.

### Install a downloaded archive

Download the archive and its adjacent checksum to the same directory. To install the libc++ SDK into a user-owned prefix, run

```sh
name=kytestore-sdk-rel-v2.2.0-x86_64-libcxx
sha256sum -c "$name.tar.gz.sha256"
tar -xzf "$name.tar.gz"
"$name/install.sh" --check
"$name/install.sh" --prefix "$HOME/opt/kytestore-sdk"
cmake -S /path/to/application -B app-build -DCMAKE_PREFIX_PATH="$HOME/opt/kytestore-sdk"
```

Use the server archive's `install.sh` with its own prefix on service hosts. Both installers work offline with a POSIX shell and standard GNU/Linux utilities, as an unprivileged user. The default destination is `$HOME/.local/kytestore/<archive-name-without-.tar.gz>`. The installer checks the architecture, minimum glibc, checksums, library links and dynamic loader. It verifies the staged files before publishing the directory. A repeated installation of the same package verifies the existing copy. Use a fresh prefix when changing roles or releases.

| Use | Included in the archive | Provide on the host |
| --- | --- | --- |
| Run an application linked to the SDK | Public Blob library, internal transport, selected C++ runtime and transitive shared libraries | Compatible Linux, glibc and loader, plus a reachable Coordinator to use the cluster |
| Build a C or C++ SDK application | Public headers, CMake targets and example sources in `share/doc/kytestore/sdk-examples.md` | A C11 or C++17 toolchain and CMake 3.20+ for the packaged examples |
| Run Coordinator, MS and CS | Service executables, enabled metadata client libraries, SPDK AIO and native runtime dependencies | Coordinator and MS need a provisioned FoundationDB cluster and its connection file, or an explicitly configured SQL database. CS needs writable data and metadata paths and a filesystem supporting direct I/O for its AIO device |
| Use optional server tools | Native tools, benchmarks, fio engines, Python scripts and AIOps command | Python 3 for the scripts and system CA certificates for HTTPS metrics. The optional metastore comparison benchmark also needs the drivers for the backends being measured |

To inspect optional system packages on Debian or Ubuntu, run `./install.sh --print-deps` from the extracted role. Install a set explicitly as root using a configured APT repository. The SDK offers `development`. The server offers `tools`, `benchmarks` and `postgres`. For example, `sudo ./install.sh --install-deps postgres` installs the database software on a chosen database host. Provision its database and credentials separately. For an SDK built with libc++, select Clang and `-stdlib=libc++` when compiling the C++ examples. [SDK examples](sdk-examples.md) · [PostgreSQL settings](metastore.md)

Source builds use the LibYAML development package (`libyaml-dev` on Debian and Ubuntu). Binary distributions include its runtime for loading the role configuration. [Service discovery and startup configuration](service-discovery.md)

Each manifest gives the glibc requirement of that specific build. The server also records SPDK's configured CPU target under `static_components.SPDK.target_arch`. The pinned CI dependency build targets x86-64-v2. A custom `native` build needs a CPU compatible with the builder. For a host-linked development installation with the internal Chunk Client headers and target, use `./build.sh --install-only --output PREFIX`.

Packaging follows the ELF dependency closure and checks resolution after installing relative library search paths. Install the distribution's copyright files on Debian-based builders. For privately built runtime libraries, supply their notices under `KYTE_LICENSE_DIR/<SONAME>/`. Static component notices can be supplied under the corresponding component name. [Operator commands](chunk-tools.md)

SPDK loads the deployment's OpenSSL configuration during startup. A minimal container using the built-in default provider can select the bundled configuration with `export OPENSSL_CONF="$PWD/share/kytestore/openssl.cnf"` from the release directory. Sites using a custom provider supply its policy and provider module.

## Clang with libc++ on Linux

To build dependencies in their own fresh build directories, select the matching compiler and standard library in their build shell. The top-level KyteStore default already supplies these settings when configured in a clean shell.

```sh
export CC=clang-16 CXX=clang++-16 CXXFLAGS=-stdlib=libc++
```

On Debian the LLVM 16 headers and linker files come from `libc++-16-dev` and `libc++abi-16-dev`. For a private LLVM installation, add `-isystem $LLVM_ROOT/include/c++/v1` to `CXXFLAGS` and `-L$LLVM_ROOT/lib -Wl,-rpath,$LLVM_ROOT/lib` to `LDFLAGS` for fresh configurations. For custom builds, supply a jemalloc library built with `--disable-cxx` using `-DKYTE_JEMALLOC_LIBRARY=/path/to/libjemalloc.so`. Some distribution builds of jemalloc pull in libstdc++ through their C++ allocation wrappers.

For the pinned Photon revision, apply the optional file-cache patch once in a private Photon checkout. KyteStore uses Photon's socket, threading and AIO modules. The separate Photon filesystem cache passes a C++ string through varargs and fails to compile with Clang. The patch adds a switch for this module. GNU `ar` flattens the nested archives used by this Photon release.

```sh
patch -d "$PHOTON_SRC" -p1 < cmake/photon-optional-file-cache.patch
cmake -S "$PHOTON_SRC" -B "$PHOTON_ROOT" -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_AR="$(command -v ar)" -DPHOTON_ENABLE_FILE_CACHE=OFF \
  -DPHOTON_ENABLE_LIBCURL=OFF -DPHOTON_ENABLE_BLK=OFF -DPHOTON_ENABLE_URING=OFF \
  -DPHOTON_BUILD_TESTING=OFF
cmake --build "$PHOTON_ROOT" -j4
```

If your prebuilt Photon archive enables io_uring, pass `-DKYTE_URING_LIBRARY=/path/to/liburing.so` when building KyteStore, including the production SPDK AIO bundle.

The verification build used protobuf 3.21.12 and Snappy 1.1.9 built with those same compiler settings. For static dependencies set `CMAKE_POSITION_INDEPENDENT_CODE=ON`. Use a matching `protoc` executable from either toolchain. With the ABI-matched libraries installed under `$DEPS`, append the following arguments to the KyteStore configuration command below. Adjust `lib` to the install prefix's library directory.

```sh
-DProtobuf_INCLUDE_DIR="$DEPS/include" -DProtobuf_LIBRARY="$DEPS/lib/libprotobuf.a" \
-DProtobuf_LITE_LIBRARY="$DEPS/lib/libprotobuf-lite.a" -DProtobuf_PROTOC_EXECUTABLE="$PROTOC" \
-DSNAPPY_INCLUDE_DIR="$DEPS/include" -DSNAPPY_LIBRARY="$DEPS/lib/libsnappy.a"
```

For libaio installed outside system paths, pass its prefix to Photon's `CMAKE_PREFIX_PATH` and its header directory to KyteStore's `LIBAIO_INCLUDE_DIR`. SPDK, DPDK and libaio expose C interfaces.

## Standalone Client and SDK package

Run these commands from the KyteStore repository root with `PHOTON_ROOT` and `LIBAIO_LIBRARY` set.

```sh
cmake -S . -B build-client -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=OFF \
  -DPHOTON_ROOT="$PHOTON_ROOT" -DLIBAIO_LIBRARY="$LIBAIO_LIBRARY"
cmake --build build-client -j4
ctest --test-dir build-client --output-on-failure
cmake --install build-client --prefix "$PWD/sdk-install"
```

The `KyteStoreClient` CMake package follows the product version. Use `find_package(KyteStoreClient 2 CONFIG REQUIRED)` and link `KyteStore::sdk` for C and C++ Blob applications. A build without Photon supports Blob catalog operations. For remote data I/O, deploy the Photon-enabled package with its companion `libkytestore_client.so.8`. Photon is linked statically into that companion library. Tools that talk to one wire v19 ChunkServer can link the internal `KyteStore::client` target in a host-linked installation. Set `CMAKE_PREFIX_PATH` to the install prefix. [Blob SDK](sdk.md#blob-interface) · [Single-node integration example](sdk.md#build-a-single-node-chunk-sdk-example)

## Build the ChunkServer

Set `SPDK_ROOT` to the built SPDK checkout and use a separate build directory.

```sh
cmake -S . -B build-spdk -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON -DSPDK_ROOT="$SPDK_ROOT" \
  -DPHOTON_ROOT="$PHOTON_ROOT" -DLIBAIO_LIBRARY="$LIBAIO_LIBRARY"
cmake --build build-spdk -j4
```

## ChunkServer storage target

The standalone server uses SPDK AIO over a primary `device.img` per process. First format creates the additional sparse images for a [partitioned disk](../guides/configuration.md#size-a-chunkserver-and-control-backpressure). Keep all images with their matching metadata. Supply the service port and two static directory options. The same paths can be set through `KYTE_DISK_DATA_DIR` and `KYTE_DISK_META_DIR`. Command-line values take precedence. Raw NVMe targets are currently disabled.

| Option | Scope | Contents |
|---|---|---|
| `--disk-data-dir` | One disk | An existing directory containing `device.img`. Supply a writable regular file, at least 16 MiB, large enough for the configured Chunk and aligned to 4 KiB. The image size sets the device capacity. |
| `--disk-meta-dir` | One disk | The matching `disk.conf`, chunk operation journal and chunk meta checkpoints. First initialization can create this directory. Keep it paired with its image across restarts. |
| `--node-config-dir` | One node | The shared `chunkserver.conf` for all disk processes on the node. Defaults to `/var/lib/kytestore`. |

Use distinct directories on persistent filesystems that support direct I/O. Multi-partition disks also require Linux file hole punching. Data and metadata can share a filesystem. If they do, reserve free filesystem space outside the image for metadata growth. The server checks the on-image identity against the disk metadata at startup. [Metadata capacity](chunk-layout.md#disk-metadata-capacity) · [Startup validation](../../src/service/process_resources.cc)

```sh
# Set TMPDIR to a filesystem that supports direct I/O.
disk_dir=$(mktemp -d "${TMPDIR:-/tmp}/kyte-aio.XXXXXX")
mkdir "$disk_dir/data"
truncate -s 256M "$disk_dir/data/device.img"
export KYTE_DISK_DATA_DIR="$disk_dir/data" KYTE_DISK_META_DIR="$disk_dir/meta"
export KYTE_NODE_CONFIG_DIR="$disk_dir/node"
./build-spdk/kytestore_chunkserver 19000 --check-config
# Initialize the new image on the first start.
./build-spdk/kytestore_chunkserver 19000 --format-spdk
# Reopen the same disk after stopping the server.
./build-spdk/kytestore_chunkserver 19000
```

Linux SPDK AIO defaults to completion events. With a positive `idle-poll-us` (50 µs by default) each RTC waits on SPDK's completion descriptor. A new submission wakes it immediately. Use `--spdk-aio-interrupts=false` to poll outstanding operations. Setting `idle-poll-us=0` requests continuous polling. Both paths submit and complete on the same owner. [Disk owner implementation](../../src/chunkserver/spdk_chunk.cc) · Measured latency and CPU (historical, `v2.0.2:docs/benchmarks/chunkserver-io.md#foreground-io`)

## Experimental storage engines

Configure Photon with `PHOTON_ENABLE_URING=ON` and install the liburing headers and library. Enable `KYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON` in a separate SPDK-enabled KyteStore build. If liburing is installed in a private prefix, set `KYTE_URING_INCLUDE` and `KYTE_URING_LIBRARY`. The storage engine is selected once at startup. The SDK and its wire protocol are shared by all engines.

| Startup option | Storage target | Data path |
|---|---|---|
| `--io-engine=auto` (default) | `device.img` in the data directory | spdk blob over Linux AIO |
| `--io-engine=spdk-aio` | `device.img` in the data directory | spdk blob over Linux AIO |
| `--io-engine=spdk-uring` | `device.img` in the data directory | Same spdk blob format over the experimental SPDK io_uring bdev |
| `--io-engine=photon-uring` | Directory on a filesystem that supports direct IO | One direct-IO file per Chunk, submitted through Photon's io_uring event engine |

For the experimental Photon file engine, supply an empty data directory on first format. It stores a disk identity and a `chunks/` subdirectory there. The journal and checkpoint use the configured disk metadata directory. Reopen both directories together. The two SPDK image drivers can reopen the same image and metadata without formatting. The Photon file engine uses individual Chunk files.

The SDK benchmark runs an independent ChunkServer for each engine, compares payloads and reopens each store. Use `--owner-cpu`, `--helper-cpus` and `--sdk-cpus` to match the CPU placement of the test machine. Measurement and reproduction (historical, `v2.0.2:docs/benchmarks/storage-engines.md#chunk-io-engines`)

The release also installs `blob_tool`, `admin_tool`, and, on Linux, the matched `chunk_fio` and `blob_fio` engines and runner. Set `-DKYTE_FIO_SOURCE_DIR` to a configured fio 3.33 tree for an offline build. [Operator tool guide](../../tools/README.md)
