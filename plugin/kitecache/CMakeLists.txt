cmake_minimum_required(VERSION 3.20)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(KiteCache VERSION 0.1.0 LANGUAGES C CXX)
  include(GNUInstallDirs)
  include(CTest)
  set(KYTESTORE_SDK_ROOT "" CACHE PATH "Installed KyteStore SDK prefix")
  unset(KyteStoreClient_DIR CACHE)
  find_package(KyteStoreClient CONFIG REQUIRED PATHS "${KYTESTORE_SDK_ROOT}" NO_DEFAULT_PATH)
  set(KITECACHE_STANDALONE ON)
endif()

# Keep the embedded engine private to this plugin, including its C++ ABI and build options.
if(NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/rocksdb/include/rocksdb/db.h")
  message(FATAL_ERROR "Initialize plugin/kitecache/third_party/rocksdb or use ./build_plugins.sh --plugin kitecache")
endif()
if(KITECACHE_STANDALONE AND EXISTS "${KYTESTORE_SDK_ROOT}/manifest.json")
  file(READ "${KYTESTORE_SDK_ROOT}/manifest.json" manifest)
  string(JSON runtime GET "${manifest}" cxx_runtime)
  if(runtime STREQUAL "libcxx" AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "Use Clang with this libc++ SDK")
  endif()
  if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    string(REPLACE "xx" "++" stdlib "${runtime}")
    string(FIND " ${CMAKE_CXX_FLAGS} " " -stdlib=${stdlib} " sdk_stdlib_flag)
    if(sdk_stdlib_flag EQUAL -1)
      string(APPEND CMAKE_CXX_FLAGS " -stdlib=${stdlib}")
    endif()
  endif()
endif()
set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
set(CMAKE_POLICY_DEFAULT_CMP0126 NEW)
set(ARTIFACT_SUFFIX "-kitecache")
foreach(option WITH_TESTS WITH_CORE_TOOLS WITH_TOOLS WITH_TRACE_TOOLS WITH_BENCHMARK_TOOLS WITH_GFLAGS
    WITH_LIBURING FAIL_ON_WARNINGS ROCKSDB_BUILD_SHARED)
  set(${option} OFF)
endforeach()
# Use the same Snappy development package as the core build. Keep other codecs out of this engine.
find_package(Snappy CONFIG REQUIRED)
set(WITH_SNAPPY ON)
foreach(codec WITH_ZSTD WITH_LZ4 WITH_ZLIB WITH_BZ2)
  set(${codec} OFF)
endforeach()
set(PORTABLE ON)
# The SDK's Snappy package is built without RTTI. Keep this ABI private to the embedded engine.
set(USE_RTTI OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
add_subdirectory(third_party/rocksdb upstream EXCLUDE_FROM_ALL)
set_target_properties(rocksdb-kitecache PROPERTIES EXPORT_NAME kitecache_engine)
target_compile_definitions(rocksdb-kitecache PRIVATE ROCKSDB_NAMESPACE=kitecache_engine)

add_library(kitecache STATIC
  src/kitecache.cc
  src/resources.cc
  src/follower/follower.cc
  src/follower/view.cc
  src/monitoring/metrics.cc
  src/monitoring/metrics_endpoint.cc
  src/descriptor.cc
  src/bucket/admission.cc
  src/bucket/bucket.cc
  src/bucket/blob_fs/filesystem.cc
  src/bucket/blob_fs/reader.cc
  src/bucket/blob_fs/writer.cc
  src/bucket/compaction.cc
  src/eviction/worker.cc
  src/house_cleaner/worker.cc
  src/bucket/file_directory.cc
  src/bucket/files.cc
  src/shard/forwarding.cc
  src/shard/wire.cc
  src/shard/ownership.cc
  src/shard/shard.cc
  src/shard/plan.cc
  src/shard/read_routes.cc
  src/bucket/publisher.cc
  src/bucket/policy.cc
  src/bucket/secondary.cc
  src/bucket/store.cc
  src/bucket/ttl.cc)
add_library(KyteStore::kitecache ALIAS kitecache)
set_target_properties(kitecache PROPERTIES EXPORT_NAME kitecache POSITION_INDEPENDENT_CODE ON)
target_compile_features(kitecache PUBLIC cxx_std_17)
find_package(Threads REQUIRED)
target_link_libraries(kitecache PUBLIC KyteStore::sdk PRIVATE KyteStore::config rocksdb-kitecache Threads::Threads ${CMAKE_DL_LIBS})
target_compile_definitions(kitecache PRIVATE ROCKSDB_NAMESPACE=kitecache_engine)
target_compile_features(kitecache PRIVATE cxx_std_20)
foreach(target rocksdb-kitecache kitecache)
  target_compile_options(${target} PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-rtti>)
endforeach()
target_include_directories(kitecache PRIVATE src third_party/rocksdb/include PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)

if(DEFINED stdlib)
  target_compile_options(kitecache INTERFACE "-stdlib=${stdlib}")
  target_link_options(kitecache INTERFACE "-stdlib=${stdlib}")
endif()
install(FILES third_party/rocksdb/COPYING third_party/rocksdb/LICENSE.Apache third_party/rocksdb/LICENSE.leveldb
  DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/kitecache/rocksdb COMPONENT KiteCache)
install(DIRECTORY third_party/rocksdb/utilities/transactions/lock/range/range_tree/lib/
  DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/kitecache/rocksdb/range_tree COMPONENT KiteCache
  FILES_MATCHING PATTERN "COPYING.*" PATTERN "README" PATTERN "ft" EXCLUDE PATTERN "locktree" EXCLUDE
  PATTERN "portability" EXCLUDE PATTERN "util" EXCLUDE)
install(TARGETS kitecache rocksdb-kitecache EXPORT KiteCacheTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR} COMPONENT KiteCache)
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR} COMPONENT KiteCache)
install(EXPORT KiteCacheTargets NAMESPACE KyteStore::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KiteCache COMPONENT KiteCache)
install(FILES KiteCacheConfig.cmake DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KiteCache COMPONENT KiteCache)
if(TARGET kytestore_bundle_targets)
  add_dependencies(kytestore_bundle_targets kitecache)
endif()
if(BUILD_TESTING)
  add_subdirectory(tests)
endif()
