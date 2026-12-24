cmake_minimum_required(VERSION 3.20)

# CMake consumers select the product release while the shared library keeps its independent ABI version.
load_cache("${PACKAGE_BUILD}" READ_WITH_PREFIX product_ CMAKE_PROJECT_VERSION CMAKE_PROJECT_VERSION_MAJOR)
set(PACKAGE_FIND_VERSION "${product_CMAKE_PROJECT_VERSION}")
set(PACKAGE_FIND_VERSION_MAJOR "${product_CMAKE_PROJECT_VERSION_MAJOR}")
include("${PACKAGE_BUILD}/KyteStoreClientConfigVersion.cmake")
if(NOT PACKAGE_VERSION_EXACT OR NOT PACKAGE_VERSION_COMPATIBLE)
  message(FATAL_ERROR "SDK package version ${PACKAGE_VERSION} does not match product release ${PACKAGE_FIND_VERSION}")
endif()

execute_process(COMMAND "${NM}" -D --defined-only "${BLOB_SDK}"
  RESULT_VARIABLE code OUTPUT_VARIABLE blob_symbols)
if(NOT code EQUAL 0)
  message(FATAL_ERROR "Cannot inspect Blob SDK exports")
endif()
string(REPLACE "\n" ";" blob_lines "${blob_symbols}")
set(blob_exports "")
foreach(line IN LISTS blob_lines)
  if(line STREQUAL "" OR line MATCHES " A KYTESTORE_BLOB_19(@@KYTESTORE_BLOB_19)?$")
    continue()
  endif()
  if(NOT line MATCHES " T kytestore_blob_([a-z_]+)@@KYTESTORE_BLOB_19$")
    message(FATAL_ERROR "Unexpected Blob SDK export: ${line}")
  endif()
  list(APPEND blob_exports "${CMAKE_MATCH_1}")
endforeach()
list(SORT blob_exports)
set(expected_blob_exports
  append append_with_timeout apply_assignments batch_renew_leases change_lease change_lease_heads client_init client_init_from_file client_init_with_cache_options
  client_init_with_connection_pool client_init_with_io_options client_init_with_rdma_params client_init_with_resources
  client_init_with_transport client_release close close_async config_json create
  delete discard estimate_usage event_create event_release event_sequence event_signal event_timed_wait_after event_wait event_wait_after ftruncate handle_release hard_link id_format id_parse inspect_lease inspect_lease_heads list list_in_namespace list_names lookup_id
  lookup_id_in_namespace metrics_text multipread multipread_with_timeout namespace_create namespace_list
  namespace_rename namespace_soft_delete namespace_usage open peer_bytes_free peer_cached_placement peer_cached_topology peer_cached_writer_members peer_cached_writers peer_call peer_call_async peer_call_into peer_close
  peer_info peer_ingress peer_open peer_open_on_runtime peer_placement_free peer_publish_position peer_reply_set peer_reply_take peer_stop_heartbeat peer_validate_options pread pread_with_timeout
  probe_and_set_params read_assignments rename rename_with_mode
  resource_snapshot_free runtime_acquire runtime_plan runtime_post runtime_release runtime_stats runtime_worker
  stat sync_meta sync_meta_async topology_join topology_leave topology_list topology_renew topology_snapshot_free truncate
  unlink unlink_by_prefix)
if(NOT blob_exports STREQUAL expected_blob_exports)
  message(FATAL_ERROR "Unexpected Blob C ABI: ${blob_exports}")
endif()
# Optional plugin libraries remain downstream consumers even when enabled in the same build.
foreach(binary IN ITEMS BLOB_SDK METASERVER COORDINATOR)
  if(NOT DEFINED ${binary})
    continue()
  endif()
  execute_process(COMMAND "${NM}" -C --defined-only "${${binary}}" RESULT_VARIABLE code OUTPUT_VARIABLE internals)
  if(NOT code EQUAL 0 OR internals MATCHES "kytestore::kitecache::|kitecache_engine::|kytestore_rocksdb::")
    message(FATAL_ERROR "${binary} contains a plugin implementation or cannot be inspected")
  endif()
  if(binary STREQUAL "BLOB_SDK" AND internals MATCHES "kyte::coordinator::(topology|resources)::(Directory::Apply|RecordCodec::Store)")
    message(FATAL_ERROR "The Blob SDK must only link the client side of the Coordinator plugin topology protocol")
  endif()
endforeach()
execute_process(COMMAND "${NM}" -D --defined-only "${CLIENT}"
  RESULT_VARIABLE code OUTPUT_VARIABLE symbols ERROR_VARIABLE error)
if(NOT code EQUAL 0)
  message(FATAL_ERROR "Cannot inspect client exports: ${error}")
endif()
string(REPLACE "\n" ";" lines "${symbols}")
set(exports 0)
foreach(line IN LISTS lines)
  # llvm-nm also prints the version suffix on the absolute ELF version node.
  if(line STREQUAL "" OR line MATCHES " A KYTESTORE_CLIENT_8(@@KYTESTORE_CLIENT_8)?$")
    continue()
  endif()
  if(NOT line MATCHES " T kytestore_[a-z0-9_]+@@KYTESTORE_CLIENT_8$")
    message(FATAL_ERROR "Unexpected client ABI export: ${line}")
  endif()
  math(EXPR exports "${exports}+1")
endforeach()
foreach(entry IN ITEMS io_pool_create io_pool_create_elastic io_pool_create_blob io_pool_workers io_post_blob io_pool_destroy io_pool_stats io_pool_lane_stats io_post io_post_on io_post_shared
                       io_current io_current_worker io_control io_wait_fd io_park io_wake io_call_native client_open_pooled client_open_pooled_on client_open_pooled_rdma
                       chunk_cache_create chunk_cache_create_on chunk_cache_destroy chunk_cache_probe chunk_cache_transfer chunk_cache_stats
                       chunk_cache_inflight)
  if(NOT symbols MATCHES "kytestore_${entry}@@KYTESTORE_CLIENT_8")
    message(FATAL_ERROR "Missing private SDK runtime entry: ${entry}")
  endif()
endforeach()
if(NOT exports EQUAL 69 OR NOT symbols MATCHES "kytestore_client_open_target_rdma@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_create_tagged@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_read_unitv@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_multi_read@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_inspect_creation@@KYTESTORE_CLIENT_8" OR NOT symbols MATCHES "kytestore_chunk_read_unit@@KYTESTORE_CLIENT_8" OR NOT symbols MATCHES "kytestore_chunk_create_unit@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_client_resolve_disk@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_client_exchange_deadline@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_client_exchange_trace@@KYTESTORE_CLIENT_8" OR NOT symbols MATCHES "kytestore_client_open_target@@KYTESTORE_CLIENT_8" OR NOT symbols MATCHES "kytestore_chunk_create_with_profile@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_appendv_with_result@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_append_with_result@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_mark_readonly@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_sync@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_freeze@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_trim_clusters@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_seal_batch@@KYTESTORE_CLIENT_8" OR
   NOT symbols MATCHES "kytestore_chunk_seal_frozen@@KYTESTORE_CLIENT_8")
  message(FATAL_ERROR "Unexpected Client C ABI (found ${exports} exports): ${symbols}")
endif()

# A version script restricts definitions. Check imports and loader dependencies
# as well so an application cannot supply or interpose the SDK's Photon runtime.
find_program(READELF NAMES readelf llvm-readelf REQUIRED)
foreach(library IN ITEMS "${BLOB_SDK}" "${CLIENT}")
  execute_process(COMMAND "${READELF}" --wide --dynamic --dyn-syms "${library}"
    RESULT_VARIABLE code OUTPUT_VARIABLE elf ERROR_VARIABLE error)
  if(NOT code EQUAL 0)
    message(FATAL_ERROR "Cannot inspect dynamic dependencies of ${library}: ${error}")
  endif()
  string(TOLOWER "${elf}" elf)
  if(elf MATCHES "(\\(needed\\)|[ \t]und[ \t]+)[^\n]*photon[^\n]*")
    message(FATAL_ERROR "${library} references an external Photon runtime: ${CMAKE_MATCH_0}")
  endif()
endforeach()

execute_process(COMMAND "${NM}" -C --defined-only "${CLIENT}"
  RESULT_VARIABLE code OUTPUT_VARIABLE symbols)
if(NOT code EQUAL 0 OR symbols MATCHES "kyte::v2::local::(ChunkRepairer|LocalChunkStore|MemoryLocalKV|PhotonChunkServer|PhotonFileChunkFS|PhotonSpdkChunkFS|DiskMetadataDirectory|PhotonChunkJournal|PhotonChunkMetaCheckpoint|RecoverChunks|ChunkServerAdminEndpoint|ChunkServerMetricsReporter|MetricsEncoder)" OR symbols MATCHES "kyte::AdmissionController")
  message(FATAL_ERROR "Client library contains server/storage implementation or cannot be inspected")
endif()
execute_process(COMMAND "${NM}" -C --defined-only "${SERVER}"
  RESULT_VARIABLE code OUTPUT_VARIABLE symbols)
if(NOT code EQUAL 0 OR symbols MATCHES "kytestore::client::ClientCore" OR symbols MATCHES "kytestore_client_open" OR (NOT IO_ENGINES AND symbols MATCHES "PhotonFileChunkFS"))
  message(FATAL_ERROR "Standalone ChunkServer contains the SDK, ClientCore or test file storage, or cannot be inspected")
endif()
if(IO_ENGINES AND NOT symbols MATCHES "PhotonFileChunkFS")
  message(FATAL_ERROR "Experimental ChunkServer is missing its requested directory layout")
endif()
message(STATUS "PASS Blob SDK ABI, ${exports} internal Chunk Client exports and client/server boundaries")

# A process-wide new override charges every heap allocation against the CS budget.
# The MS only configures its RPC and SQL concurrency and uses the selected native heap.
if(DEFINED METASERVER)
  foreach(binary IN ITEMS SERVER METASERVER)
    execute_process(COMMAND "${NM}" -D -C --defined-only "${${binary}}"
      RESULT_VARIABLE code OUTPUT_VARIABLE exports)
    if(NOT code EQUAL 0)
      message(FATAL_ERROR "Cannot inspect heap ownership of ${binary}")
    endif()
    if(exports MATCHES " T operator new[(]unsigned (long|int)[)]")
      if(binary STREQUAL "METASERVER")
        message(FATAL_ERROR "MetaServer linked the ChunkServer heap budget")
      endif()
    elseif(binary STREQUAL "SERVER")
      message(FATAL_ERROR "ChunkServer lost its process heap budget")
    endif()
  endforeach()
endif()
