find_package(Python3 REQUIRED COMPONENTS Interpreter)
option(KYTE_TEST_BASIC_ONLY "Run basic and mock module tests without external services or storage engines" OFF)
if(KYTE_TEST_BASIC_ONLY AND (KYTE_TEST_POSTGRES_INTEGRATION OR KYTE_TEST_MYSQL_INTEGRATION))
  message(FATAL_ERROR "Basic unit tests and database integration tests require separate build directories")
endif()
add_executable(kytestore_ut
  chunkserver/spdk/spdk_shutdown_test.cc
  chunkserver/io/read_merge_planner_test.cc
  chunkserver/io/batch_reader_test.cc
  chunkserver/storage/local_chunk_test.cc
  chunkserver/storage/localkv_test.cc
  chunkserver/storage/metadata_test.cc
  client/chunk_rpc_queue_test.cc
  client/rpc_dispatch_test.cc
  client/control_endpoint_pool_test.cc
  common/config/registry_test.cc
  common/catalog_replay_contract.cc
  common/create_receipt_contract.cc
  common/creation_probe_handoff.cc
  common/ec_repair_oracle.cc
  common/metaserver_fixture.cc
  metaserver/id_allocator_test.cc
  metaserver/lease_test.cc
  metaserver/namespace_test.cc
  metaserver/meta_rpc_receipt_test.cc
  metaserver/metadata_gc_test.cc
  metaserver/inspection_test.cc
  metaserver/metaserver_api_test.cc
  metaserver/metaserver_group_claim_test.cc
  metaserver/metaserver_group_decision_test.cc
  metaserver/metaserver_placement_test.cc
  metaserver/metaserver_private_group_test.cc
  metaserver/metaserver_replica_health_test.cc
  metaserver/metaserver_seal_worker_test.cc
  metaserver/metaserver_service_test.cc
  metaserver/read_map_cache_test.cc
  metastore/metastore_test.cc
  protocol/ec_repair_test.cc
  protocol/inventory_page_fault_test.cc
  protocol/coordinator_wire_test.cc
  coordinator/directory_host_test.cc
  coordinator/resource_topology_test.cc
  runner/main.cc
  runtime/common_util_test.cc
  runtime/crc32c_test.cc
  runtime/dashboard_instance_test.cc
  runtime/dashboard_log_test.cc
  runtime/lifecycle_test.cc
  runtime/log_test.cc
  runtime/memory_budget_test.cc
  runtime/memory_test.cc
  sdk/blob_read_map_test.cc
  sdk/blob_read_planner_test.cc
  sdk/completion_window_test.cc
  sdk/blob_recovery_read_planner_test.cc
  sdk/peer_async_test.cc
  sdk/peer_connection_test.cc
  sdk/plugin_topology_test.cc
  sdk/blob_sdk_test.cc
  sdk/stripe_encoder_test.cc
  service/admission_test.cc
  service/control_plane_config_test.cc
  service/server_config_test.cc
  service/startup_settings_test.cc
  transport/control_listener_test.cc
  transport/control_transfer_fault_test.cc)
set_target_properties(kytestore_ut PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
target_include_directories(kytestore_ut PRIVATE "${PROJECT_SOURCE_DIR}/tests" "${KYTE_SYSTEMD_INCLUDE_DIR}")
target_link_libraries(kytestore_ut PRIVATE kyte_stripe_encoder kyte_recovery_read_planner)
target_compile_options(kytestore_ut PRIVATE -UNDEBUG)
target_compile_definitions(kytestore_ut PRIVATE
  KYTE_TEST_SOURCE_DIR="${PROJECT_SOURCE_DIR}" KYTE_TEST_BUILD_DIR="${PROJECT_BINARY_DIR}"
  KYTE_TEST_BLOB_SDK="$<TARGET_FILE:kytestore_sdk>"
  KYTE_TEST_IO_ENGINES="$<BOOL:${KYTE_ENABLE_IO_ENGINE_EXPERIMENTS}>"
  KYTE_TEST_PYTHON="${Python3_EXECUTABLE}" KYTE_TEST_NM="${CMAKE_NM}")
target_link_libraries(kytestore_ut PRIVATE kytestore_sdk kyte_metastore kyte_coordinator kyte_metaserver kyte_chunkserver
  kyte_local_chunk kyte_disk_layout kytestore_process_allocator ${CMAKE_DL_LIBS})
if(KYTE_ENABLE_PHOTON)
  target_sources(kytestore_ut PRIVATE
    chunkserver/journal/chunk_journal_test.cc
    chunkserver/journal/journal_replay_fault_test.cc
    chunkserver/journal/journal_rotation_test.cc
    chunkserver/journal/metadata_recovery_test.cc
    chunkserver/journal/photon_chunk_meta_checkpoint_test.cc
    chunkserver/journal/photon_recovery_test.cc
    chunkserver/journal/recovery_resources_test.cc
    chunkserver/storage/chunk_repair_test.cc
    chunkserver/storage/chunk_scrub_test.cc
    chunkserver/storage/lifecycle_recovery_test.cc
    chunkserver/storage/photon_lifecycle_fs_test.cc
    chunkserver/storage/photon_read_snapshot_test.cc
    chunkserver/storage/replica_install_fault_test.cc
    client/chunk_client_contract_test.cc
    client/client_c_test.c
    client/client_parallel_test.cc
    client/client_runtime_test.cc
    client/internal_chunk_client_test.cc
    client/meta_repair_topology_test.cc
    client/repair_tail_fault_test.cc
    client/sdk_test.cc
    client/sdk_job_cache_test.cc
    client/sdk_worker_shutdown_test.cc
    common/blob_peer_fixture.cc
    sdk/chunk_cache_test.cc
    sdk/blob_io_fault_test.cc
    sdk/blob_runtime_test.cc
    sdk/private_group_fault_test.cc
    service/chunkserver_admin_test.cc
    service/chunkserver_host_fault_test.cc
    service/repair_topology_file_test.cc
    service/maintenance_scheduler_test.cc
    service/membership_test.cc
    service/metrics_encoding_test.cc
    service/metrics_reporter_fault_test.cc
    service/metrics_test.cc
    service/process_resources_test.cc
    service/cpu_placement_test.cc
    service/disk_partition_test.cc
    transport/chunk_transport_test.cc
    transport/aio_owner_audit.cc
    transport/large_io_test.cc
    transport/memory_rpc_test.cc
    transport/photon_admission_test.cc
    transport/photon_chain_test.cc)
  target_compile_definitions(kytestore_ut PRIVATE KYTE_HAS_PHOTON=1
    KYTE_TEST_CLIENT="$<TARGET_FILE:kytestore_client>")
  if(KYTE_ENABLE_RDMA)
    target_sources(kytestore_ut PRIVATE transport/direct_payload_test.cc transport/rdma_sdk_params_test.cc)
    add_library(kyte_test_verbs_loopback SHARED transport/verbs_loopback.cc)
    target_include_directories(kyte_test_verbs_loopback PRIVATE "${KYTE_RDMACM_INCLUDE}")
    set_target_properties(kyte_test_verbs_loopback PROPERTIES CXX_VISIBILITY_PRESET default)
    target_compile_options(kyte_test_verbs_loopback PRIVATE -UNDEBUG)
    add_dependencies(kytestore_ut kyte_test_verbs_loopback)
    add_test(NAME chunk_transport_loopback COMMAND "${CMAKE_COMMAND}" -E env
      "LD_PRELOAD=$<TARGET_FILE:kyte_test_verbs_loopback>" "$<TARGET_FILE:kytestore_ut>" --case chunk_transport loopback)
    add_test(NAME chunk_transport_qp_auto COMMAND "${CMAKE_COMMAND}" -E env
      "LD_PRELOAD=$<TARGET_FILE:kyte_test_verbs_loopback>" "$<TARGET_FILE:kytestore_ut>" --case chunk_transport qp-auto)
    add_test(NAME chunk_transport_sdk_probe COMMAND "${CMAKE_COMMAND}" -E env
      "LD_PRELOAD=$<TARGET_FILE:kyte_test_verbs_loopback>" "$<TARGET_FILE:kytestore_ut>" --case chunk_transport sdk-probe)
    add_test(NAME chunk_transport_fragmented COMMAND "${CMAKE_COMMAND}" -E env "KYTE_TEST_VERBS_8K=1"
      "LD_PRELOAD=$<TARGET_FILE:kyte_test_verbs_loopback>" "$<TARGET_FILE:kytestore_ut>" --case chunk_transport loopback)
    add_test(NAME chunk_transport_legacy COMMAND "${CMAKE_COMMAND}" -E env "KYTE_TEST_LEGACY_VERBS=1" "KYTE_TEST_VERBS_8K=1"
      "LD_PRELOAD=$<TARGET_FILE:kyte_test_verbs_loopback>" "$<TARGET_FILE:kytestore_ut>" --case chunk_transport loopback)
    if(KYTE_ENABLE_SPDK AND KYTE_TEST_POSTGRES_INTEGRATION)
      add_test(NAME chunk_transport_spdk_direct COMMAND "${CMAKE_COMMAND}" -E env
        "LD_PRELOAD=$<TARGET_FILE:kyte_test_verbs_loopback>" "$<TARGET_FILE:kytestore_ut>" --case chunk_transport spdk-direct)
      set_tests_properties(chunk_transport_spdk_direct PROPERTIES TIMEOUT 60 LABELS "ut;acceptance")
    endif()
    set_tests_properties(chunk_transport_loopback chunk_transport_fragmented chunk_transport_legacy chunk_transport_qp_auto chunk_transport_sdk_probe
      PROPERTIES TIMEOUT 30 LABELS "ut;core")
  endif()
  set_source_files_properties(transport/photon_chain_test.cc PROPERTIES COMPILE_DEFINITIONS KYTE_AIO_OWNER_AUDIT=1)
  get_filename_component(LIBAIO_LIBRARY_DIR "${LIBAIO_LIBRARY}" DIRECTORY)
  find_path(LIBAIO_INCLUDE_DIR libaio.h HINTS "${LIBAIO_LIBRARY_DIR}/../include" REQUIRED)
  target_include_directories(kytestore_ut PRIVATE "${LIBAIO_INCLUDE_DIR}")
  target_link_options(kytestore_ut PRIVATE -Wl,--wrap=io_setup -Wl,--wrap=io_destroy -Wl,--wrap=io_submit -Wl,--wrap=io_getevents
    -Wl,--wrap=libaio_pread -Wl,--wrap=libaio_pwrite)
  target_link_libraries(kytestore_ut PRIVATE kyte_file_chunk kytestore_client_core kytestore_client)
  target_link_libraries(kytestore_ut PRIVATE kyte_metrics_proto ${SNAPPY_LIBRARY})
  target_include_directories(kytestore_ut PRIVATE ${SNAPPY_INCLUDE_DIR})
endif()
if(TARGET kyte_meta_chunk_control)
  target_sources(kytestore_ut PRIVATE
    metaserver/metaserver_control_disks_test.cc
    metaserver/physical_disk_contract.cc
    metaserver/physical_receipt_fault_test.cc
    sdk/blob_queue_contract.cc
    sdk/blob_publication_test.cc)
  target_link_libraries(kytestore_ut PRIVATE kyte_meta_chunk_control)
endif()
if(KYTE_ENABLE_SPDK)
  target_sources(kytestore_ut PRIVATE
    chunkserver/spdk/dma_request_test.cc
    chunkserver/spdk/io_metrics_test.cc
    chunkserver/spdk/large_io_spdk.cc
    chunkserver/spdk/spdk_chain_test.cc
    chunkserver/spdk/spdk_recovery_test.cc
    chunkserver/spdk/spdk_scale_test.cc
    common/replica_fixture.cc)
  set_property(SOURCE chunkserver/spdk/spdk_recovery_test.cc APPEND PROPERTY INCLUDE_DIRECTORIES "${SPDK_ROOT}/include" "${PROJECT_SOURCE_DIR}/src/chunkserver")
  target_compile_definitions(kytestore_ut PRIVATE KYTE_HAS_SPDK=1 KYTE_TEST_SERVER="$<TARGET_FILE:kytestore_chunkserver>" KYTE_TEST_DEMO="$<TARGET_FILE:kyte_chunk_demo>")
  add_dependencies(kytestore_ut kytestore_chunkserver kyte_chunk_demo chunk_tools cs_bench)
  target_link_libraries(kytestore_ut PRIVATE kyte_spdk)
endif()
add_subdirectory(sdk/installed_consumer)
add_dependencies(kytestore_ut blob_c_consumer blob_cpp_consumer)
if(TARGET kytestore_java)
  add_dependencies(kytestore_ut kytestore_java)
endif()
if(TARGET installed_consumer)
  add_dependencies(kytestore_ut installed_consumer)
endif()
if(KYTE_TEST_BASIC_ONLY)
  set(unit_profile --basic)
endif()
add_test(NAME kytestore_ut COMMAND kytestore_ut --core ${unit_profile})
set_tests_properties(kytestore_ut PROPERTIES TIMEOUT 600 LABELS "ut;core")
add_test(NAME coordinator_lease_probes COMMAND "${Python3_EXECUTABLE}"
  "${PROJECT_SOURCE_DIR}/tests/ut/integration/run_coordinator.py" --test-lease-probes)
set_tests_properties(coordinator_lease_probes PROPERTIES LABELS "ut;core")
add_test(NAME kytestore_acceptance COMMAND kytestore_ut --acceptance ${unit_profile})
set_tests_properties(kytestore_acceptance PROPERTIES TIMEOUT 600 LABELS "ut;acceptance")
add_test(NAME changed_coverage COMMAND "${Python3_EXECUTABLE}" "${PROJECT_SOURCE_DIR}/tests/tools/changed_coverage_test.py")
add_test(NAME append_dispatch_analysis COMMAND "${Python3_EXECUTABLE}" "${PROJECT_SOURCE_DIR}/tests/tools/append_dispatch_test.py")
set_tests_properties(append_dispatch_analysis PROPERTIES LABELS "ut;core")
add_test(NAME runtime_notices COMMAND "${Python3_EXECUTABLE}" "${PROJECT_SOURCE_DIR}/tests/tools/runtime_notices.py")
add_test(NAME metaserver_create_bench COMMAND "${Python3_EXECUTABLE}" "${PROJECT_SOURCE_DIR}/tests/tools/metaserver_create_bench_test.py")
set_tests_properties(changed_coverage runtime_notices metaserver_create_bench PROPERTIES LABELS acceptance)
if(KYTE_ENABLE_FAULT_INJECTION)
  target_sources(kytestore_ut PRIVATE runtime/fault_injection_test.cc)
endif()
if(KYTE_ENABLE_FAULT_INJECTION AND KYTE_ENABLE_PHOTON)
  target_sources(kytestore_ut PRIVATE chunkserver/storage/storage_fault_test.cc)
endif()
if(KYTE_ENABLE_FAULT_INJECTION AND KYTE_ENABLE_SPDK)
  target_sources(kytestore_ut PRIVATE chunkserver/spdk/spdk_fault_test.cc chunkserver/spdk/spdk_mapping_fault_test.cc)
endif()

if(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS)
  target_compile_definitions(kytestore_ut PRIVATE KYTE_HAS_IO_ENGINES=1)
endif()

option(KYTE_TEST_MYSQL_INTEGRATION "Run integration cases against an external test MySQL server" OFF)
option(KYTE_TEST_POSTGRES_INTEGRATION "Run integration cases against a disposable PostgreSQL database" OFF)
if(KYTE_TEST_POSTGRES_INTEGRATION OR KYTE_TEST_MYSQL_INTEGRATION)
  target_sources(kytestore_ut PRIVATE common/sql_transactions.cc)
  if(KYTE_ENABLE_SPDK)
    target_sources(kytestore_ut PRIVATE integration/blob_cluster_test.cc)
    add_dependencies(kytestore_ut kytestore_metaserver)
    target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_METASERVER="$<TARGET_FILE:kytestore_metaserver>")
  endif()
  add_dependencies(kytestore_ut kytestore_coordinator)
  target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_COORDINATOR="$<TARGET_FILE:kytestore_coordinator>")
endif()
set(KYTE_TEST_FDB_SERVER "" CACHE FILEPATH "Private fdbserver executable for native control-plane tests")
if(KYTE_ENABLE_FDB)
  # Keep the mock C symbols out of the process used by native FoundationDB integration tests.
  function(kyte_fdb_mock_test name source library)
    set(target "kyte_${name}_test")
    add_executable(${target} ${source} common/fdb_peer.cc)
    target_include_directories(${target} SYSTEM PRIVATE "${KYTE_FDB_INCLUDE}")
    target_link_libraries(${target} PRIVATE ${library} "${KYTE_FDB_CLIENT}")
    target_compile_options(${target} PRIVATE -UNDEBUG)
    add_dependencies(kytestore_ut ${target})
    add_test(NAME ${name} COMMAND ${target})
    set_tests_properties(${name} PROPERTIES TIMEOUT 15 LABELS "ut;core")
  endfunction()
  kyte_fdb_mock_test(fdb_blob_guard metastore/fdb_blob_guard_test.cc kyte_metaserver)
  kyte_fdb_mock_test(fdb_coordinator coordinator/fdb_registry_test.cc kyte_coordinator)
endif()
if(KYTE_ENABLE_POSTGRES OR (KYTE_ENABLE_FDB AND KYTE_TEST_FDB_SERVER))
  target_sources(kytestore_ut PRIVATE common/metaserver_open_fixture.cc
    "${PROJECT_SOURCE_DIR}/tools/bench_tool/metastore_create_batch.cc")
endif()
if(KYTE_ENABLE_POSTGRES)
  target_sources(kytestore_ut PRIVATE
    metaserver/sql_catalog_store_test.cc
    metaserver/fdb_receipt_test.cc
    ${PROJECT_SOURCE_DIR}/tests/tools/metastore_models_test.cc
    metaserver/sql_task_response_test.cc
    metaserver/sql_transaction_fault_test.cc
    metastore/postgres_commit_fault_test.cc
    metastore/postgres_catalog_contract.cc
    metastore/schema_response_test.cc
    coordinator/inventory_store_test.cc
    coordinator/plugin_topology_sql_test.cc
    coordinator/sql_directory_contract.cc
    coordinator/coordinator_membership_fault_test.cc)
  target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_POSTGRES_DRIVER=1)
endif()
if(KYTE_TEST_FDB_SERVER)
  find_program(KYTE_TEST_FDB_CLI fdbcli HINTS "${KYTE_FDB_ROOT}/bin" "${KYTE_BENCH_FDB_ROOT}/bin" REQUIRED)
  if(KYTE_ENABLE_FDB)
    add_dependencies(kytestore_ut kytestore_coordinator kytestore_metaserver blob_tool admin_tool)
    set(fdb_control_command "${Python3_EXECUTABLE}" "${PROJECT_SOURCE_DIR}/tests/chaos/fdb_control.py"
      "${KYTE_TEST_FDB_SERVER}" "${KYTE_TEST_FDB_CLI}" "$<TARGET_FILE:kytestore_coordinator>"
      "$<TARGET_FILE:kytestore_metaserver>" "$<TARGET_FILE:blob_tool>" --admin "$<TARGET_FILE:admin_tool>")
    add_test(NAME fdb_control_process COMMAND ${fdb_control_command})
    add_test(NAME fdb_quorum_process COMMAND ${fdb_control_command} --members 3)
    set_tests_properties(fdb_control_process fdb_quorum_process PROPERTIES TIMEOUT 180 LABELS "ut;integration;chaos")
  endif()
  if(KYTE_ENABLE_FDB OR TARGET metastore_fdb_bench)
    target_sources(kytestore_ut PRIVATE metaserver/fdb_catalog_test.cc "${PROJECT_SOURCE_DIR}/tools/bench_tool/metastore_fdb.cc")
    target_include_directories(kytestore_ut SYSTEM PRIVATE "${KYTE_FDB_INCLUDE}")
    target_link_libraries(kytestore_ut PRIVATE "${KYTE_FDB_CLIENT}")
    target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_FDB_DRIVER=1)
    if(KYTE_ENABLE_FDB)
      target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_FDB_PROVIDER=1)
    endif()
    add_test(NAME fdb_catalog COMMAND "${Python3_EXECUTABLE}" "${PROJECT_SOURCE_DIR}/tests/ut/integration/fdb_fixture.py"
      "${KYTE_TEST_FDB_SERVER}" "${KYTE_TEST_FDB_CLI}" "$<TARGET_FILE:kytestore_ut>")
    set_tests_properties(fdb_catalog PROPERTIES TIMEOUT 120 LABELS "ut;integration")
  else()
    message(FATAL_ERROR "Native FoundationDB tests require an FDB control-plane or benchmark build")
  endif()
endif()
if(KYTE_TEST_POSTGRES_INTEGRATION)
  if(NOT KYTE_ENABLE_POSTGRES)
    message(FATAL_ERROR "PostgreSQL integration requires KYTE_ENABLE_POSTGRES=ON")
  endif()
  if(TARGET metaserver_postgres_bench)
    add_dependencies(kytestore_ut metaserver_postgres_bench)
    add_test(NAME metastore_benchmark_contract COMMAND "${Python3_EXECUTABLE}"
      "${PROJECT_SOURCE_DIR}/tests/tools/metastore_workload_test.py" "$<TARGET_FILE_DIR:metaserver_postgres_bench>")
    set_tests_properties(metastore_benchmark_contract PROPERTIES LABELS "ut;integration" TIMEOUT 240)
  endif()
  if(KYTE_ENABLE_SPDK)
    if(TARGET mini_cluster_bench)
      add_dependencies(kytestore_ut mini_cluster_bench)
      target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_MINI_CLUSTER_DRIVER="$<TARGET_FILE:mini_cluster_bench>")
    endif()
    add_subdirectory("${PROJECT_SOURCE_DIR}/adminserver" "${PROJECT_BINARY_DIR}/adminserver")
    add_dependencies(kytestore_ut kytestore-admin kyte_admin_ut)
    target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_CLUSTER_ADMIN="$<TARGET_FILE:kytestore-admin>")
    add_dependencies(kytestore_ut blob_tool admin_tool chunk_tools blob_bench coordinator_bench ms_bench)
    target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_BLOB_TOOL="$<TARGET_FILE:blob_tool>"
      KYTE_TEST_ADMIN_TOOL="$<TARGET_FILE:admin_tool>")
    if(TARGET fio_tool_runner)
      add_dependencies(kytestore_ut fio_tool_runner)
      target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_FIO_TOOL="${PROJECT_BINARY_DIR}/blob_fio" KYTE_TEST_CHUNK_FIO="${PROJECT_BINARY_DIR}/chunk_fio")
    endif()
  endif()
  target_sources(kytestore_ut PRIVATE
    metastore/postgres_metastore_test.cc
    metastore/postgres_session_gc_test.cc)
  target_link_libraries(kytestore_ut PRIVATE PostgreSQL::PostgreSQL)
  target_link_options(kytestore_ut PRIVATE -Wl,--wrap=PQgetResult -Wl,--wrap=PQsendQueryParams
    -Wl,--wrap=PQsendPrepare -Wl,--wrap=PQsendQueryPrepared)
  target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_POSTGRES_INTEGRATION=1)
endif()
if(KYTE_TEST_MYSQL_INTEGRATION)
  if(NOT KYTE_ENABLE_MYSQL)
    message(FATAL_ERROR "MySQL integration requires KYTE_ENABLE_MYSQL=ON")
  endif()
  target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_MYSQL_INTEGRATION=1)
  target_sources(kytestore_ut PRIVATE
    metastore/mysql_metastore_test.cc
    metastore/mysql_ms_test.cc)
  target_link_options(kytestore_ut PRIVATE -Wl,--wrap=mysql_query)
endif()

if(KYTE_ENABLE_PHOTON)
  add_executable(kyte_tree_ut core/kytetree/tree_test.cc)
  target_compile_options(kyte_tree_ut PRIVATE -UNDEBUG)
  target_include_directories(kyte_tree_ut PRIVATE "${PROJECT_SOURCE_DIR}/tools/bench_tool/kyte_tree")
  target_link_libraries(kyte_tree_ut PRIVATE KyteStore::tree Threads::Threads)
  add_dependencies(kytestore_ut kyte_tree_ut)
  add_test(NAME kyte_tree_ut COMMAND kyte_tree_ut)
  set_tests_properties(kyte_tree_ut PROPERTIES TIMEOUT 90 LABELS core)
  # Keep the Blob fault script private to this binary. The SDK runtime and tree are real.
  add_executable(kyte_tree_blob_recovery_ut core/kytetree/blob_recovery_test.cc)
  target_compile_options(kyte_tree_blob_recovery_ut PRIVATE -UNDEBUG)
  target_link_libraries(kyte_tree_blob_recovery_ut PRIVATE KyteStore::tree)
  foreach(call change_lease inspect_lease create list_in_namespace unlink open close handle_release
               append_with_timeout sync_meta stat pread_with_timeout multipread_with_timeout)
    target_link_options(kyte_tree_blob_recovery_ut PRIVATE "LINKER:--wrap=kytestore_blob_${call}")
  endforeach()
  add_dependencies(kytestore_ut kyte_tree_blob_recovery_ut)
  add_test(NAME kyte_tree_blob_recovery_ut COMMAND kyte_tree_blob_recovery_ut)
  set_tests_properties(kyte_tree_blob_recovery_ut PROPERTIES TIMEOUT 30 LABELS core)

  if(KYTE_TEST_POSTGRES_INTEGRATION AND KYTE_ENABLE_SPDK)
    add_executable(kyte_tree_blob_ut core/kytetree/blob_test.cc)
    target_compile_options(kyte_tree_blob_ut PRIVATE -UNDEBUG)
    target_link_libraries(kyte_tree_blob_ut PRIVATE KyteStore::tree)
    add_dependencies(kyte_tree_blob_ut kytestore_coordinator kytestore_metaserver kytestore_chunkserver)
    add_dependencies(kytestore_ut kyte_tree_blob_ut)
    add_test(NAME kyte_tree_blob_ut COMMAND "${Python3_EXECUTABLE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/core/kytetree/blob_cluster.py"
      "$<TARGET_FILE:kyte_tree_blob_ut>" "$<TARGET_FILE_DIR:kytestore_chunkserver>")
    set_tests_properties(kyte_tree_blob_ut PROPERTIES TIMEOUT 120 LABELS "ut;integration" RUN_SERIAL TRUE)
  endif()
endif()
