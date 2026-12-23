# Plugin tests are opt-in with KiteCache. The core UT binary never links RocksDB or this plugin.
add_executable(kitecache_ut
  ut/main.cc
  ut/resources_test.cc
  ut/follower_test.cc
  ut/monitoring_test.cc
  ut/metrics_endpoint_test.cc
  ut/entry_test.cc
  ut/house_cleaner_test.cc
  ut/bucket_test.cc
  ut/wire_test.cc
  ut/ownership_test.cc
  ut/placement_test.cc
  ut/encoding_test.cc
  ut/recovery_test.cc)
target_link_libraries(kitecache_ut PRIVATE KyteStore::kitecache)
target_link_options(kitecache_ut PRIVATE
    -Wl,--wrap=kytestore_blob_peer_cached_writers -Wl,--wrap=kytestore_blob_peer_stop_heartbeat
    -Wl,--wrap=kytestore_blob_change_lease -Wl,--wrap=kytestore_blob_batch_renew_leases)
target_include_directories(kitecache_ut PRIVATE ../src ../third_party/rocksdb/include)
target_compile_definitions(kitecache_ut PRIVATE ROCKSDB_NAMESPACE=kitecache_engine)
target_compile_features(kitecache_ut PRIVATE cxx_std_20)
target_compile_options(kitecache_ut PRIVATE -UNDEBUG -fno-rtti)
set_target_properties(kitecache_ut PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/..")
foreach(suite resources entry follower monitoring metrics_endpoint bucket wire ownership placement encoding recovery house_cleaner)
  add_test(NAME kitecache_${suite} COMMAND kitecache_ut ${suite})
  set_tests_properties(kitecache_${suite} PROPERTIES TIMEOUT 90 LABELS "kitecache;ut")
endforeach()

# The process harness exercises only installed headers and public ABI entry points.
add_executable(kitecache_chaos_client chaos/client.cc chaos/file_faults.cc)
target_link_options(kitecache_chaos_client PRIVATE
    -Wl,--wrap=kytestore_blob_batch_renew_leases
    -Wl,--wrap=kytestore_blob_change_lease -Wl,--wrap=kytestore_blob_change_lease_heads
    -Wl,--wrap=kytestore_blob_unlink_by_prefix
    -Wl,--wrap=kytestore_blob_sync_meta -Wl,--wrap=kytestore_blob_stat
    -Wl,--wrap=kytestore_blob_lookup_id_in_namespace
    -Wl,--wrap=kytestore_blob_open -Wl,--wrap=kytestore_blob_handle_release
    -Wl,--wrap=kytestore_blob_inspect_lease -Wl,--wrap=kytestore_blob_inspect_lease_heads
    -Wl,--wrap=kytestore_blob_append_with_timeout
    -Wl,--wrap=kytestore_blob_pread_with_timeout -Wl,--wrap=kytestore_blob_topology_list
    -Wl,--wrap=kytestore_blob_peer_call_into -Wl,--wrap=kytestore_blob_peer_reply_take)
target_compile_features(kitecache_chaos_client PRIVATE cxx_std_20)
target_link_libraries(kitecache_chaos_client PRIVATE KyteStore::kitecache)
target_compile_options(kitecache_chaos_client PRIVATE -UNDEBUG)
set_target_properties(kitecache_chaos_client PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/..")
