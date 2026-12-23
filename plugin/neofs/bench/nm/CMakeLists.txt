# Use the same admission, service, journal and Blob backend as neofs_metaserver.
# The driver supplies Peer frames and does not listen or publish an NM endpoint.
# Share the optional isolated extent replay with kyte_tree_bench. The
# regular benchmark always uses the same KyteTree adapter as the NM.
set(tree_bench_root "${CMAKE_CURRENT_SOURCE_DIR}/../../../../tools/bench_tool")
add_executable(nm_bench tree_replay.cc "${tree_bench_root}/kyte_tree/workload.cc" main.cc node.cc storage.cc workload.cc report.cc
  ../../src/server/service.cc ../../src/server/wal.cc ../../src/server/transaction.cc
  ../../src/storage/meta_head.cc ../../src/storage/blob.cc ../../src/storage/shard_leases.cc)
target_include_directories(nm_bench PRIVATE "${tree_bench_root}")
target_link_libraries(nm_bench PRIVATE neofs_metadata KyteStore::config KyteStore::tree)
add_test(NAME neofs_nm_bench_contract
  COMMAND python3 "${CMAKE_CURRENT_SOURCE_DIR}/../../tests/nm_bench_contract.py" $<TARGET_FILE:nm_bench>)
set_tests_properties(neofs_nm_bench_contract PROPERTIES TIMEOUT 45)
