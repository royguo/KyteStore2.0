# Build CRC in the archive so SDK-only consumers do not need internal server targets.
add_library(kyte_tree STATIC
  tree.cc index/tree.cc page/page.cc page/cache.cc
  storage/format.cc storage/local.cc storage/blob.cc maintenance/checkpoint.cc
  ../../common/crc32c.cc)
add_library(KyteStore::tree ALIAS kyte_tree)
set_target_properties(kyte_tree PROPERTIES POSITION_INDEPENDENT_CODE ON EXPORT_NAME tree)
target_compile_features(kyte_tree PUBLIC cxx_std_20)
target_include_directories(kyte_tree PRIVATE "${PROJECT_SOURCE_DIR}/src" "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(kyte_tree PUBLIC KyteStore::sdk KyteStore::config)
install(TARGETS kyte_tree EXPORT KyteStoreClientTargets ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR} COMPONENT SDK)
