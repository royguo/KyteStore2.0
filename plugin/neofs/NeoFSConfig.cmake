include(CMakeFindDependencyMacro)
find_dependency(KyteStoreClient CONFIG)
find_dependency(Threads)
include("${CMAKE_CURRENT_LIST_DIR}/NeoFSTargets.cmake")
