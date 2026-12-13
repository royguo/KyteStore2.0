find_package(Java 17 REQUIRED COMPONENTS Development)
# JNI exports are loaded by the running JVM. Only headers from the compiling JDK are required.
get_filename_component(javac_real "${Java_JAVAC_EXECUTABLE}" REALPATH)
get_filename_component(jdk_bin "${javac_real}" DIRECTORY)
get_filename_component(jdk "${jdk_bin}" DIRECTORY)
if(NOT EXISTS "${jdk}/include/linux/jni_md.h")
  message(FATAL_ERROR "The Java binding requires a Linux JDK with JNI headers (found ${jdk})")
endif()

set(status_header "${PROJECT_SOURCE_DIR}/include/kytestore/c/status.h")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${status_header}")
file(READ "${status_header}" status_text)
string(REGEX MATCHALL "X\\(k[A-Za-z]+, [A-Z0-9_]+, [0-9]+," status_lines "${status_text}")
set(java_status_codes "")
foreach(line IN LISTS status_lines)
  string(REGEX MATCH ", ([A-Z0-9_]+), ([0-9]+)," match "${line}")
  string(APPEND java_status_codes "    public static final int ${CMAKE_MATCH_1} = ${CMAKE_MATCH_2};\n")
endforeach()
set(generated "${CMAKE_CURRENT_BINARY_DIR}/generated")
configure_file(BlobStatus.java.in "${generated}/BlobStatus.java" @ONLY)
set(sources)
foreach(class BlobClient BlobException BlobHandle BlobId BlobName IoRequest LeaseClient Native
              PeerConnection PluginTopology ResourceTopology)
  list(APPEND sources "${CMAKE_CURRENT_SOURCE_DIR}/src/main/java/io/kytestore/${class}.java")
endforeach()
set(jar_file "${CMAKE_CURRENT_BINARY_DIR}/kytestore-blob-${PROJECT_VERSION}.jar")
set(classes "${CMAKE_CURRENT_BINARY_DIR}/classes")
set(pom "${CMAKE_CURRENT_BINARY_DIR}/kytestore-blob-${PROJECT_VERSION}.pom")
configure_file(pom.xml.in "${pom}" @ONLY)
add_custom_command(OUTPUT "${jar_file}" "${generated}/io_kytestore_Native.h"
  COMMAND "${CMAKE_COMMAND}" -E rm -rf "${classes}"
  COMMAND "${CMAKE_COMMAND}" -E make_directory "${classes}"
  COMMAND "${Java_JAVAC_EXECUTABLE}" --release 17 -encoding UTF-8 -Xlint:all -Werror -d "${classes}" -h "${generated}"
          ${sources} "${generated}/BlobStatus.java"
  COMMAND "${Java_JAR_EXECUTABLE}" --create --file "${jar_file}" -C "${classes}" .
  DEPENDS ${sources} "${generated}/BlobStatus.java" VERBATIM)
add_library(kytestore_java SHARED native/client.cc native/io.cc native/lease.cc native/peer.cc
            native/resource_topology.cc native/topology.cc "${generated}/io_kytestore_Native.h")
target_include_directories(kytestore_java PRIVATE "${generated}" "${jdk}/include" "${jdk}/include/linux")
target_link_libraries(kytestore_java PRIVATE KyteStore::sdk Threads::Threads)
set_target_properties(kytestore_java PROPERTIES LIBRARY_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}"
  CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON INSTALL_RPATH "$ORIGIN")
if(TARGET kytestore_bundle_targets)
  add_dependencies(kytestore_bundle_targets kytestore_java)
endif()
install(TARGETS kytestore_java LIBRARY DESTINATION "${CMAKE_INSTALL_LIBDIR}" COMPONENT SDK)
install(FILES "${jar_file}" "${pom}" DESTINATION bindings/java COMPONENT SDK)
install(FILES "${PROJECT_SOURCE_DIR}/docs/guides/java-sdk.md" DESTINATION bindings/java RENAME README.md COMPONENT SDK)
install(FILES examples/BlobExample.java DESTINATION bindings/java/examples COMPONENT SDK)
if(BUILD_TESTING)
  set(java_contract "${Java_JAVA_EXECUTABLE}" -Xcheck:jni "-Djava.library.path=$<TARGET_FILE_DIR:kytestore_java>"
      -cp "${jar_file}" "${PROJECT_SOURCE_DIR}/tests/ut/sdk/JavaBlobContract.java")
  add_test(NAME blob_java_consumer COMMAND ${java_contract})
  set_tests_properties(blob_java_consumer PROPERTIES TIMEOUT 30 LABELS acceptance
                       FAIL_REGULAR_EXPRESSION "WARNING in native method")
  if(KYTE_ENABLE_SPDK AND KYTE_TEST_POSTGRES_INTEGRATION)
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_test(NAME blob_java_cluster COMMAND "${Python3_EXECUTABLE}"
      "${PROJECT_SOURCE_DIR}/tests/ut/integration/run_java_cluster.py" "$<TARGET_FILE_DIR:kytestore_coordinator>"
      ${java_contract})
    set_tests_properties(blob_java_cluster PROPERTIES TIMEOUT 120 LABELS "ut;integration"
                         FAIL_REGULAR_EXPRESSION "WARNING in native method")
  endif()
endif()
