find_package(Java 17 REQUIRED COMPONENTS Development)
# Only the JVM loads the bridge. A headless JDK supplies all required JNI headers.
get_filename_component(javac "${Java_JAVAC_EXECUTABLE}" REALPATH)
get_filename_component(jdk_bin "${javac}" DIRECTORY)
get_filename_component(jdk "${jdk_bin}" DIRECTORY)
if(NOT EXISTS "${jdk}/include/linux/jni_md.h")
  message(FATAL_ERROR "NeoFS Java requires a Linux JDK with JNI headers")
endif()

# The host application provides Hadoop at runtime. Never put Hadoop classes inside the NeoFS JAR.
set(hadoop_cp "$ENV{NEOFS_HADOOP_CLASSPATH}")
if(NOT hadoop_cp)
  include(Hadoop.cmake)
endif()
set(out "${CMAKE_CURRENT_BINARY_DIR}")
set(src "${CMAKE_CURRENT_SOURCE_DIR}/src")
set(jar "${out}/neofs-hadoop.jar")
set(header "${out}/jni/io_kytestore_neofs_Native.h")
file(GLOB_RECURSE java_sources CONFIGURE_DEPENDS "${src}/main/java/*.java")
add_custom_command(OUTPUT "${jar}" "${header}"
  COMMAND "${CMAKE_COMMAND}" -E rm -rf "${out}/classes"
  COMMAND "${CMAKE_COMMAND}" -E make_directory "${out}/classes" "${out}/jni"
  COMMAND "${javac}" --release 17 -encoding UTF-8 -Xlint:all -Werror -cp "${hadoop_cp}"
          -h "${out}/jni" -d "${out}/classes" ${java_sources}
  COMMAND "${Java_JAR_EXECUTABLE}" --create --file "${jar}" -C "${out}/classes" . -C "${src}/main/resources" .
  DEPENDS ${java_sources} "${src}/main/resources/META-INF/services/org.apache.hadoop.fs.FileSystem"
  VERBATIM)
add_library(neofs_java SHARED src/main/native/filesystem.cc src/main/native/stream.cc "${header}")
target_include_directories(neofs_java PRIVATE "${out}/jni" "${jdk}/include" "${jdk}/include/linux")
target_compile_features(neofs_java PRIVATE cxx_std_20)
target_link_libraries(neofs_java PRIVATE neofs_c)
set_target_properties(neofs_java PROPERTIES INSTALL_RPATH "$ORIGIN" CXX_VISIBILITY_PRESET hidden)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  target_compile_options(neofs_java PRIVATE "-stdlib=${stdlib}")
  target_link_options(neofs_java PRIVATE "-stdlib=${stdlib}")
endif()
install(TARGETS neofs_java LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(FILES "${jar}" DESTINATION java)
install(FILES examples/ListNeoFS.java DESTINATION java/examples)
install(PROGRAMS examples/list.sh DESTINATION java/examples)

if(BUILD_TESTING)
  file(GLOB_RECURSE tests CONFIGURE_DEPENDS "${src}/test/java/*.java")
  # The optional adapter's mkdir policy depends only on the Java SDK.
  set(flink_src "${CMAKE_CURRENT_SOURCE_DIR}/../flink/src")
  list(APPEND tests
    "${flink_src}/main/java/io/kytestore/neofs/flink/MkdirRetry.java"
    "${flink_src}/test/java/io/kytestore/neofs/DirectoryErrors.java"
    "${flink_src}/test/java/io/kytestore/neofs/flink/MkdirRetryTest.java")
  add_custom_command(OUTPUT "${out}/test.stamp"
    COMMAND "${CMAKE_COMMAND}" -E rm -rf "${out}/tests"
    COMMAND "${javac}" --release 17 -encoding UTF-8 -Xlint:all -Werror -cp "${jar}:${hadoop_cp}"
            -d "${out}/tests" ${tests}
    COMMAND "${CMAKE_COMMAND}" -E touch "${out}/test.stamp"
    DEPENDS "${jar}" ${tests} VERBATIM)
  add_custom_target(neofs_java_tests ALL DEPENDS "${out}/test.stamp")
  add_dependencies(neofs_java_tests neofs_java)
  configure_file(contract.sh.in contract.sh @ONLY)
  add_test(NAME neofs_java_ut COMMAND bash "${out}/contract.sh" unit)
  add_test(NAME neofs_flink_mkdir_ut COMMAND "${Java_JAVA_EXECUTABLE}" -ea -cp "${out}/tests:${jar}"
    io.kytestore.neofs.flink.MkdirRetryTest)
  set_tests_properties(neofs_java_ut neofs_flink_mkdir_ut PROPERTIES TIMEOUT 40)
endif()
