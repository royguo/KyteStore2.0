add_executable(neofs_training main.cc)
target_link_libraries(neofs_training PRIVATE neofs_sdk KyteStore::config)
target_include_directories(neofs_training PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(neofs_training PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
if(BUILD_TESTING)
  add_executable(neofs_training_ut "${PROJECT_SOURCE_DIR}/tests/bench/training.cc")
  target_include_directories(neofs_training_ut PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}" "${PROJECT_SOURCE_DIR}/tests")
  target_link_libraries(neofs_training_ut PRIVATE neofs_sdk)
  add_test(NAME neofs_training_ut COMMAND neofs_training_ut)
  add_test(NAME neofs_training_metrics COMMAND python3 "${PROJECT_SOURCE_DIR}/tests/training_metrics.py")
  add_test(NAME neofs_training_runner COMMAND python3 "${PROJECT_SOURCE_DIR}/tests/training_runner.py")
  add_test(NAME neofs_training_trace COMMAND python3 "${PROJECT_SOURCE_DIR}/tests/training_trace.py")
  set_tests_properties(neofs_training_metrics neofs_training_runner neofs_training_trace PROPERTIES TIMEOUT 25)
  set(check --check-config --coordinator=127.0.0.1:1 --cpus=2 --memory-mib=256)
  add_test(NAME neofs_training_config COMMAND neofs_training ${check} --engine=all --files=19
           --batch-size=4 --mount-target=/not-mounted --lookup=false --file-bytes=262144)
  add_test(NAME neofs_training_stat_on_open COMMAND neofs_training ${check}
           --engine=sdk --lookup=false --stat-on-open=true)
  add_test(NAME neofs_training_no_mount COMMAND neofs_training ${check} --engine=both)
  add_test(NAME neofs_training_invalid_size COMMAND neofs_training ${check} --file-bytes=262145)
  add_test(NAME neofs_training_idle_worker COMMAND neofs_training ${check} --files=24 --workers=4 --batch-size=8)
  add_test(NAME neofs_training_empty_epoch COMMAND neofs_training ${check} --epochs=0)
  add_test(NAME neofs_training_too_many COMMAND neofs_training ${check} --files=10000001)
  set_tests_properties(neofs_training_empty_epoch neofs_training_too_many
                       neofs_training_no_mount neofs_training_invalid_size neofs_training_idle_worker
                       PROPERTIES WILL_FAIL TRUE)
  add_test(NAME neofs_training_native_budget COMMAND neofs_training ${check} --engine=all
    --mount-target=/not-mounted --workers=32)
  set_tests_properties(neofs_training_native_budget PROPERTIES PASS_REGULAR_EXPRESSION "--workers=32 exceeds SDK max_calls=16")
  add_test(NAME neofs_training_mount_budget COMMAND neofs_training ${check} --engine=fuse
    --mount-target=/not-mounted --workers=32)
  set_tests_properties(neofs_training_mount_budget PROPERTIES FAIL_REGULAR_EXPRESSION "exceeds SDK max_calls")
endif()
