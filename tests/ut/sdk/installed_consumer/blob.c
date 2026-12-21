#include <assert.h>
#include <kytestore/c/blob.h>
#include <kytestore/c/lease.h>
#include <kytestore/c/runtime.h>

_Static_assert(sizeof(kytestore_blob_append_result_t) == 2 * sizeof(uint64_t), "Append returns offset and length");

static void completed(void* count, kytestore_blob_status_t result) {
  (void)result;
  ++*(unsigned*)count;
}

int main(void) {
  kytestore_blob_client_t* client = NULL;
  const kytestore_blob_id_t object = {1, 42};
  char text[KYTESTORE_BLOB_ID_TEXT_SIZE + 1];
  kytestore_blob_id_t parsed;
  assert(kytestore_blob_id_format(object, text).code == KYTESTORE_OK);
  assert(kytestore_blob_id_parse((kytestore_blob_string_view_t){text, sizeof(text) - 1}, &parsed).code == KYTESTORE_OK);
  assert(parsed.high == object.high && parsed.low == object.low);
  assert(kytestore_blob_id_format(object, NULL).code == KYTESTORE_INVALID_ARGUMENT);
  unsigned count = 0;
  kytestore_blob_stat_t stat = {0};
  const kytestore_blob_sdk_options_t sdk_options = {.coordinator_endpoints = {"localhost:1", 11},
                                                    .read_source_timeout_ms = 125,
                                                    .read_source_cooldown_ms = 2000,
                                                    .max_memory_bytes = 64U << 20};
  assert(kytestore_blob_client_init(sdk_options, &client).code == KYTESTORE_OK);
  kytestore_blob_runtime_plan_t plan;
  assert(kytestore_blob_runtime_plan(0, sdk_options.max_memory_bytes, 0, 0, 0, &plan) == KYTESTORE_OK);
  kytestore_blob_runtime_t* runtime = NULL;
  assert(kytestore_blob_runtime_acquire(client, &runtime) == KYTESTORE_OK);
  assert(kytestore_blob_runtime_acquire(client, &runtime) == KYTESTORE_INVALID_ARGUMENT);
  kytestore_blob_runtime_stats_t snapshot;
  assert(kytestore_blob_runtime_stats(runtime, &snapshot) == KYTESTORE_OK);
  assert(snapshot.plan.plugin_task_limit == plan.plugin_task_limit && snapshot.plan.workers_per_disk == 1);
  assert(kytestore_blob_runtime_worker(runtime) == UINT32_MAX && !snapshot.io_threads);
  assert(kytestore_blob_runtime_post(runtime, 0, (kytestore_blob_completion_t){0}) == KYTESTORE_INVALID_ARGUMENT);
  kytestore_blob_runtime_release(runtime);
  kytestore_blob_event_t* event = kytestore_blob_event_create();
  assert(event && kytestore_blob_event_wait(event, 0) == KYTESTORE_DEADLINE_EXCEEDED);
  kytestore_blob_event_signal(event);
  assert(kytestore_blob_event_wait(event, UINT64_MAX) == KYTESTORE_OK);
  kytestore_blob_event_release(event);
  kytestore_namespace_usage_t usage = {11, 33};
  assert(kytestore_blob_namespace_usage(client, 0, NULL).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_namespace_usage(NULL, 1, &usage).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_namespace_usage(client, 0, &usage).code == KYTESTORE_UNAVAILABLE);
  assert(kytestore_blob_estimate_usage(NULL, &usage).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_estimate_usage(&stat, NULL).code == KYTESTORE_INVALID_ARGUMENT);
  assert(usage.logical_bytes == 11 && usage.physical_bytes == 33);
  stat.replica_type = KYTESTORE_REPLICA;
  stat.replica_count = 3;
  stat.used_size_bytes = 19;
  assert(kytestore_blob_estimate_usage(&stat, &usage).code == KYTESTORE_OK);
  assert(usage.logical_bytes == 19 && usage.physical_bytes == 3 * 4096);
  const kytestore_blob_string_view_t name = {"logs/current", 12};
  const uint64_t slot = 0;
  kytestore_blob_id_t head = object;
  assert(kytestore_blob_inspect_lease_heads(NULL, 1, name, &slot, 1, &head).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_inspect_lease_heads(client, 1, name, NULL, 1, &head).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_inspect_lease_heads(client, 1, name, &slot, 1, NULL).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_inspect_lease_heads(client, 1, name, &slot, 1, &head).code == KYTESTORE_UNAVAILABLE);
  assert(head.high == object.high && head.low == object.low);
  kytestore_blob_create_options_t options = {4096, KYTESTORE_REPLICA, name, {0}, 6, 4096, 0};
  kytestore_blob_id_t id = {3, 4};
  assert(kytestore_blob_create(client, options, &id).code == KYTESTORE_UNAVAILABLE);
  options.replica_count = KYTESTORE_BLOB_MAX_GROUP_UNITS + 1;
  assert(kytestore_blob_create(client, options, &id).code == KYTESTORE_INVALID_ARGUMENT && !id.low);
  const kytestore_blob_create_options_t missing_name = {.capacity_bytes = 4096, .replica_type = KYTESTORE_REPLICA};
  assert(kytestore_blob_create(client, missing_name, &id).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_lookup_id(client, name, &id).code == KYTESTORE_UNAVAILABLE);
  assert(id.high == 0 && id.low == 0);
  assert(kytestore_blob_lookup_id(client, (kytestore_blob_string_view_t){NULL, 1}, &id).code ==
         KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_lookup_id(client, name, NULL).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_rename(client, (kytestore_blob_id_t){1, 2}, name, (kytestore_blob_string_view_t){"logs/old", 8})
             .code == KYTESTORE_UNAVAILABLE);
  assert(kytestore_blob_rename_with_mode(client, object, name, (kytestore_blob_string_view_t){"logs/next", 9},
                                         KYTESTORE_BLOB_RENAME_REPLACE_EXISTING)
             .code == KYTESTORE_UNAVAILABLE);
  assert(kytestore_blob_stat(client, (kytestore_blob_id_t){1, 2}, &stat).code == KYTESTORE_UNAVAILABLE);
  assert(!stat.link_count && !stat.first_valid_offset);
  assert(kytestore_blob_hard_link(client, object, name).code == KYTESTORE_UNAVAILABLE);
  assert(kytestore_blob_unlink(client, object, name).code == KYTESTORE_UNAVAILABLE);
  kytestore_blob_unlink_result_t removed = {.unlinked = 1};
  assert(kytestore_blob_unlink_by_prefix(client, 1, name, NULL, NULL).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_unlink_by_prefix(NULL, 1, name, NULL, &removed).code == KYTESTORE_CLOSED);
  assert(!removed.unlinked && !removed.has_more);
  assert(kytestore_blob_unlink_by_prefix(client, 1, name, NULL, &removed).code == KYTESTORE_UNAVAILABLE);
  assert(removed.has_more && !removed.next_after.size);
  kytestore_blob_unlink_options_t cleanup = {.after_name = {NULL, 1}};
  assert(kytestore_blob_unlink_by_prefix(client, 1, name, &cleanup, &removed).code == KYTESTORE_INVALID_ARGUMENT);
  assert(!removed.has_more);
  kytestore_blob_name_entry_t slots[1];
  uint32_t names = 8;
  uint8_t more = 1;
  assert(kytestore_blob_list_names(client, object, (kytestore_blob_string_view_t){0}, 1, slots, &names, &more).code ==
         KYTESTORE_UNAVAILABLE);
  assert(!names && !more);
  more = 1;
  assert(kytestore_blob_list_names(client, object, name, 1, slots, NULL, &more).code == KYTESTORE_INVALID_ARGUMENT &&
         !more);
  uint64_t offset = 7;
  assert(kytestore_blob_ftruncate(client, object, 150, &offset).code == KYTESTORE_UNAVAILABLE && !offset);
  assert(kytestore_blob_ftruncate(client, object, 0, NULL).code == KYTESTORE_INVALID_ARGUMENT);
  offset = 7;
  assert(kytestore_blob_sync_meta(NULL, &offset).code == KYTESTORE_CLOSED && !offset);
  assert(kytestore_blob_sync_meta(NULL, NULL).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_truncate(client, (kytestore_blob_id_t){1, 2}, 0).code == KYTESTORE_UNAVAILABLE);
  kytestore_blob_append_result_t append = {0};
  kytestore_blob_completion_t done = {completed, &count};
  size_t bytes = 1;
  char buffer = 'x';
  assert(kytestore_blob_append(NULL, &buffer, 1, &append, (kytestore_blob_completion_t){0}).code == KYTESTORE_CLOSED);
  assert(append.offset == UINT64_MAX && append.length == 0);
  append = (kytestore_blob_append_result_t){12, 4};
  assert(kytestore_blob_append(NULL, &buffer, 1, &append, done).code == KYTESTORE_CLOSED);
  assert(append.offset == UINT64_MAX && append.length == 0);
  assert(kytestore_blob_pread(NULL, 0, &buffer, 1, &bytes, done).code == KYTESTORE_CLOSED);
  assert(count == 0 && bytes == 0 && buffer == 'x');
  kytestore_blob_read_range_t ranges[] = {{.offset = 7, .buffer = &buffer, .length = 1, .bytes_read = 9}};
  assert(kytestore_blob_multipread(NULL, ranges, 1, done).code == KYTESTORE_CLOSED);
  assert(count == 0 && ranges[0].bytes_read == 9);
  assert(kytestore_blob_close(NULL).code == KYTESTORE_OK);
  assert(kytestore_blob_append_with_timeout(NULL, "x", 1, &append, 37, done).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_pread_with_timeout(NULL, 0, &buffer, 1, &bytes, 37, done).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_multipread_with_timeout(NULL, ranges, 1, 37, done).code == KYTESTORE_CLOSED && !count);
  offset = 7;
  assert(kytestore_blob_sync_meta_async(NULL, &offset, done).code == KYTESTORE_CLOSED && !offset);
  assert(kytestore_blob_sync_meta_async(NULL, NULL, done).code == KYTESTORE_INVALID_ARGUMENT);
  kytestore_blob_completion_t missing = {0};
  offset = 8;
  assert(kytestore_blob_sync_meta_async(NULL, &offset, missing).code == KYTESTORE_INVALID_ARGUMENT && !offset);
  assert(kytestore_blob_close_async(NULL, missing).code == KYTESTORE_INVALID_ARGUMENT && !count);
  assert(kytestore_blob_close_async(NULL, done).code == KYTESTORE_OK && count == 1);
  kytestore_blob_client_release(client);
  client = NULL;
  const kytestore_blob_io_options_t io = {.read_timeout_ms = 47,
                                          .write_timeout_ms = 83,
                                          .connections_per_disk = 2,
                                          .max_ec_append_batch_bytes = 1536u << 10};
  assert(kytestore_blob_client_init_with_io_options(sdk_options, io, &client).code == KYTESTORE_OK);
  kytestore_blob_client_release(client);
  client = NULL;
  assert(kytestore_blob_client_init_with_connection_pool(sdk_options, io, (kytestore_blob_cache_options_t){0},
                                                         KYTESTORE_TRANSPORT_TCP, (kytestore_rdma_params_t){0}, 2, 37,
                                                         &client)
             .code == KYTESTORE_OK);
  kytestore_blob_client_release(client);
  client = NULL;
  const kytestore_transport_protocol_t protocol = KYTESTORE_TRANSPORT_RDMA;
  assert(
      kytestore_blob_client_init_with_transport(sdk_options, io, (kytestore_blob_cache_options_t){0}, protocol, &client)
          .code == KYTESTORE_OK);
  kytestore_blob_client_release(client);
  return 0;
}
