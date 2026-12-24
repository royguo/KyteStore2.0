// Compile as ISO C. The same executable exercises the installed ABI against
// a live cluster when invoked with a Coordinator endpoint.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "neofs/c/sdk.h"

#define CHECK(x)                                                                     \
  do {                                                                               \
    if (!(x)) {                                                                      \
      fprintf(stderr, "C SDK line %d: %s (%s)\n", __LINE__, #x, neofs_last_error()); \
      abort();                                                                       \
    }                                                                                \
  } while (0)
#define OK(x) CHECK((x) == KYTESTORE_OK)

static neofs_status_t fill(void* ctx, uint64_t offset, void* buffer, uint32_t n, uint32_t* written) {
  CHECK(ctx && offset + n <= 300000);
  memset(buffer, *(unsigned char*)ctx, n);
  *written = n;
  return KYTESTORE_OK;
}

static neofs_status_t visit(void* ctx, const char* path, const neofs_file_info_t* entry) {
  CHECK(!entry->directory && strncmp(path, "/c-api/", 7) == 0 && entry->creation_time_ms > 0);
  ++*(unsigned*)ctx;
  return KYTESTORE_OK;
}

static void contract(void) {
  neofs_client_t* c = NULL;
  neofs_options_t options;
  neofs_options_init(&options);
  CHECK(options.namespace_id == 1 && options.auto_renew_files && options.ipv4 == 0x7f000001u);
  CHECK(neofs_open(&options, &c) == KYTESTORE_INVALID_ARGUMENT && !c);
  options.coordinator_endpoints = "127.0.0.1:1";
  CHECK(neofs_open(&options, &c) == KYTESTORE_INVALID_ARGUMENT && !c);
  CHECK(neofs_open(NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(options.cache_extents);
  options.cpu_cores = 1;
  options.memory_bytes = 128ull << 20;
  CHECK(neofs_open_with_extent_cache(&options, UINT64_MAX, &c) == KYTESTORE_INVALID_ARGUMENT && !c);
  CHECK(strstr(neofs_last_error(), "extent_cache_capacity_bytes"));
  neofs_connection_settings_t tuning = {.per_peer = 4, .max_outbound = 3};
  CHECK(neofs_open_with_connections(&options, 0, &tuning, &c) == KYTESTORE_INVALID_ARGUMENT && !c);
  CHECK(strstr(neofs_last_error(), "per_peer"));
  CHECK(neofs_get_connection_settings(NULL, &tuning) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_get_extent_cache_stats(NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_read_fully(NULL, NULL, 0, NULL, 0) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_stat(NULL, "/", NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_future_get(NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_batch_get(NULL, 0, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_last_cause() == KYTESTORE_OK && neofs_last_error()[0]);
  CHECK(neofs_get_default_block_size() == (128u << 20) && neofs_get_default_replication() == 3);
  neofs_file_free(NULL);
  neofs_client_free(NULL);
  neofs_batch_free(NULL);
  neofs_listing_free(NULL);
  neofs_future_free(NULL);
}

static void exercise(const char* endpoint) {
  neofs_options_t options;
  neofs_options_init(&options);
  options.coordinator_endpoints = endpoint;
  options.cpu_cores = 2;
  options.memory_bytes = 128ull << 20;
  neofs_client_t* c = NULL;
  neofs_connection_settings_t tuning = {.per_peer = 9, .max_outbound = 23, .blob_connections_per_disk = 3};
  OK(neofs_open_with_connections(&options, 32ull << 20, &tuning, &c));
  CHECK(neofs_get_connection_settings(c, NULL) == KYTESTORE_INVALID_ARGUMENT);
  neofs_connection_settings_t actual;
  OK(neofs_get_connection_settings(c, &actual));
  CHECK(actual.per_peer == 9 && actual.max_outbound == 23 && actual.blob_connections_per_disk == 3);
  CHECK(actual.peer_workers == 1 && actual.max_inbound >= actual.peer_workers && actual.blob_io_threads > 0);
  neofs_extent_cache_stats_t cache;
  CHECK(neofs_get_extent_cache_stats(c, NULL) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_get_extent_cache_stats(c, &cache));
  CHECK(cache.capacity_bytes == (32ull << 20) && !cache.used_bytes && !cache.hits && !cache.misses);
  neofs_client_stats_t counters;
  OK(neofs_get_client_stats(c, &counters));
  CHECK(counters.settings.memory_bytes == options.memory_bytes);
  neofs_filesystem_info_t fs;
  OK(neofs_get_filesystem_info(c, &fs));
  CHECK(fs.shard_count == 4 && fs.version == 9);
  OK(neofs_mkdir_all(c, "/c-api/d", 1));
  OK(neofs_set_working_directory(c, "/c-api"));
  char path[256];
  size_t n = 0;
  CHECK(neofs_get_uri(c, NULL, 0, &n) == KYTESTORE_OUT_OF_RANGE && n > 8);
  OK(neofs_make_qualified(c, "./d/../file", path, sizeof(path), &n));
  CHECK(!strncmp(path, "neofs://", 8) && strstr(path, "/c-api/file") && strlen(path) + 1 == n);
  neofs_dir_t* dir = NULL;
  OK(neofs_open_dir(c, ".", &dir));
  neofs_parent_t parent = {.handle = dir};
  neofs_file_info_t row;
  neofs_file_t* file = NULL;
  neofs_open_options_t flags = {.create = 1, .exclusive = 1};
  OK(neofs_open_file(c, path, &flags, &file));
  CHECK(neofs_set_times(c, "file", 0, 42) == KYTESTORE_UNSUPPORTED);
  CHECK(neofs_write(c, file, (neofs_bytes_t){NULL, 3}) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_write(c, file, (neofs_bytes_t){"ab\0cd", 5}));
  OK(neofs_set_times(c, "file", 0, -1));
  OK(neofs_fstat(c, file, &row));
  CHECK(row.modification_time_ms == 0 && row.creation_time_ms > 0 && row.access_time_ms == -1);
  CHECK(row.replication == 3 && row.block_size == neofs_get_default_block_size());
  char bytes[6] = "keep";
  CHECK(neofs_read_fully(c, file, 0, bytes, 6) == KYTESTORE_READ_PAST_END && !strcmp(bytes, "keep"));
  OK(neofs_read_fully(c, file, 0, bytes, 5));
  CHECK(!memcmp(bytes, "ab\0cd", 5));
  uint64_t pos = 0;
  OK(neofs_tell(c, file, &pos));
  CHECK(pos == 5);
  neofs_file_t* copy = NULL;
  OK(neofs_dup(c, file, &copy));
  OK(neofs_close_file(c, file));
  CHECK(neofs_fstat(c, file, &row) == KYTESTORE_CLOSED);
  neofs_file_free(file);
  neofs_write_range_t edits[] = {{1, {"z", 1}}, {4, {"!", 1}}};
  OK(neofs_multi_pwrite(c, copy, edits, 2));
  neofs_future_t* future = NULL;
  OK(neofs_pread_async(c, copy, 0, 5, &future));
  neofs_batch_t* batch = NULL;
  OK(neofs_future_get(future, &batch));
  neofs_result_t result;
  CHECK(neofs_batch_size(batch) == 1);
  OK(neofs_batch_get(batch, 0, &result));
  CHECK(result.status == KYTESTORE_OK && result.bytes.size == 5 && !memcmp(result.bytes.data, "az\0c!", 5));
  CHECK(neofs_batch_get(batch, 1, &result) == KYTESTORE_OUT_OF_RANGE);
  neofs_batch_free(batch);
  batch = NULL;
  CHECK(neofs_future_get(future, &batch) == KYTESTORE_CLOSED && !batch);
  neofs_future_free(future);
  char patch[] = "A";
  OK(neofs_pwrite_async(c, copy, 0, (neofs_bytes_t){patch, 1}, &future));
  patch[0] = 'B';
  OK(neofs_close_file(c, copy));
  OK(neofs_future_get(future, &batch));
  CHECK(neofs_batch_size(batch) == 1);
  OK(neofs_batch_get(batch, 0, &result));
  CHECK(result.status == KYTESTORE_OK && !result.bytes.size);
  neofs_batch_free(batch);
  batch = NULL;
  CHECK(neofs_future_get(future, &batch) == KYTESTORE_CLOSED && !batch);
  neofs_future_free(future);
  neofs_file_free(copy);
  unsigned char sample = 42;
  neofs_file_source_t src[] = {{"big", 300000, &sample, fill}, {"empty", 0, NULL, NULL}};
  OK(neofs_ingest_files(c, parent, src, 2, NULL, &batch));
  CHECK(neofs_batch_size(batch) == 2);
  OK(neofs_batch_get(batch, 0, &result));
  CHECK(result.status == KYTESTORE_OK && result.entry.size == 300000);
  neofs_batch_free(batch);
  batch = NULL;
  const char* names[] = {"big", "missing", "file"};
  OK(neofs_stat_many(c, parent, names, 3, NEOFS_DIRECTORY_HASH, &batch));
  OK(neofs_batch_get(batch, 1, &result));
  CHECK(result.status == KYTESTORE_NOT_FOUND);
  neofs_batch_free(batch);
  batch = NULL;
  neofs_range_t ranges[] = {{"file", 0, 5}, {"big", 299999, 2}};
  OK(neofs_multi_pread_async(c, parent, ranges, 2, &future));
  OK(neofs_future_get(future, &batch));
  neofs_future_free(future);
  OK(neofs_batch_get(batch, 0, &result));
  CHECK(result.status == KYTESTORE_OK && result.bytes.size == 5 && !memcmp(result.bytes.data, "Az\0c!", 5));
  OK(neofs_batch_get(batch, 1, &result));
  CHECK(result.bytes.size == 1 && *(const unsigned char*)result.bytes.data == sample);
  neofs_batch_free(batch);
  CHECK(neofs_stat_at(c, (neofs_parent_t){"/", dir}, "file", &row) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_stat_at(c, parent, "file", &row));
  neofs_stream_t* stream = NULL;
  neofs_position_t* mark = NULL;
  OK(neofs_open_stream(c, parent, 1, &stream));
  OK(neofs_tell_dir(c, stream, &mark));
  uint8_t eof = 0;
  unsigned count = 0;
  while (!eof) {
    OK(neofs_read_dir(c, stream, &row, &eof));
    if (!eof) ++count;
  }
  CHECK(count == 4);
  OK(neofs_seek_dir(c, stream, mark));
  OK(neofs_read_dir(c, stream, &row, &eof));
  CHECK(!eof);
  neofs_position_free(mark);
  OK(neofs_close_dir(c, stream));
  neofs_stream_free(stream);
  count = 0;
  OK(neofs_list_files(c, ".", 1, visit, &count));
  CHECK(count == 3);
  neofs_content_summary_t summary;
  OK(neofs_get_content_summary(c, ".", &summary));
  CHECK(summary.length == 300005 && summary.file_count == 3 && summary.directory_count == 2);
  neofs_filesystem_status_t status;
  neofs_space_usage_t space;
  OK(neofs_get_space_usage(c, 0, &space));
  CHECK(space.reported_shards == 4 && !space.stale_shards && space.meta_physical_bytes >= space.meta_bytes);
  neofs_usage_t retained;
  OK(neofs_stat_fs(c, &retained));
  CHECK(retained.logical_bytes && retained.physical_bytes >= retained.logical_bytes);
  size_t metrics_bytes = 0;
  char metrics[16384];
  CHECK(neofs_get_config_json(c, NULL, 0, &metrics_bytes) == KYTESTORE_OUT_OF_RANGE && metrics_bytes > 1);
  char* config = malloc(metrics_bytes);
  CHECK(config);
  OK(neofs_get_config_json(c, config, metrics_bytes, &metrics_bytes));
  CHECK(strlen(config) + 1 == metrics_bytes && strstr(config, "blob-max-inflight-rpcs"));
  free(config);
  CHECK(neofs_get_metrics_text(c, NULL, 0, &metrics_bytes) == KYTESTORE_OUT_OF_RANGE);
  CHECK(metrics_bytes > 0 && metrics_bytes < sizeof(metrics));
  OK(neofs_get_metrics_text(c, metrics, sizeof(metrics), &metrics_bytes));
  CHECK(strlen(metrics) + 1 == metrics_bytes && strstr(metrics, "kytestore_neofs_sdk_space_queries_total{"));
  OK(neofs_get_status(c, &status));
  CHECK(status.used.logical_bytes == space.user_bytes);
  CHECK(status.used.logical_bytes && status.capacity_bytes == UINT64_MAX && status.remaining_bytes == UINT64_MAX);
  OK(neofs_unlink(c, "file"));
  OK(neofs_unlink_at(c, parent, "big"));
  OK(neofs_remove(c, "empty"));
  OK(neofs_rmdir(c, "d"));
  neofs_dir_free(dir);
  OK(neofs_set_working_directory(c, "/"));
  OK(neofs_rmdir(c, "c-api"));
  CHECK(neofs_mkdir_all(c, "bad/d", fs.shard_count + 1) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_stat(c, "bad", &row) == KYTESTORE_NOT_FOUND);
  OK(neofs_mkdir_all(c, "/c-striped-parent/d", NEOFS_ALL_SHARDS));
  OK(neofs_stat(c, "/c-striped-parent", &row));
  CHECK(row.striped);
  OK(neofs_stat(c, "/c-striped-parent/d", &row));
  CHECK(row.striped && row.modification_time_ms == NEOFS_TIME_UNAVAILABLE);
  neofs_client_free(c);
}
int main(int argc, char** argv) {
  contract();
  if (argc == 2) exercise(argv[1]);
  return 0;
}
