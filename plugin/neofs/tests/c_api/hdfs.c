// C11 callers use one neofs_client_t across both API families.
#include "neofs/c/hdfs.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "neofs/c/sdk.h"

#define CHECK(x)                                                                     \
  do {                                                                               \
    if (!(x)) {                                                                      \
      fprintf(stderr, "HDFS C line %d %s (%s)\n", __LINE__, #x, neofs_last_error()); \
      abort();                                                                       \
    }                                                                                \
  } while (0)
#define OK(x) CHECK((x) == KYTESTORE_OK)

static neofs_status_t count(void* context, const neofs_hdfs_file_status_t* row) {
  CHECK(strncmp(row->path, "/c-hdfs/", 8) == 0);
  ++*(int*)context;
  return KYTESTORE_OK;
}
static neofs_status_t stop(void* context, const neofs_hdfs_file_status_t* row) {
  CHECK(context == NULL && row != NULL);
  return KYTESTORE_CANCELLED;
}
static void contracts(void) {
  neofs_hdfs_input_stream_t* input = NULL;
  neofs_hdfs_output_stream_t* output = NULL;
  CHECK(neofs_hdfs_open(NULL, "/file", &input) == KYTESTORE_INVALID_ARGUMENT && !input);
  CHECK(neofs_hdfs_create(NULL, "/file", &output) == KYTESTORE_INVALID_ARGUMENT && !output);
  CHECK(neofs_hdfs_input_close(NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_output_close(NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_input_get_pos(NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_output_get_pos(NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_get_file_status(NULL, NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_read_fully(NULL, 0, NULL, 0) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_hflush(NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_hsync(NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_get_content_summary(NULL, NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_list_status(NULL, NULL, NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_last_error()[0]);
  neofs_hdfs_input_free(NULL);
  neofs_hdfs_output_free(NULL);
}

static void mixed(const char* endpoint) {
  neofs_client_t* c = NULL;
  neofs_options_t opts;
  neofs_options_init(&opts);
  opts.coordinator_endpoints = endpoint;
  opts.cpu_cores = 2;
  opts.memory_bytes = 128ull << 20;
  OK(neofs_open(&opts, &c));
  size_t required = 0;
  char text[256], native[256];
  CHECK(neofs_hdfs_get_uri(c, NULL, 0, &required) == KYTESTORE_OUT_OF_RANGE && required > 8);
  OK(neofs_hdfs_get_uri(c, text, sizeof(text), &required));
  OK(neofs_get_uri(c, native, sizeof(native), &required));
  CHECK(strcmp(text, native) == 0);
  OK(neofs_hdfs_mkdirs(c, "/c-hdfs/nested"));
  OK(neofs_hdfs_set_working_directory(c, "/c-hdfs"));
  OK(neofs_get_working_directory(c, native, sizeof(native), &required));
  CHECK(strcmp(native, "/c-hdfs") == 0);
  OK(neofs_set_working_directory(c, "nested"));
  OK(neofs_hdfs_get_working_directory(c, text, sizeof(text), &required));
  CHECK(strcmp(text, "/c-hdfs/nested") == 0);
  OK(neofs_hdfs_resolve_path(c, "../file", text, sizeof(text), &required));
  CHECK(strcmp(text, "/c-hdfs/file") == 0);
  OK(neofs_hdfs_make_qualified(c, "../file", text, sizeof(text), &required));
  CHECK(strstr(text, "://") && strstr(text, "/c-hdfs/file"));
  neofs_hdfs_output_stream_t* output = NULL;
  CHECK(neofs_hdfs_create(c, "unreachable", NULL) == KYTESTORE_INVALID_ARGUMENT);
  uint8_t found = 1;
  OK(neofs_hdfs_exists(c, "unreachable", &found));
  CHECK(!found);
  OK(neofs_hdfs_create(c, text, &output));
  CHECK(neofs_hdfs_create(c, "unreachable", &output) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_write(output, (neofs_bytes_t){NULL, 1}) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_hdfs_write(output, (neofs_bytes_t){"ab\0d", 4}));
  OK(neofs_hdfs_hflush(output));
  uint64_t pos;
  OK(neofs_hdfs_output_get_pos(output, &pos));
  CHECK(pos == 4);
  char bytes[10];
  OK(neofs_read_file(c, text, bytes, sizeof(bytes), &required));
  CHECK(required == 4 && !memcmp(bytes, "ab\0d", 4));
  OK(neofs_hdfs_hsync(output));
  OK(neofs_hdfs_output_close(output));
  OK(neofs_hdfs_output_close(output));
  CHECK(neofs_hdfs_write(output, (neofs_bytes_t){"x", 1}) == KYTESTORE_CLOSED);
  neofs_hdfs_output_free(output);
  output = NULL;
  CHECK(neofs_hdfs_create(c, text, &output) == KYTESTORE_ALREADY_EXISTS && !output);

  uint64_t block;
  uint16_t copies;
  OK(neofs_hdfs_get_default_block_size(c, &block));
  OK(neofs_hdfs_get_default_replication(c, &copies));
  CHECK(block == neofs_get_default_block_size() && copies == neofs_get_default_replication());
  OK(neofs_hdfs_set_times(c, text, 34, -1));
  CHECK(neofs_hdfs_set_times(c, text, 87, 0) == KYTESTORE_UNSUPPORTED);
  neofs_hdfs_file_status_t row;
  OK(neofs_hdfs_get_file_status(c, text, &row));
  CHECK(!strcmp(row.path, "/c-hdfs/file") && !row.directory && row.length == 4 && row.modification_time_ms == 34);
  CHECK(row.access_time_ms == -1 && row.block_size == block && row.replication == copies);
  CHECK(neofs_hdfs_get_file_status(c, "absent", &row) == KYTESTORE_NOT_FOUND && row.length == 4);
  int seen = 0;
  OK(neofs_hdfs_list_status(c, "..", count, &seen));
  CHECK(seen == 2);
  CHECK(neofs_hdfs_list_files(c, "..", 2, count, &seen) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_hdfs_list_files(c, "..", 1, count, &seen));
  CHECK(seen == 3);
  CHECK(neofs_hdfs_list_status(c, "..", stop, NULL) == KYTESTORE_CANCELLED);
  neofs_content_summary_t summary;
  OK(neofs_hdfs_get_content_summary(c, "..", &summary));
  CHECK(summary.file_count == 1 && summary.directory_count == 2 && summary.length == 4);
  neofs_hdfs_fs_status_t status;
  OK(neofs_hdfs_get_status(c, &status));
  CHECK(status.capacity == UINT64_MAX && status.remaining == UINT64_MAX && status.used > 0);

  neofs_hdfs_input_stream_t* input = NULL;
  CHECK(neofs_hdfs_open(c, "absent", &input) == KYTESTORE_NOT_FOUND && !input);
  OK(neofs_hdfs_open(c, text, &input));
  CHECK(neofs_hdfs_read(input, NULL, 1, &required) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_hdfs_read(input, bytes, 1, &required));
  CHECK(required == 1 && bytes[0] == 'a');
  OK(neofs_hdfs_pread(input, 3, bytes, 4, &required));
  CHECK(required == 1 && bytes[0] == 'd');
  CHECK(neofs_hdfs_read_fully(input, 0, bytes, 5) == KYTESTORE_READ_PAST_END && bytes[0] == 'd');
  OK(neofs_hdfs_input_get_pos(input, &pos));
  CHECK(pos == 1);
  OK(neofs_hdfs_seek(input, 2));
  OK(neofs_unlink(c, text));
  OK(neofs_set_working_directory(c, "/"));
  OK(neofs_rmdir(c, "/c-hdfs/nested"));
  OK(neofs_rmdir(c, "/c-hdfs"));
  // The opaque stream retains the same lease and client after unlink
  // and after the user releases the original native wrapper.
  neofs_client_free(c);
  OK(neofs_hdfs_read_fully(input, 0, bytes, 4));
  CHECK(!memcmp(bytes, "ab\0d", 4));
  OK(neofs_hdfs_input_get_pos(input, &pos));
  CHECK(pos == 2);
  OK(neofs_hdfs_input_close(input));
  CHECK(neofs_hdfs_read(input, bytes, 1, &required) == KYTESTORE_CLOSED);
  neofs_hdfs_input_free(input);
}
int main(int argc, char** argv) {
  contracts();
  if (argc == 2) mixed(argv[1]);
  return 0;
}
