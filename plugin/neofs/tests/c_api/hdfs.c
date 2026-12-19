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
static neofs_status_t location(void* context, const neofs_hdfs_file_status_t* row, const neofs_block_list_t* blocks) {
  CHECK(!row->directory && row->length == 4 && blocks->count == 1);
  uint64_t at, n;
  OK(neofs_block_at(blocks, 0, &at, &n));
  CHECK(at == 0 && n == 4);
  ++*(int*)context;
  return KYTESTORE_OK;
}
static neofs_status_t item(void* context, const char* path, const neofs_file_info_t* row) {
  CHECK(!strcmp(path, "/c-hdfs/nested/test/moved") && row->size == 4);
  ++*(int*)context;
  return KYTESTORE_OK;
}
static void recovery(neofs_client_t* c, const char* name) {
  uint8_t closed = 7, recovered = 9;
  neofs_writer_lease_info_t info;
  neofs_writer_lease_id_t empty = {0};
  CHECK(neofs_get_writer_lease(c, name, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_recover_lease(c, name, &empty) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_recover_lease(c, name, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_recover_lease(c, name, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_is_file_closed(c, name, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_is_file_closed(c, NULL, &closed) == KYTESTORE_INVALID_ARGUMENT && closed == 7);
  CHECK(neofs_hdfs_recover_lease(c, name, &recovered) == KYTESTORE_NOT_FOUND && recovered == 9);
  neofs_hdfs_output_stream_t* writer = NULL;
  OK(neofs_hdfs_create(c, name, &writer));
  OK(neofs_hdfs_write(writer, (neofs_bytes_t){"abc", 3}));
  OK(neofs_get_writer_lease(c, name, &info));
  CHECK(info.active && info.exclusive && info.remaining_ms);
  OK(neofs_is_file_closed(c, name, &closed));
  CHECK(!closed);
  OK(neofs_recover_lease(c, name, &info.lease_id));
  OK(neofs_recover_lease(c, name, &info.lease_id));
  CHECK(neofs_hdfs_write(writer, (neofs_bytes_t){"bad", 3}) == KYTESTORE_CLOSED);
  CHECK(neofs_hdfs_output_close(writer) == KYTESTORE_CLOSED);
  neofs_hdfs_output_free(writer);
  writer = NULL;
  OK(neofs_hdfs_append(c, name, &writer));
  CHECK(neofs_recover_lease(c, name, &info.lease_id) == KYTESTORE_CONFLICT);
  OK(neofs_hdfs_write(writer, (neofs_bytes_t){"!", 1}));
  OK(neofs_hdfs_recover_lease(c, name, &recovered));
  OK(neofs_hdfs_is_file_closed(c, name, &closed));
  CHECK(recovered == 1 && closed == 1);
  CHECK(neofs_hdfs_output_close(writer) == KYTESTORE_CLOSED);
  neofs_hdfs_output_free(writer);
  char buffer[8];
  size_t n = 0;
  OK(neofs_read_file(c, name, buffer, sizeof(buffer), &n));
  CHECK(n == 4 && !memcmp(buffer, "abc!", 4));
  OK(neofs_unlink(c, name));
}
static uint8_t keep(void* ctx, const char* path) {
  (void)ctx;
  return strstr(path, "/target") != NULL;
}
static void paging(neofs_client_t* c) {
  uint8_t yes;
  OK(neofs_hdfs_has_path_capability(c, "paged", "fs.capability.paths.append", &yes));
  CHECK(yes);
  neofs_hdfs_output_stream_t* w = NULL;
  CHECK(neofs_hdfs_create_non_recursive(c, "paged/test", 0, &w) == KYTESTORE_NOT_FOUND && !w);
  OK(neofs_hdfs_create_if_absent(c, "paged/target", &yes));
  CHECK(yes);
  OK(neofs_hdfs_create_non_recursive(c, "paged/test", 0, &w));
  OK(neofs_hdfs_output_has_capability(w, "hflush", &yes));
  CHECK(yes);
  size_t size;
  OK(neofs_hdfs_write_progress(w, (neofs_bytes_t){"test", 4}, &size));
  CHECK(size == 4);
  OK(neofs_hdfs_output_close(w));
  neofs_hdfs_output_free(w);
  OK(neofs_hdfs_rename_exact(c, "paged/test", "paged/target", 1));
  neofs_hdfs_input_stream_t* in = NULL;
  CHECK(neofs_hdfs_open_with_buffer(c, "paged/target", 0, &in) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_hdfs_open_with_buffer(c, "paged/target", 2, &in));
  char buf[4];
  OK(neofs_hdfs_read(in, buf, sizeof(buf), &size));
  CHECK(size == 4 && !memcmp(buf, "test", 4));
  OK(neofs_hdfs_input_has_capability(in, "in:readvectored", &yes));
  CHECK(yes);
  neofs_hdfs_input_free(in);
  int n = 0;
  const char* names[] = {"paged", "paged/target"};
  OK(neofs_hdfs_list_status_filtered(c, names, 2, keep, count, &n));
  OK(neofs_hdfs_glob_status_filtered(c, "paged/*", keep, count, &n));
  OK(neofs_hdfs_list_located_status_filtered(c, "paged", keep, location, &n));
  OK(neofs_hdfs_list_files_located(c, "paged", 1, location, &n));
  CHECK(n == 5);
  neofs_hdfs_iterator_t* it = NULL;
  neofs_hdfs_file_status_t row;
  neofs_block_list_t blocks;
  CHECK(neofs_hdfs_list_status_iterator(c, "paged", 0, &it) == KYTESTORE_INVALID_ARGUMENT && !it);
  OK(neofs_hdfs_list_status_iterator(c, "paged", 1, &it));
  OK(neofs_hdfs_iterator_next(it, &row, NULL, &yes));
  CHECK(yes && row.length == 4);
  OK(neofs_hdfs_get_file_block_locations_from_status(&row, 0, UINT64_MAX, &blocks));
  CHECK(blocks.count == 1);
  OK(neofs_hdfs_iterator_next(it, &row, NULL, &yes));
  CHECK(!yes);
  neofs_hdfs_iterator_free(it);
  it = NULL;
  OK(neofs_hdfs_list_files_iterator(c, "paged", 1, 1, &it));
  OK(neofs_hdfs_iterator_next(it, &row, &blocks, &yes));
  CHECK(yes && blocks.count == 1);
  neofs_hdfs_iterator_free(it);
  OK(neofs_hdfs_delete(c, "paged", 1));
}
static void operations(neofs_client_t* c) {
  const char* name = "test/file";
  OK(neofs_hdfs_mkdirs(c, "test"));
  recovery(c, "test/recover");
  neofs_hdfs_output_stream_t* output = NULL;
  neofs_hdfs_input_stream_t* input = NULL;
  CHECK(neofs_hdfs_create_with_overwrite(c, name, 2, &output) == KYTESTORE_INVALID_ARGUMENT && !output);
  CHECK(neofs_hdfs_append(c, name, &output) == KYTESTORE_NOT_FOUND && !output);
  OK(neofs_hdfs_create_with_overwrite(c, name, 1, &output));
  neofs_hdfs_output_stream_t* other = NULL;
  CHECK(neofs_hdfs_append(c, name, &other) == KYTESTORE_BUSY && !other);
  CHECK(neofs_hdfs_create_with_overwrite(c, name, 1, &other) == KYTESTORE_BUSY && !other);
  CHECK(neofs_hdfs_truncate(c, name, 0) == KYTESTORE_BUSY);
  OK(neofs_hdfs_write(output, (neofs_bytes_t){"old", 3}));
  OK(neofs_hdfs_output_close(output));
  neofs_hdfs_output_free(output);
  output = NULL;
  CHECK(neofs_hdfs_create_with_overwrite(c, name, 0, &output) == KYTESTORE_ALREADY_EXISTS && !output);
  OK(neofs_hdfs_open(c, name, &input));
  neofs_file_t* file = NULL;
  neofs_open_options_t opts = {.access = NEOFS_READ_ONLY | NEOFS_EXCLUSIVE_WRITER};
  CHECK(neofs_open_file(c, name, &opts, &file) == KYTESTORE_INVALID_ARGUMENT && !file);
  opts.access = NEOFS_WRITE_ONLY | NEOFS_EXCLUSIVE_WRITER;
  OK(neofs_open_file(c, name, &opts, &file));
  neofs_file_flags_t flags;
  OK(neofs_get_file_flags(c, file, &flags));
  CHECK(flags.access == opts.access);
  CHECK(neofs_hdfs_append(c, name, &other) == KYTESTORE_BUSY && !other);
  neofs_file_t* normal = NULL;
  CHECK(neofs_open_file(c, name, NULL, &normal) == KYTESTORE_BUSY && !normal);
  OK(neofs_close_file(c, file));
  neofs_file_free(file);
  file = NULL;
  OK(neofs_create_or_replace(c, name, &file));
  OK(neofs_write(c, file, (neofs_bytes_t){"ab", 2}));
  OK(neofs_close_file(c, file));
  neofs_file_free(file);
  file = NULL;
  char buffer[8] = {0};
  OK(neofs_hdfs_read_fully(input, 0, buffer, 3));
  CHECK(!memcmp(buffer, "old", 3));
  OK(neofs_hdfs_input_close(input));
  neofs_hdfs_input_free(input);
  input = NULL;
  OK(neofs_open_append(c, name, &file));
  OK(neofs_write(c, file, (neofs_bytes_t){"c", 1}));
  OK(neofs_close_file(c, file));
  neofs_file_free(file);
  file = NULL;
  OK(neofs_hdfs_append(c, name, &output));
  uint64_t pos = 0;
  OK(neofs_hdfs_output_get_pos(output, &pos));
  CHECK(pos == 3);
  OK(neofs_hdfs_write_buffered(output, (neofs_bytes_t){"d", 1}));
  OK(neofs_hdfs_output_get_pos(output, &pos));
  CHECK(pos == 4);
  OK(neofs_hdfs_output_close(output));
  neofs_hdfs_output_free(output);
  uint8_t yes;
  OK(neofs_hdfs_is_file(c, name, &yes));
  CHECK(yes);
  OK(neofs_hdfs_is_directory(c, name, &yes));
  CHECK(!yes);
  OK(neofs_is_directory(c, "test", &yes));
  CHECK(yes);
  OK(neofs_is_file(c, "absent", &yes));
  CHECK(!yes);
  OK(neofs_hdfs_open(c, name, &input));
  OK(neofs_hdfs_available(input, &pos));
  CHECK(pos == 4);
  OK(neofs_hdfs_skip(input, 1, &pos));
  CHECK(pos == 1);
  neofs_read_range_t ranges[] = {{2, 2, buffer}, {0, 2, buffer + 2}};
  OK(neofs_hdfs_read_vectored(input, ranges, 2));
  CHECK(!memcmp(buffer, "cdab", 4));
  ranges[1].offset = 5;
  memset(buffer, '!', 4);
  CHECK(neofs_hdfs_read_vectored(input, ranges, 2) == KYTESTORE_READ_PAST_END && !memcmp(buffer, "!!!!", 4));
  ranges[1].offset = 0;
  ranges[1].buffer = NULL;
  CHECK(neofs_hdfs_read_vectored(input, ranges, 2) == KYTESTORE_INVALID_ARGUMENT);
  ranges[1].buffer = buffer + 2;
  OK(neofs_hdfs_input_get_pos(input, &pos));
  CHECK(pos == 1);
  OK(neofs_hdfs_input_close(input));
  CHECK(neofs_hdfs_skip(input, 1, &pos) == KYTESTORE_CLOSED);
  neofs_hdfs_input_free(input);
  OK(neofs_open_file(c, name, NULL, &file));
  OK(neofs_flush(c, file));
  OK(neofs_read_ranges(c, file, ranges, 2));
  CHECK(!memcmp(buffer, "cdab", 4));
  OK(neofs_skip(c, file, 1, &pos));
  CHECK(pos == 1);
  OK(neofs_available(c, file, &pos));
  CHECK(pos == 3);
  OK(neofs_close_file(c, file));
  neofs_file_free(file);

  neofs_block_list_t blocks;
  OK(neofs_get_file_blocks(c, name, 0, 0, &blocks));
  CHECK(!blocks.count);
  OK(neofs_hdfs_get_file_block_locations(c, name, 3, UINT64_MAX, &blocks));
  CHECK(blocks.count == 1 && blocks.file_size == 4);
  uint64_t off;
  CHECK(neofs_block_at(&blocks, 1, &off, &pos) == KYTESTORE_OUT_OF_RANGE && pos == 3);
  int seen = 0;
  OK(neofs_hdfs_list_located_status(c, "test", location, &seen));
  OK(neofs_hdfs_glob_status(c, "test/f*", count, &seen));
  OK(neofs_hdfs_rename(c, name, "test/moved"));
  OK(neofs_glob_status(c, "test/m*", item, &seen));
  CHECK(seen == 3);
  OK(neofs_move(c, "test/moved", name));
  OK(neofs_hdfs_create_new_file(c, "test/empty"));
  CHECK(neofs_hdfs_create_new_file(c, "test/empty") == KYTESTORE_ALREADY_EXISTS);
  OK(neofs_hdfs_truncate(c, name, 2));
  CHECK(neofs_shrink(c, name, 4) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_shrink(c, name, 0));
  CHECK(neofs_hdfs_delete(c, "test", 2) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_delete(c, "test", 0) == KYTESTORE_BUSY);
  OK(neofs_hdfs_delete(c, "test", 1));
  OK(neofs_hdfs_mkdirs(c, "test/sub"));
  OK(neofs_remove_tree(c, "test"));
  neofs_file_info_t stripe;
  OK(neofs_mkdir(c, "striped-c", 2, &stripe));
  OK(neofs_hdfs_mkdirs(c, "striped-c/path"));
  CHECK(neofs_hdfs_delete(c, "striped-c", 0) == KYTESTORE_BUSY);
  OK(neofs_hdfs_delete(c, "striped-c", 1));
  OK(neofs_mkdir(c, "striped-c", 2, &stripe));
  OK(neofs_hdfs_delete(c, "striped-c", 0));
}
static void job_contracts(neofs_client_t* c, const char* uri) {
  size_t required;
  char path[256], encoded[256];
  CHECK(neofs_hdfs_get_scheme(c, NULL, 0, &required) == KYTESTORE_OUT_OF_RANGE && required == 6);
  CHECK(neofs_hdfs_get_scheme(c, path, 5, &required) == KYTESTORE_OUT_OF_RANGE && required == 6);
  OK(neofs_hdfs_get_scheme(c, path, 6, &required));
  CHECK(!strcmp(path, "neofs"));
  OK(neofs_get_scheme(c, path, sizeof(path), &required));
  CHECK(!strcmp(path, "neofs"));
  OK(neofs_hdfs_get_home_directory(c, path, sizeof(path), &required));
  CHECK(!strncmp(path, uri, strlen(uri)) && !strcmp(path + strlen(uri), "/"));
  CHECK(neofs_hdfs_mkdir(c, "/c-job/sub") == KYTESTORE_NOT_FOUND);
  OK(neofs_hdfs_mkdir(c, "/c-job"));
  OK(neofs_ensure_directory(c, "/c-job"));
  // Escaping can expand a legal raw path past the fixed status field. Reuse
  // the reported size and verify the URI names the same entry without truncation.
  char long_path[NEOFS_PATH_MAX + 1] = "/c-job";
  size_t end = strlen(long_path);
  for (int i = 0; i < 6; ++i) {
    long_path[end++] = '/';
    memset(long_path + end, '%', 240);
    end += 240;
  }
  long_path[end] = 0;
  OK(neofs_hdfs_mkdirs(c, long_path));
  CHECK(neofs_hdfs_make_qualified(c, long_path, NULL, 0, &required) == KYTESTORE_OUT_OF_RANGE);
  CHECK(required > NEOFS_PATH_MAX + 1);
  char* full = malloc(required);
  CHECK(full);
  OK(neofs_hdfs_make_qualified(c, long_path, full, required, &required));
  neofs_hdfs_file_status_t directory;
  OK(neofs_hdfs_get_file_status(c, full, &directory));
  CHECK(directory.directory && !strcmp(long_path, directory.path));
  free(full);
  const char* file = "/c-job/_SUCCESS #";
  neofs_hdfs_output_stream_t* output = NULL;
  OK(neofs_hdfs_create(c, file, &output));
  OK(neofs_hdfs_write(output, (neofs_bytes_t){"old", 3}));
  OK(neofs_hdfs_flush(output));
  OK(neofs_hdfs_output_close(output));
  CHECK(neofs_hdfs_flush(output) == KYTESTORE_CLOSED);
  neofs_hdfs_output_free(output);
  output = NULL;
  OK(neofs_hdfs_resolve_path(c, file, path, sizeof(path), &required));
  CHECK(!strncmp(path, uri, strlen(uri)) && !strcmp(path + strlen(uri), "/c-job/_SUCCESS%20%23"));
  neofs_hdfs_file_status_t row;
  OK(neofs_hdfs_get_file_status(c, path, &row));
  CHECK(!strcmp(row.path, file));
  OK(neofs_hdfs_make_qualified(c, row.path, encoded, sizeof(encoded), &required));
  CHECK(!strcmp(path, encoded));
  neofs_hdfs_input_stream_t* reader = NULL;
  OK(neofs_hdfs_open(c, path, &reader));
  OK(neofs_hdfs_create(c, path, &output));
  OK(neofs_hdfs_output_close(output));
  neofs_hdfs_output_free(output);
  uint64_t bytes;
  OK(neofs_hdfs_get_used(c, "/c-job", &bytes));
  CHECK(bytes == 0);
  OK(neofs_hdfs_get_visible_length(reader, &bytes));
  CHECK(bytes == 3);
  OK(neofs_hdfs_input_close(reader));
  CHECK(neofs_hdfs_get_visible_length(reader, &bytes) == KYTESTORE_CLOSED && bytes == 3);
  neofs_hdfs_input_free(reader);
  uint8_t changed = 7;
  CHECK(neofs_hdfs_delete_with_result(c, "/c-job", 1, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_delete_with_result(c, "/c-job", 2, &changed) == KYTESTORE_INVALID_ARGUMENT && changed == 7);
  CHECK(neofs_hdfs_delete_with_result(c, "/c-job", 0, &changed) == KYTESTORE_BUSY && changed == 7);
  CHECK(neofs_hdfs_rename_with_result(c, file, "/c-job/out", NULL) == KYTESTORE_INVALID_ARGUMENT);
  OK(neofs_hdfs_rename_with_result(c, file, "/c-job/out", &changed));
  CHECK(changed == 1);
  OK(neofs_hdfs_rename_with_result(c, file, "/c-job/out", &changed));
  CHECK(!changed);
  OK(neofs_hdfs_delete_with_result(c, "/c-job", 1, &changed));
  CHECK(changed == 1);
  OK(neofs_hdfs_delete_with_result(c, "/c-job", 1, &changed));
  CHECK(!changed);
  OK(neofs_remove_tree_with_result(c, "/c-job", &changed));
  CHECK(!changed);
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
  CHECK(neofs_hdfs_get_visible_length(NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_get_used(NULL, "/", NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_mkdir(NULL, "/") == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_flush(NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_flush(NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_hflush(NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_hsync(NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_get_content_summary(NULL, NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_list_status(NULL, NULL, NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_read_vectored(NULL, NULL, 1) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_read_ranges(NULL, NULL, NULL, 1) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_list_located_status(NULL, NULL, NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_available(NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_hdfs_skip(NULL, 1, NULL) == KYTESTORE_INVALID_ARGUMENT);
  CHECK(neofs_block_at(NULL, 0, NULL, NULL) == KYTESTORE_INVALID_ARGUMENT);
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
  job_contracts(c, native);
  OK(neofs_hdfs_mkdirs(c, "/c-hdfs/nested"));
  OK(neofs_hdfs_set_working_directory(c, "/c-hdfs"));
  OK(neofs_get_working_directory(c, native, sizeof(native), &required));
  CHECK(strcmp(native, "/c-hdfs") == 0);
  OK(neofs_set_working_directory(c, "nested"));
  OK(neofs_hdfs_get_working_directory(c, text, sizeof(text), &required));
  OK(neofs_get_uri(c, native, sizeof(native), &required));
  CHECK(!strncmp(text, native, strlen(native)) && !strcmp(text + strlen(native), "/c-hdfs/nested"));
  operations(c);
  CHECK(neofs_hdfs_resolve_path(c, "../file", text, sizeof(text), &required) == KYTESTORE_NOT_FOUND);
  paging(c);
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
  CHECK(neofs_hdfs_create_with_overwrite(c, text, 0, &output) == KYTESTORE_ALREADY_EXISTS && !output);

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
