#pragma once

#include "neofs/c/types.h"

#ifdef __cplusplus
extern "C" {
#endif

// Use the existing neofs_client_t from neofs_open. Native and HDFS calls
// observe one working directory. All failures use neofs_last_error and
// neofs_last_cause from neofs/c/sdk.h.
// Coordinate readers with writers. Even a fully satisfied read may span versions
// when another client is changing the same file.
typedef struct neofs_hdfs_input_stream neofs_hdfs_input_stream_t;
typedef struct neofs_hdfs_output_stream neofs_hdfs_output_stream_t;

typedef struct {
  char path[NEOFS_PATH_MAX + 1];  // Normalized, absolute, NUL-terminated path.
  uint64_t length;                // Logical bytes, zero for directories.
  uint8_t directory;              // One for a directory, zero for a regular file.
  uint64_t block_size;            // Logical input split size in bytes, zero for directories.
  uint16_t replication;           // File copies, zero for directories.
  int64_t modification_time_ms;   // Unix milliseconds, -1 when unavailable.
  int64_t access_time_ms;         // Always -1. Reads do not update metadata.
} neofs_hdfs_file_status_t;

typedef struct {
  uint64_t capacity;   // Soft logical capacity or UINT64_MAX if unbounded.
  uint64_t used;       // Estimated linked inode lengths including holes.
  uint64_t remaining;  // Logical headroom or UINT64_MAX if unbounded.
} neofs_hdfs_fs_status_t;

// Filesystem identity and paths. String sizes include the final NUL.
// Query with NULL and zero capacity for OUT_OF_RANGE and the required size.
// Home, working directory and resolved paths are qualified URIs. Record paths and
// filter inputs stay absolute. Use neofs_hdfs_make_qualified to encode them.
neofs_status_t neofs_hdfs_get_scheme(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_hdfs_get_home_directory(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_hdfs_get_uri(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_hdfs_get_working_directory(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_hdfs_set_working_directory(neofs_client_t* c, const char* path);
neofs_status_t neofs_hdfs_resolve_path(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                       size_t* required);
neofs_status_t neofs_hdfs_make_qualified(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                         size_t* required);
neofs_status_t neofs_hdfs_get_default_block_size(neofs_client_t* c, uint64_t* bytes);
neofs_status_t neofs_hdfs_get_default_replication(neofs_client_t* c, uint16_t* copies);
// Sum logical lengths by name. Pass "/" to walk the entire filesystem.
neofs_status_t neofs_hdfs_get_used(neofs_client_t* c, const char* path, uint64_t* bytes);
neofs_status_t neofs_hdfs_get_status(neofs_client_t* c, neofs_hdfs_fs_status_t* out);

// Attributes, directory creation and enumeration. Passing -1 leaves a timestamp unchanged.
// An explicit access-time update fails before any change to modification time.
neofs_status_t neofs_hdfs_has_path_capability(neofs_client_t* c, const char* path, const char* capability,
                                              uint8_t* supported);
neofs_status_t neofs_hdfs_get_file_status(neofs_client_t* c, const char* path, neofs_hdfs_file_status_t* out);
neofs_status_t neofs_hdfs_exists(neofs_client_t* c, const char* path, uint8_t* found);
neofs_status_t neofs_hdfs_is_file(neofs_client_t* c, const char* path, uint8_t* found);
neofs_status_t neofs_hdfs_is_directory(neofs_client_t* c, const char* path, uint8_t* found);
// Recursive deletion freezes each directory before listing. An error can leave partial progress.
// Retry against the same tree to finish cleanup. The filesystem root cannot be removed.
// An initially missing target succeeds with removed=0. Errors leave the output untouched.
neofs_status_t neofs_hdfs_delete_with_result(neofs_client_t* c, const char* path, uint8_t recursive, uint8_t* removed);
neofs_status_t neofs_hdfs_delete(neofs_client_t* c, const char* path, uint8_t recursive);
// Missing paths and destination conflicts succeed with renamed=0.
neofs_status_t neofs_hdfs_rename_with_result(neofs_client_t* c, const char* source, const char* destination,
                                             uint8_t* renamed);
neofs_status_t neofs_hdfs_rename(neofs_client_t* c, const char* source, const char* destination);
// Exact destination. overwrite must be zero or one.
neofs_status_t neofs_hdfs_rename_exact(neofs_client_t* c, const char* source, const char* destination,
                                       uint8_t overwrite);
neofs_status_t neofs_hdfs_get_file_block_locations_from_status(const neofs_hdfs_file_status_t* file, uint64_t start,
                                                               uint64_t length, neofs_block_list_t* out);
// Logical blocks only. Use neofs_block_at from neofs/c/sdk.h to read one block.
neofs_status_t neofs_hdfs_get_file_block_locations(neofs_client_t* c, const char* path, uint64_t start, uint64_t length,
                                                   neofs_block_list_t* out);
neofs_status_t neofs_hdfs_set_times(neofs_client_t* c, const char* path, int64_t mtime_ms, int64_t atime_ms);
// Existing directories succeed. Missing parents are an error.
neofs_status_t neofs_hdfs_mkdir(neofs_client_t* c, const char* path);
neofs_status_t neofs_hdfs_mkdirs(neofs_client_t* c, const char* path);
neofs_status_t neofs_hdfs_get_content_summary(neofs_client_t* c, const char* path, neofs_content_summary_t* out);
// The row is borrowed only during the callback. A non-OK result stops enumeration.
typedef neofs_status_t (*neofs_hdfs_visitor_t)(void* context, const neofs_hdfs_file_status_t* row);
typedef neofs_status_t (*neofs_hdfs_located_visitor_t)(void* context, const neofs_hdfs_file_status_t* row,
                                                       const neofs_block_list_t* blocks);
neofs_status_t neofs_hdfs_list_located_status(neofs_client_t* c, const char* path, neofs_hdfs_located_visitor_t visit,
                                              void* context);
neofs_status_t neofs_hdfs_glob_status(neofs_client_t* c, const char* pattern, neofs_hdfs_visitor_t visit,
                                      void* context);
// Resolve path groups before publishing any rows. Preserve duplicates and caller order.
neofs_status_t neofs_hdfs_get_file_statuses(neofs_client_t* c, const char* const* paths, size_t count,
                                            neofs_hdfs_visitor_t visit, void* context);
neofs_status_t neofs_hdfs_list_status(neofs_client_t* c, const char* path, neofs_hdfs_visitor_t visit, void* context);
neofs_status_t neofs_hdfs_list_files(neofs_client_t* c, const char* path, uint8_t recursive, neofs_hdfs_visitor_t visit,
                                     void* context);

// Filter receives an absolute path. Return nonzero to include it. NULL includes all paths.
typedef uint8_t (*neofs_hdfs_path_filter_t)(void* context, const char* path);
neofs_status_t neofs_hdfs_list_status_filtered(neofs_client_t* c, const char* const* paths, size_t count,
                                               neofs_hdfs_path_filter_t filter, neofs_hdfs_visitor_t visit,
                                               void* context);
neofs_status_t neofs_hdfs_glob_status_filtered(neofs_client_t* c, const char* pattern, neofs_hdfs_path_filter_t filter,
                                               neofs_hdfs_visitor_t visit, void* context);
neofs_status_t neofs_hdfs_list_located_status_filtered(neofs_client_t* c, const char* path,
                                                       neofs_hdfs_path_filter_t filter,
                                                       neofs_hdfs_located_visitor_t visit, void* context);
neofs_status_t neofs_hdfs_list_files_located(neofs_client_t* c, const char* path, uint8_t recursive,
                                             neofs_hdfs_located_visitor_t visit, void* context);

// Initialize *out to NULL. Iterators retain the client. A successful next
// returns present=0 at EOF. Pass NULL for blocks when only status is needed.
typedef struct neofs_hdfs_iterator neofs_hdfs_iterator_t;
neofs_status_t neofs_hdfs_list_status_iterator(neofs_client_t* c, const char* path, uint32_t page_size,
                                               neofs_hdfs_iterator_t** out);
neofs_status_t neofs_hdfs_list_files_iterator(neofs_client_t* c, const char* path, uint8_t recursive,
                                              uint32_t page_size, neofs_hdfs_iterator_t** out);
neofs_status_t neofs_hdfs_iterator_next(neofs_hdfs_iterator_t* it, neofs_hdfs_file_status_t* row,
                                        neofs_block_list_t* blocks, uint8_t* present);
void neofs_hdfs_iterator_free(neofs_hdfs_iterator_t* it);

// Initialize each stream output to NULL. Open streams retain the native
// client. Serialize use with close and free. Close returns the owner status.
// Free releases the wrapper and makes a best-effort close if still open.
neofs_status_t neofs_hdfs_input_has_capability(neofs_hdfs_input_stream_t* stream, const char* name, uint8_t* supported);
neofs_status_t neofs_hdfs_output_has_capability(neofs_hdfs_output_stream_t* stream, const char* name,
                                                uint8_t* supported);
neofs_status_t neofs_hdfs_open_with_buffer(neofs_client_t* c, const char* path, uint32_t buffer_bytes,
                                           neofs_hdfs_input_stream_t** out);
neofs_status_t neofs_hdfs_open_with_hint(neofs_client_t* c, const char* path, uint32_t initial_bytes,
                                         neofs_hdfs_input_stream_t** out);
neofs_status_t neofs_hdfs_open(neofs_client_t* c, const char* path, neofs_hdfs_input_stream_t** out);
neofs_status_t neofs_hdfs_read(neofs_hdfs_input_stream_t* stream, void* buffer, uint32_t length, size_t* size);
neofs_status_t neofs_hdfs_pread(neofs_hdfs_input_stream_t* stream, uint64_t offset, void* buffer, uint32_t length,
                                size_t* size);
// Read exactly length bytes without moving the cursor. Leave the buffer untouched on error.
neofs_status_t neofs_hdfs_read_fully(neofs_hdfs_input_stream_t* stream, uint64_t offset, void* buffer, size_t length);
// Exact non-overlapping reads. Errors leave all buffers and the sequential position unchanged.
neofs_status_t neofs_hdfs_read_vectored(neofs_hdfs_input_stream_t* stream, const neofs_read_range_t* ranges,
                                        size_t count);
// Current logical length of the open inode, even after rename.
neofs_status_t neofs_hdfs_get_visible_length(neofs_hdfs_input_stream_t* stream, uint64_t* bytes);
neofs_status_t neofs_hdfs_available(neofs_hdfs_input_stream_t* stream, uint64_t* bytes);
neofs_status_t neofs_hdfs_skip(neofs_hdfs_input_stream_t* stream, int64_t count, uint64_t* skipped);
neofs_status_t neofs_hdfs_seek(neofs_hdfs_input_stream_t* stream, int64_t offset);
neofs_status_t neofs_hdfs_input_get_pos(neofs_hdfs_input_stream_t* stream, uint64_t* offset);
neofs_status_t neofs_hdfs_input_close(neofs_hdfs_input_stream_t* stream);
void neofs_hdfs_input_free(neofs_hdfs_input_stream_t* stream);

// Create an empty file exclusively without opening a stream. Truncation cannot extend a file.
neofs_status_t neofs_hdfs_create_new_file(neofs_client_t* c, const char* path);
neofs_status_t neofs_hdfs_truncate(neofs_client_t* c, const char* path, uint64_t length);
// Retry uncertain recovery on the same client and normalized path.
neofs_status_t neofs_hdfs_is_file_closed(neofs_client_t* c, const char* path, uint8_t* closed);
neofs_status_t neofs_hdfs_recover_lease(neofs_client_t* c, const char* path, uint8_t* recovered);
// Output streams hold an exclusive writer lease until close or expiry.
// Conflicting writers return KYTESTORE_BUSY. Readers may open the same inode.
// Create makes missing parents. Explicit non-recursive creation requires an existing parent.
neofs_status_t neofs_hdfs_create_non_recursive(neofs_client_t* c, const char* path, uint8_t overwrite,
                                               neofs_hdfs_output_stream_t** out);
neofs_status_t neofs_hdfs_create_if_absent(neofs_client_t* c, const char* path, uint8_t* created);
// Overwrite by default. Pass zero to neofs_hdfs_create_with_overwrite to reject collisions.
neofs_status_t neofs_hdfs_create(neofs_client_t* c, const char* path, neofs_hdfs_output_stream_t** out);
// Pass one to replace a name with a fresh inode. Existing aliases and open readers keep their old data.
neofs_status_t neofs_hdfs_create_with_overwrite(neofs_client_t* c, const char* path, uint8_t overwrite,
                                                neofs_hdfs_output_stream_t** out);
neofs_status_t neofs_hdfs_append(neofs_client_t* c, const char* path, neofs_hdfs_output_stream_t** out);
// Accepted bytes can remain in memory until a flush, sync or close.
neofs_status_t neofs_hdfs_write_buffered(neofs_hdfs_output_stream_t* stream, neofs_bytes_t data);
neofs_status_t neofs_hdfs_write(neofs_hdfs_output_stream_t* stream, neofs_bytes_t data);
// On error only the returned prefix is confirmed. Never replay an uncertain fragment blindly.
neofs_status_t neofs_hdfs_write_progress(neofs_hdfs_output_stream_t* stream, neofs_bytes_t data, size_t* confirmed);
// Drain pending bytes and metadata. Use hflush or hsync for a remote lease check.
neofs_status_t neofs_hdfs_flush(neofs_hdfs_output_stream_t* stream);
neofs_status_t neofs_hdfs_hflush(neofs_hdfs_output_stream_t* stream);
neofs_status_t neofs_hdfs_hsync(neofs_hdfs_output_stream_t* stream);
neofs_status_t neofs_hdfs_output_get_pos(neofs_hdfs_output_stream_t* stream, uint64_t* offset);
neofs_status_t neofs_hdfs_output_close(neofs_hdfs_output_stream_t* stream);
void neofs_hdfs_output_free(neofs_hdfs_output_stream_t* stream);

#ifdef __cplusplus
}
#endif
