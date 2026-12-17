#pragma once

#include "neofs/c/types.h"

#ifdef __cplusplus
extern "C" {
#endif

// Use the existing neofs_client_t from neofs_open. Native and HDFS calls
// observe one working directory. All failures use neofs_last_error and
// neofs_last_cause from neofs/c/sdk.h.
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
  uint64_t capacity;   // Total backing bytes or UINT64_MAX if unknown.
  uint64_t used;       // Estimated physical bytes including replicas.
  uint64_t remaining;  // Available backing bytes or UINT64_MAX if unknown.
} neofs_hdfs_fs_status_t;

// Filesystem identity and paths. String sizes include the final NUL.
// Query with NULL and zero capacity for OUT_OF_RANGE and the required size.
neofs_status_t neofs_hdfs_get_uri(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_hdfs_get_working_directory(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_hdfs_set_working_directory(neofs_client_t* c, const char* path);
neofs_status_t neofs_hdfs_resolve_path(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                       size_t* required);
neofs_status_t neofs_hdfs_make_qualified(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                         size_t* required);
neofs_status_t neofs_hdfs_get_default_block_size(neofs_client_t* c, uint64_t* bytes);
neofs_status_t neofs_hdfs_get_default_replication(neofs_client_t* c, uint16_t* copies);
neofs_status_t neofs_hdfs_get_status(neofs_client_t* c, neofs_hdfs_fs_status_t* out);

// Attributes, directory creation and enumeration. Passing -1 leaves a timestamp unchanged.
// An explicit access-time update fails before any change to modification time.
neofs_status_t neofs_hdfs_get_file_status(neofs_client_t* c, const char* path, neofs_hdfs_file_status_t* out);
neofs_status_t neofs_hdfs_exists(neofs_client_t* c, const char* path, uint8_t* found);
neofs_status_t neofs_hdfs_is_file(neofs_client_t* c, const char* path, uint8_t* found);
neofs_status_t neofs_hdfs_is_directory(neofs_client_t* c, const char* path, uint8_t* found);
// Recursive deletion can partially succeed. Serialize tree edits. Root and striped directories are permanent.
neofs_status_t neofs_hdfs_delete(neofs_client_t* c, const char* path, uint8_t recursive);
neofs_status_t neofs_hdfs_rename(neofs_client_t* c, const char* source, const char* destination);
// Logical blocks only. Use neofs_block_at from neofs/c/sdk.h to read one block.
neofs_status_t neofs_hdfs_get_file_block_locations(neofs_client_t* c, const char* path, uint64_t start, uint64_t length,
                                                   neofs_block_list_t* out);
neofs_status_t neofs_hdfs_set_times(neofs_client_t* c, const char* path, int64_t mtime_ms, int64_t atime_ms);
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
neofs_status_t neofs_hdfs_list_status(neofs_client_t* c, const char* path, neofs_hdfs_visitor_t visit, void* context);
neofs_status_t neofs_hdfs_list_files(neofs_client_t* c, const char* path, uint8_t recursive, neofs_hdfs_visitor_t visit,
                                     void* context);

// Initialize each stream output to NULL. Open streams retain the native
// client. Serialize use with close and free. Close returns the owner status.
// Free releases the wrapper and makes a best-effort close if still open.
neofs_status_t neofs_hdfs_open(neofs_client_t* c, const char* path, neofs_hdfs_input_stream_t** out);
neofs_status_t neofs_hdfs_read(neofs_hdfs_input_stream_t* stream, void* buffer, uint32_t length, size_t* size);
neofs_status_t neofs_hdfs_pread(neofs_hdfs_input_stream_t* stream, uint64_t offset, void* buffer, uint32_t length,
                                size_t* size);
// Read exactly length bytes without moving the cursor. Leave the buffer untouched on error.
neofs_status_t neofs_hdfs_read_fully(neofs_hdfs_input_stream_t* stream, uint64_t offset, void* buffer, size_t length);
// Exact non-overlapping reads. Errors leave all buffers and the sequential position unchanged.
neofs_status_t neofs_hdfs_read_vectored(neofs_hdfs_input_stream_t* stream, const neofs_read_range_t* ranges,
                                        size_t count);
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
// Create requires a new name and an existing parent.
neofs_status_t neofs_hdfs_create(neofs_client_t* c, const char* path, neofs_hdfs_output_stream_t** out);
// Pass one to replace a name with a fresh inode. Existing aliases and open readers keep their old data.
neofs_status_t neofs_hdfs_create_with_overwrite(neofs_client_t* c, const char* path, uint8_t overwrite,
                                                neofs_hdfs_output_stream_t** out);
neofs_status_t neofs_hdfs_append(neofs_client_t* c, const char* path, neofs_hdfs_output_stream_t** out);
neofs_status_t neofs_hdfs_write(neofs_hdfs_output_stream_t* stream, neofs_bytes_t data);
neofs_status_t neofs_hdfs_hflush(neofs_hdfs_output_stream_t* stream);
neofs_status_t neofs_hdfs_hsync(neofs_hdfs_output_stream_t* stream);
neofs_status_t neofs_hdfs_output_get_pos(neofs_hdfs_output_stream_t* stream, uint64_t* offset);
neofs_status_t neofs_hdfs_output_close(neofs_hdfs_output_stream_t* stream);
void neofs_hdfs_output_free(neofs_hdfs_output_stream_t* stream);

#ifdef __cplusplus
}
#endif
