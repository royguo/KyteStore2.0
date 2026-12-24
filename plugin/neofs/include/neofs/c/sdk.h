#pragma once
#include "neofs/c/types.h"

#ifdef __cplusplus
extern "C" {
#endif

// Coordinate readers and writers of the same file. A read overlapping a write or
// truncate can fail or return stale or mixed versions, including through a handle.
// Use NUL-terminated paths and component names. All inputs are borrowed
// during the call. Initialize output handles to NULL and release them with
// their matching free functions, including partial batches on failure.
// Stop callers before destroying a client. Do not let exceptions escape a callback.

// Client lifecycle and thread-local diagnostics. Initialize options before setting the required seeds and budgets.
const char* neofs_last_error(void);
neofs_status_t neofs_last_cause(void);
void neofs_options_init(neofs_options_t* options);
neofs_status_t neofs_set_process_limits(uint32_t cores, uint64_t bytes);
neofs_status_t neofs_open(const neofs_options_t* options, neofs_client_t** out);
// Same lifecycle as neofs_open. Zero selects 1/8 of effective SDK memory. A larger
// index must leave 56 MiB for IO and runtime state. Ignored when cache_extents is zero.
neofs_status_t neofs_open_with_extent_cache(const neofs_options_t* options, uint64_t capacity_bytes,
                                            neofs_client_t** out);
// Same capacity semantics as neofs_open_with_extent_cache. The settings pointer
// is borrowed only during open. NULL uses automatic limits for every field.
neofs_status_t neofs_open_with_connections(const neofs_options_t* options, uint64_t capacity_bytes,
                                           const neofs_connection_settings_t* connections, neofs_client_t** out);
// Optional streaming settings, borrowed during open. Use -1 for each automatic default.
typedef struct {
  int32_t read_ahead_bytes;    // Sequential read window. Zero keeps the initial hint.
  int32_t write_buffer_bytes;  // Positive multiple of the native extent block.
  int64_t read_budget_bytes;   // Shared per client. Zero disables read buffering.
  int64_t write_budget_bytes;  // Shared per client. Zero disables write buffering.
} neofs_stream_options_t;
neofs_status_t neofs_open_configured(const neofs_options_t* options, uint64_t capacity_bytes,
                                     const neofs_connection_settings_t* connections,
                                     const neofs_stream_options_t* streams, neofs_client_t** out);
neofs_status_t neofs_get_connection_settings(neofs_client_t* c, neofs_connection_settings_t* out);
void neofs_client_free(neofs_client_t* value);

// Filesystem identity and paths. String sizes include the trailing NUL.
// A NULL buffer with zero capacity returns OUT_OF_RANGE and the required size.
neofs_status_t neofs_get_scheme(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_get_uri(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_get_working_directory(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_resolve_path(neofs_client_t* c, const char* path, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_make_qualified(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                    size_t* required);
neofs_status_t neofs_set_working_directory(neofs_client_t* c, const char* path);
uint64_t neofs_get_default_block_size(void);
uint16_t neofs_get_default_replication(void);
neofs_status_t neofs_get_filesystem_info(neofs_client_t* c, neofs_filesystem_info_t* out);
// Set max_age_ms to zero to bypass the SDK aggregate cache.
neofs_status_t neofs_get_space_usage(neofs_client_t* c, uint32_t max_age_ms, neofs_space_usage_t* out);
// Query shard zero for reachable storage. Both calls reject incomplete reports.
neofs_status_t neofs_stat_fs(neofs_client_t* c, neofs_usage_t* out);
neofs_status_t neofs_fstat_fs(neofs_client_t* c, const neofs_file_t* file, neofs_usage_t* out);
neofs_status_t neofs_get_status(neofs_client_t* c, neofs_filesystem_status_t* out);
// Saturating estimate of logical length times the default replication factor.
uint64_t neofs_summary_replicated_bytes(neofs_content_summary_t summary);
neofs_status_t neofs_get_content_summary(neofs_client_t* c, const char* path, neofs_content_summary_t* out);

// Client and metadata-owner diagnostics.
// Local UTF-8 JSON settings and OpenMetrics counters. Both sizes include the trailing NUL.
neofs_status_t neofs_get_config_json(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_get_metrics_text(neofs_client_t* c, char* buffer, size_t capacity, size_t* required);
neofs_status_t neofs_get_stats(neofs_client_t* c, uint16_t shard, neofs_stats_t* out);
neofs_status_t neofs_get_client_stats(neofs_client_t* c, neofs_client_stats_t* out);
neofs_status_t neofs_get_extent_cache_stats(neofs_client_t* c, neofs_extent_cache_stats_t* out);

// File status, times and directory mutations. SetTimes accepts -1 for unchanged fields.
// Setting an access time returns UNSUPPORTED without changing mtime.
neofs_status_t neofs_stat(neofs_client_t* c, const char* path, neofs_file_info_t* out);
neofs_status_t neofs_stat_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_file_info_t* out);
neofs_status_t neofs_set_times(neofs_client_t* c, const char* path, int64_t mtime_ms, int64_t atime_ms);
neofs_status_t neofs_exists(neofs_client_t* c, const char* path, uint8_t* found);
neofs_status_t neofs_is_file(neofs_client_t* c, const char* path, uint8_t* found);
neofs_status_t neofs_is_directory(neofs_client_t* c, const char* path, uint8_t* found);
neofs_status_t neofs_get_file_blocks(neofs_client_t* c, const char* path, uint64_t start, uint64_t length,
                                     neofs_block_list_t* out);
// Zero-based index in the returned list. Offsets and lengths describe whole logical blocks.
neofs_status_t neofs_block_at(const neofs_block_list_t* blocks, uint64_t index, uint64_t* offset, uint64_t* length);
// Remove local and striped directories, children first. An interrupted walk can leave
// frozen directories. Check that the root is the same inode before resuming by path.
// Only an initially missing target succeeds with removed=0.
neofs_status_t neofs_remove_tree_with_result(neofs_client_t* c, const char* path, uint8_t* removed);
neofs_status_t neofs_remove_tree(neofs_client_t* c, const char* path);
// Move into an existing directory or to an unused name. Never replace a target.
neofs_status_t neofs_move(neofs_client_t* c, const char* source, const char* destination);
neofs_status_t neofs_remove(neofs_client_t* c, const char* path);

// Accept an existing directory. Never create missing parents.
neofs_status_t neofs_ensure_directory(neofs_client_t* c, const char* path);
// NEOFS_AUTO_SHARDS uses the live NM count at creation. 1 selects a local directory. NEOFS_ALL_SHARDS selects every
// shard.
neofs_status_t neofs_mkdir(neofs_client_t* c, const char* path, uint32_t stripes, neofs_file_info_t* out);
neofs_status_t neofs_rmdir(neofs_client_t* c, const char* path);
neofs_status_t neofs_unlink(neofs_client_t* c, const char* path);
neofs_status_t neofs_link(neofs_client_t* c, const char* path, const char* target);
neofs_status_t neofs_rename(neofs_client_t* c, const char* path, const char* target, uint8_t mode);
neofs_status_t neofs_mkdir_at(neofs_client_t* c, neofs_parent_t parent, const char* name, uint32_t stripes,
                              neofs_file_info_t* out);
neofs_status_t neofs_rmdir_at(neofs_client_t* c, neofs_parent_t parent, const char* name);
neofs_status_t neofs_unlink_at(neofs_client_t* c, neofs_parent_t parent, const char* name);
neofs_status_t neofs_link_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_parent_t destination,
                             const char* target);
neofs_status_t neofs_rename_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_parent_t destination,
                               const char* target, uint8_t mode);
neofs_status_t neofs_mkdir_all(neofs_client_t* c, const char* path, uint32_t stripes);
neofs_status_t neofs_mkdtemp(neofs_client_t* c, char* path_template);

// Directory identity, shard placement and streaming cursors. Open a separate stream per concurrent traversal.
uint64_t neofs_directory_hash(const char* name);
neofs_status_t neofs_open_dir(neofs_client_t* c, const char* path, neofs_dir_t** out);
void neofs_dir_free(neofs_dir_t* value);
neofs_status_t neofs_sync_dir(neofs_client_t* c, const neofs_dir_t* dir);
neofs_status_t neofs_get_directory_shards(neofs_client_t* c, neofs_parent_t parent, uint16_t* shards, size_t capacity,
                                          size_t* count);
neofs_status_t neofs_shard_for(neofs_client_t* c, neofs_parent_t parent, const char* name, uint16_t* out);
neofs_status_t neofs_open_stream(neofs_client_t* c, neofs_parent_t parent, uint32_t page_size, neofs_stream_t** out);
neofs_status_t neofs_get_dir_handle(neofs_client_t* c, const neofs_stream_t* stream, neofs_dir_t** out);
neofs_status_t neofs_read_dir(neofs_client_t* c, neofs_stream_t* stream, neofs_file_info_t* out, uint8_t* eof);
neofs_status_t neofs_tell_dir(neofs_client_t* c, const neofs_stream_t* stream, neofs_position_t** out);
void neofs_position_free(neofs_position_t* value);
neofs_status_t neofs_seek_dir(neofs_client_t* c, neofs_stream_t* stream, const neofs_position_t* position);
neofs_status_t neofs_rewind_dir(neofs_client_t* c, neofs_stream_t* stream);
neofs_status_t neofs_close_dir(neofs_client_t* c, neofs_stream_t* stream);
void neofs_stream_free(neofs_stream_t* value);

// Callbacks borrow their arguments for the invocation. A non-OK return stops iteration.
neofs_status_t neofs_glob_status(neofs_client_t* c, const char* pattern, neofs_visitor_t visitor, void* context);
neofs_status_t neofs_list_status(neofs_client_t* c, const char* path, neofs_visitor_t visitor, void* context);
neofs_status_t neofs_list_files(neofs_client_t* c, const char* path, uint8_t recursive, neofs_visitor_t visitor,
                                void* context);

// Start with an empty binary cursor. neofs_listing_next borrows from its page until neofs_listing_free.
neofs_status_t neofs_list_page(neofs_client_t* c, neofs_parent_t parent, neofs_bytes_t cursor, uint32_t limit,
                               neofs_listing_t** out);
neofs_status_t neofs_list_shard(neofs_client_t* c, neofs_parent_t parent, uint16_t shard, neofs_bytes_t cursor,
                                uint32_t limit, neofs_listing_t** out);
size_t neofs_listing_size(const neofs_listing_t* x);
neofs_status_t neofs_listing_get(const neofs_listing_t* x, size_t i, neofs_file_info_t* out);
neofs_bytes_t neofs_listing_next(const neofs_listing_t* x);
void neofs_listing_free(neofs_listing_t* value);

// Whole file IO up to 4096 bytes. OUT_OF_RANGE reports the required read buffer size.
neofs_status_t neofs_create_file(neofs_client_t* c, const char* path, neofs_bytes_t bytes, neofs_file_info_t* out);
neofs_status_t neofs_read_file(neofs_client_t* c, const char* path, void* buffer, size_t capacity, size_t* size);
neofs_status_t neofs_write_file(neofs_client_t* c, const char* path, neofs_bytes_t bytes);
neofs_status_t neofs_create_file_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_bytes_t bytes,
                                    neofs_file_info_t* out);
neofs_status_t neofs_read_file_at(neofs_client_t* c, neofs_parent_t parent, const char* name, void* buffer,
                                  size_t capacity, size_t* size);
neofs_status_t neofs_write_file_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_bytes_t bytes);

// An explicit recovery can fence a live exclusive writer. Reuse the same
// lease_id after an uncertain result. A new writer or inode returns CONFLICT.
neofs_status_t neofs_get_writer_lease(neofs_client_t* c, const char* path, neofs_writer_lease_info_t* out);
neofs_status_t neofs_is_file_closed(neofs_client_t* c, const char* path, uint8_t* closed);
neofs_status_t neofs_recover_lease(neofs_client_t* c, const char* path, const neofs_writer_lease_id_t* expected);

// Open descriptions. A NULL options pointer opens an existing file read/write.
// Close releases the server lease on the last descriptor. Free also the local wrapper.
// Free without close abandons that descriptor to lease expiry.
// Both opens accept NEOFS_EXCLUSIVE_WRITER in writable access. A live
// incompatible lease returns KYTESTORE_BUSY before truncation.
neofs_status_t neofs_open_file(neofs_client_t* c, const char* path, const neofs_open_options_t* options,
                               neofs_file_t** out);
neofs_status_t neofs_open_file_at(neofs_client_t* c, neofs_parent_t parent, const char* name,
                                  const neofs_open_options_t* options, neofs_file_t** out);
// Replace a name with a fresh writable inode, or create it if absent. Foreign victims return UNSUPPORTED.
neofs_status_t neofs_create_or_replace(neofs_client_t* c, const char* path, neofs_file_t** out);
neofs_status_t neofs_open_append(neofs_client_t* c, const char* path, neofs_file_t** out);
neofs_status_t neofs_mkstemp(neofs_client_t* c, char* path_template, neofs_file_t** out);
neofs_status_t neofs_dup(neofs_client_t* c, const neofs_file_t* file, neofs_file_t** out);
neofs_status_t neofs_fstat(neofs_client_t* c, const neofs_file_t* file, neofs_file_info_t* out);
neofs_status_t neofs_get_file_flags(neofs_client_t* c, const neofs_file_t* file, neofs_file_flags_t* out);
neofs_status_t neofs_set_append(neofs_client_t* c, const neofs_file_t* file, uint8_t enable);
neofs_status_t neofs_renew_file(neofs_client_t* c, const neofs_file_t* file);
// Local ordering of sequential writes only. No owner RPC.
neofs_status_t neofs_flush(neofs_client_t* c, const neofs_file_t* file);
neofs_status_t neofs_sync(neofs_client_t* c, const neofs_file_t* file);
neofs_status_t neofs_data_sync(neofs_client_t* c, const neofs_file_t* file);
neofs_status_t neofs_close_file(neofs_client_t* c, const neofs_file_t* file);
void neofs_file_free(neofs_file_t* value);

// Sequential IO shares its cursor with duplicates. Positioned reads leave it unchanged.
// ReadFully reports READ_PAST_END without modifying the destination on a short read.
neofs_status_t neofs_seek(neofs_client_t* c, const neofs_file_t* file, int64_t displacement, uint8_t whence,
                          uint64_t* out);
neofs_status_t neofs_tell(neofs_client_t* c, const neofs_file_t* file, uint64_t* out);
neofs_status_t neofs_available(neofs_client_t* c, const neofs_file_t* file, uint64_t* bytes);
neofs_status_t neofs_skip(neofs_client_t* c, const neofs_file_t* file, int64_t count, uint64_t* skipped);
// Exact non-overlapping reads. 1..4096 ranges up to 16 MiB total. Errors preserve all buffers and the cursor.
neofs_status_t neofs_read_ranges(neofs_client_t* c, const neofs_file_t* file, const neofs_read_range_t* ranges,
                                 size_t count);
neofs_status_t neofs_read(neofs_client_t* c, const neofs_file_t* file, void* buffer, uint32_t length, size_t* size);
neofs_status_t neofs_write(neofs_client_t* c, const neofs_file_t* file, neofs_bytes_t bytes);
neofs_status_t neofs_read_fully(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, void* buffer,
                                size_t length);
neofs_status_t neofs_readv(neofs_client_t* c, const neofs_file_t* file, const struct iovec* slices, size_t count,
                           uint32_t* bytes_read);
neofs_status_t neofs_writev(neofs_client_t* c, const neofs_file_t* file, const struct iovec* slices, size_t count);
neofs_status_t neofs_preadv(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, const struct iovec* slices,
                            size_t count, uint32_t* bytes_read);
neofs_status_t neofs_pwritev(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, const struct iovec* slices,
                             size_t count);
neofs_status_t neofs_copy_file_range(neofs_client_t* c, const neofs_file_t* file, uint64_t from,
                                     const neofs_file_t* target, uint64_t to, uint64_t length, uint64_t* copied);

// Offset IO by handle, absolute or relative path, or directory and name.
// A regular request accepts up to 256 KiB. A successful short read indicates EOF.
neofs_status_t neofs_pread(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, void* buffer, uint32_t length,
                           size_t* size);
neofs_status_t neofs_pwrite(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, neofs_bytes_t bytes);
neofs_status_t neofs_append(neofs_client_t* c, const neofs_file_t* file, neofs_bytes_t bytes, uint64_t* offset);
// Reject extension on the inode owner, including across a concurrent truncate.
neofs_status_t neofs_shrink(neofs_client_t* c, const char* path, uint64_t length);
neofs_status_t neofs_truncate(neofs_client_t* c, const neofs_file_t* file, uint64_t length);
neofs_status_t neofs_pread_path(neofs_client_t* c, const char* path, uint64_t offset, void* buffer, uint32_t length,
                                size_t* size);
neofs_status_t neofs_pwrite_path(neofs_client_t* c, const char* path, uint64_t offset, neofs_bytes_t bytes);
neofs_status_t neofs_append_path(neofs_client_t* c, const char* path, neofs_bytes_t bytes, uint64_t* offset);
neofs_status_t neofs_truncate_path(neofs_client_t* c, const char* path, uint64_t length);
neofs_status_t neofs_pread_at(neofs_client_t* c, neofs_parent_t parent, const char* name, uint64_t offset, void* buffer,
                              uint32_t length, size_t* size);
neofs_status_t neofs_pwrite_at(neofs_client_t* c, neofs_parent_t parent, const char* name, uint64_t offset,
                               neofs_bytes_t bytes);
neofs_status_t neofs_append_at(neofs_client_t* c, neofs_parent_t parent, const char* name, neofs_bytes_t bytes,
                               uint64_t* offset);
neofs_status_t neofs_truncate_at(neofs_client_t* c, neofs_parent_t parent, const char* name, uint64_t length);
neofs_status_t neofs_multi_pwrite(neofs_client_t* c, const neofs_file_t* file, const neofs_write_range_t* ranges,
                                  size_t count);

// Batches preserve input order. Inspect every returned row even if the call failed.
// Free any non-NULL batch. Binary data views remain valid until batch release.
size_t neofs_batch_size(const neofs_batch_t* batch);
neofs_status_t neofs_batch_get(const neofs_batch_t* batch, size_t index, neofs_result_t* out);
void neofs_batch_free(neofs_batch_t* value);
neofs_status_t neofs_stat_many(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                               uint8_t order, neofs_batch_t** out);
neofs_status_t neofs_pread_files(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                                 uint8_t order, neofs_batch_t** out);
neofs_status_t neofs_pread_files_async(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                                       uint8_t order, neofs_future_t** out);
neofs_status_t neofs_multi_pread(neofs_client_t* c, neofs_parent_t parent, const neofs_range_t* ranges, size_t count,
                                 neofs_batch_t** out);
neofs_status_t neofs_multi_pread_async(neofs_client_t* c, neofs_parent_t parent, const neofs_range_t* ranges,
                                       size_t count, neofs_future_t** out);
neofs_status_t neofs_create_files(neofs_client_t* c, neofs_parent_t parent, const neofs_file_input_t* files,
                                  size_t count, neofs_batch_t** out);
neofs_status_t neofs_write_files(neofs_client_t* c, neofs_parent_t parent, const neofs_file_input_t* files,
                                 size_t count, neofs_batch_t** out);
neofs_status_t neofs_unlink_many(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                                 neofs_batch_t** out);
neofs_status_t neofs_rename_many(neofs_client_t* c, neofs_parent_t parent, neofs_parent_t destination,
                                 const neofs_rename_input_t* moves, size_t count, uint8_t mode, neofs_batch_t** out);

// Synchronous ingest. Readers for distinct files may run concurrently. NULL tuning selects SDK defaults.
neofs_status_t neofs_ingest_paths(neofs_client_t* c, neofs_parent_t parent, const char* const* names, size_t count,
                                  const neofs_ingest_options_t* options, neofs_batch_t** out);
neofs_status_t neofs_ingest_files(neofs_client_t* c, neofs_parent_t parent, const neofs_file_source_t* files,
                                  size_t count, const neofs_ingest_options_t* options, neofs_batch_t** out);

// Inputs are copied at submission. A write future yields one status row with
// empty data. Flush, sync or close the file to require metadata publication.
neofs_status_t neofs_pwrite_async(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, neofs_bytes_t bytes,
                                  neofs_future_t** out);
// Async reads copy inputs before returning. Consume each future at most once.
// A single read returns one row containing its data. Dropping a future does not cancel work.
neofs_status_t neofs_pread_async(neofs_client_t* c, const neofs_file_t* file, uint64_t offset, uint32_t length,
                                 neofs_future_t** out);
neofs_status_t neofs_pread_path_async(neofs_client_t* c, const char* path, uint64_t offset, uint32_t length,
                                      neofs_future_t** out);
neofs_status_t neofs_read_file_async(neofs_client_t* c, const char* path, neofs_future_t** out);
neofs_status_t neofs_pread_at_async(neofs_client_t* c, neofs_parent_t parent, const char* name, uint64_t offset,
                                    uint32_t length, neofs_future_t** out);
neofs_status_t neofs_read_file_at_async(neofs_client_t* c, neofs_parent_t parent, const char* name,
                                        neofs_future_t** out);
neofs_status_t neofs_future_get(neofs_future_t* future, neofs_batch_t** out);
void neofs_future_free(neofs_future_t* value);

#ifdef __cplusplus
}
#endif
