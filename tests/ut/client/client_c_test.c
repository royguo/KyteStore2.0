#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>

#include "kytestore/c/client.h"

static kytestore_error_t error;
static void check(kytestore_status_t code) {
  if (code != KYTESTORE_OK) {
    fprintf(stderr, "%d: %s\n", code, error.message);
    abort();
  }
}
static uint64_t observed_uid(kytestore_client_t* client, uint64_t id) {
  kytestore_chunk_info_t info = {0};
  info.struct_size = sizeof(info);
  info.version = KYTESTORE_CHUNK_INFO_VERSION;
  check(kytestore_chunk_get_info(client, id, &info, &error));
  return info.unique_id;
}
static void too_large(kytestore_status_t code) {
  assert(code == KYTESTORE_REQUEST_TOO_LARGE);
  assert(strstr(error.message, "67108864") != NULL);
}
static void payload_limit(kytestore_client_t* client) {
  const size_t limit = 4u * 1024u * 1024u, hard = KYTESTORE_IO_HARD_LIMIT;
  assert(limit == 4u * 1024u * 1024u);
  unsigned char* data = malloc(hard + 1);
  unsigned char* output = malloc(hard + 1);
  assert(data && output);
  for (size_t i = 0; i <= hard; ++i) data[i] = (unsigned char)(i * 17 % 251);
  check(kytestore_chunk_create(client, 103, &error));
  too_large(kytestore_chunk_append(client, 103, observed_uid(client, 103), 0, data, hard + 1, &error));
  kytestore_append_info_t failed;
  too_large(
      kytestore_chunk_append_with_result(client, 103, observed_uid(client, 103), 0, data, hard + 1, &failed, &error));
  assert(failed.assigned_offset == UINT64_MAX);
  kytestore_chunk_info_t info = {0};
  info.struct_size = sizeof(info);
  info.version = KYTESTORE_CHUNK_INFO_VERSION;
  check(kytestore_chunk_get_info(client, 103, &info, &error));
  assert(info.observed_size == 0);
  check(kytestore_chunk_append(client, 103, observed_uid(client, 103), 0, data, limit, &error));
  uint64_t bytes = 99;
  memset(output, 0x55, hard + 1);
  too_large(kytestore_chunk_read(client, 103, 0, output, hard + 1, &bytes, &error));
  assert(bytes == 0);
  bytes = 99;
  too_large(kytestore_chunk_read_into(client, 103, 0, output, hard + 1, &bytes, &error));
  assert(bytes == 0);
  for (size_t i = 0; i <= hard; ++i) assert(output[i] == 0x55);
  check(kytestore_chunk_read(client, 103, 0, output, limit, &bytes, &error));
  assert(bytes == limit && memcmp(data, output, limit) == 0);
  memset(output, 0, limit);
  check(kytestore_chunk_read_into(client, 103, 0, output, limit, &bytes, &error));
  assert(bytes == limit && memcmp(data, output, limit) == 0);
  check(kytestore_chunk_get_info(client, 103, &info, &error));
  assert(info.observed_size == limit);
  check(kytestore_chunk_delete(client, 103, info.unique_id, &error));
  free(output);
  free(data);
}
int kytestore_test_client_c(int argc, char** argv) {
  assert(argc == 2);
  assert(kytestore_client_abi_version() == KYTESTORE_CLIENT_ABI_VERSION);
  kytestore_client_options_t options;
  kytestore_client_options_init(&options);
  options.port = (uint16_t)strtoul(argv[1], NULL, 10);
  kytestore_client_t* client = NULL;
  check(kytestore_client_open(&options, &client, &error));
  assert(client != NULL);
  // The placement client supplies the physical shard role selected for the Blob.
  uint64_t created_uid = 0;
  check(kytestore_chunk_create_unit(client, 701, 1u << 20, 0, KYTESTORE_EC_AW, 8, &created_uid, &error));
  assert(created_uid && created_uid == observed_uid(client, 701));
  assert(kytestore_chunk_create_unit(client, 701, 1u << 20, 0, KYTESTORE_EC_AW, 8, &created_uid, &error) ==
         KYTESTORE_ALREADY_EXISTS);
  assert(!created_uid);
  check(kytestore_chunk_create_with_profile(client, 702, 1u << 20, 0, KYTESTORE_EC_AW, 10, &error));
  check(kytestore_chunk_create_with_profile(client, 703, 1u << 20, 0, 97, 42, &error));
  enum { page_payload = 4082 };
  unsigned char data[2 * page_payload + 123], output[sizeof(data)];
  for (size_t i = 0; i < sizeof(data); ++i) data[i] = (unsigned char)(i * 17 % 251);
  check(kytestore_chunk_create(client, 101, &error));
  check(kytestore_chunk_append(client, 101, observed_uid(client, 101), 0, data, 2048, &error));
  check(kytestore_chunk_append(client, 101, observed_uid(client, 101), 2048, data + 2048, sizeof(data) - 2048, &error));
  uint64_t bytes = 0;
  check(kytestore_chunk_read(client, 101, 0, output, sizeof(output), &bytes, &error));
  assert(bytes == sizeof(data) && memcmp(data, output, sizeof(data)) == 0);
  struct iovec scatter[] = {{output + 30, 17}, {output + 2, 23}};
  memset(output, 0xff, sizeof(output));
  check(kytestore_chunk_read_unitv(client, 101, observed_uid(client, 101), 13, scatter, 2, &error));
  assert(!memcmp(output + 30, data + 13, 17) && !memcmp(output + 2, data + 30, 23));
  assert(output[25] == 0xff && output[29] == 0xff && output[47] == 0xff);
  assert(kytestore_chunk_read_unitv(client, 101, observed_uid(client, 101) ^ 1, 13, scatter, 2, &error) ==
         KYTESTORE_CONFLICT);
  // Scatter a cross-page interval and the mutable tail. A third interval fails at EOF without
  // consuming any bytes or changing the framing of the next request.
  const uint64_t read_uid = observed_uid(client, 101);
  struct iovec suffix[] = {{output + 50, 11}, {output + 62, 3}};
  kytestore_chunk_read_range_t items[] = {{page_payload - 16, 40, scatter, 2, 0},
                                          {sizeof(data) - 11, 11, suffix, 1, 0},
                                          {sizeof(data), 3, suffix + 1, 1, 0}};
  memset(output, 0xff, sizeof(output));
  check(kytestore_chunk_multi_read(client, 101, read_uid, items, 3, &error));
  assert(!items[0].status && !items[1].status && items[2].status == KYTESTORE_READ_PAST_END);
  assert(!memcmp(output + 30, data + page_payload - 16, 17) && !memcmp(output + 2, data + page_payload + 1, 23));
  assert(!memcmp(output + 50, data + sizeof(data) - 11, 11) && output[62] == 0xff);
  check(kytestore_chunk_multi_read(client, 101, read_uid == 1 ? 2 : 1, items, 3, &error));
  assert(items[0].status == KYTESTORE_CONFLICT && items[1].status == KYTESTORE_CONFLICT &&
         items[2].status == KYTESTORE_CONFLICT);
  assert(kytestore_chunk_multi_read(client, 101, 0, items, 3, &error) == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_chunk_multi_read(client, 101, read_uid, NULL, 2, &error) == KYTESTORE_INVALID_ARGUMENT);
  items[1].offset = items[0].offset + 1;
  assert(kytestore_chunk_multi_read(client, 101, read_uid, items, 2, &error) == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_chunk_read_unitv(client, 101, 0, 13, scatter, 2, &error) == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_chunk_read_unit(client, 101, observed_uid(client, 101) ^ 1, 0, output, 1, &bytes, &error) ==
             KYTESTORE_CONFLICT &&
         !bytes);
  check(kytestore_chunk_create(client, 104, &error));
  assert(kytestore_chunk_append(client, 104, observed_uid(client, 104), 1, data, 1, &error) ==
         KYTESTORE_OFFSET_MISMATCH);
  assert(kytestore_chunk_read(client, 104, 0, output, 1, &bytes, &error) == KYTESTORE_READ_PAST_END);
  kytestore_append_info_t receipt;
  uint64_t expect_offset = 1;
  assert(kytestore_chunk_append_with_result(client, 104, observed_uid(client, 104), expect_offset, data, 1, &receipt,
                                            &error) == KYTESTORE_OFFSET_MISMATCH);
  assert(receipt.server_replied && receipt.unique_id && receipt.chunk_id == 104 && receipt.observed_eof == 0 &&
         receipt.assigned_offset == UINT64_MAX && receipt.expect_offset == 1 && receipt.node_id[0] &&
         strlen(receipt.disk_id) == 32);
  check(kytestore_chunk_mark_readonly(client, 104, receipt.unique_id, receipt.observed_eof, &error));
  assert(kytestore_chunk_append(client, 101, observed_uid(client, 101), sizeof(data), NULL, 1, &error) ==
         KYTESTORE_INVALID_ARGUMENT);
  memset(output, 0x55, sizeof(output));
  bytes = 99;
  assert(kytestore_chunk_read(client, 101, sizeof(data), output, 1, &bytes, &error) == KYTESTORE_READ_PAST_END);
  assert(bytes == 0 && output[0] == 0x55);
  kytestore_chunk_info_t local = {0};
  local.struct_size = sizeof(local);
  local.version = KYTESTORE_CHUNK_INFO_VERSION;
  check(kytestore_chunk_get_info(client, 101, &local, &error));
  assert(kytestore_chunk_trim(client, 101, local.unique_id, page_payload, page_payload, &error) == KYTESTORE_CONFLICT);
  assert(kytestore_chunk_trim(client, 101, local.unique_id, 0, 0, &error) == KYTESTORE_CONFLICT);
  kytestore_seal_info_t sealed;
  check(kytestore_chunk_seal(client, 101, sizeof(data), 1, 12345, local.unique_id, &sealed, &error));
  const uint64_t wrong_uid = local.unique_id == 1 ? 2 : 1;
  assert(kytestore_chunk_trim(client, 101, wrong_uid, 1, 1, &error) == KYTESTORE_CONFLICT);
  assert(kytestore_chunk_trim(client, 101, local.unique_id, UINT64_MAX, 0, &error) == KYTESTORE_OFFSET_OVERFLOW);
  assert(kytestore_chunk_trim(client, 101, local.unique_id, 1, INT64_MAX, &error) == KYTESTORE_LENGTH_OVERFLOW);
  assert(kytestore_chunk_trim(client, 101, local.unique_id, sizeof(data), 1, &error) == KYTESTORE_OUT_OF_RANGE);
  assert(kytestore_chunk_trim(client, 101, local.unique_id, sizeof(data) + 1, 0, &error) == KYTESTORE_OUT_OF_RANGE);
  check(kytestore_chunk_trim(client, 101, local.unique_id, sizeof(data), 0, &error));
  check(kytestore_chunk_trim(client, 101, local.unique_id, page_payload - 1, 2, &error));
  check(kytestore_chunk_read(client, 101, 0, output, sizeof(data), &bytes, &error));
  assert(bytes == sizeof(data) && memcmp(data, output, sizeof(data)) == 0);
  // The first partial page and the final data page must both survive this call.
  check(kytestore_chunk_trim(client, 101, local.unique_id, 1, sizeof(data) - 1, &error));
  check(kytestore_chunk_trim(client, 101, local.unique_id, page_payload, page_payload, &error));
  memset(data + page_payload, 0, page_payload);
  const int trimmed_read = kytestore_chunk_read(client, 101, 0, output, sizeof(output), &bytes, &error);
  assert(trimmed_read == KYTESTORE_OK || trimmed_read == KYTESTORE_CRC_FAILED);
  if (trimmed_read == KYTESTORE_OK)
    assert(bytes == sizeof(data) && memcmp(data, output, sizeof(data)) == 0);
  else
    assert(bytes == 0);
  check(kytestore_chunk_read(client, 101, 0, output, page_payload, &bytes, &error));
  assert(bytes == page_payload && memcmp(data, output, page_payload) == 0);
  check(kytestore_chunk_read(client, 101, 2 * page_payload, output, sizeof(data) - 2 * page_payload, &bytes, &error));
  assert(bytes == sizeof(data) - 2 * page_payload && memcmp(data + 2 * page_payload, output, bytes) == 0);
  assert(kytestore_chunk_append(client, 101, observed_uid(client, 101), sizeof(data), data, 1, &error) ==
         KYTESTORE_CHUNK_SEALED);
  check(kytestore_chunk_create(client, 102, &error));
  check(kytestore_chunk_get_info(client, 102, &local, &error));
  check(kytestore_chunk_delete(client, 102, local.unique_id, &error));
  const kytestore_status_t repeated = kytestore_chunk_delete(client, 102, local.unique_id, &error);
  assert(repeated == KYTESTORE_OK || repeated == KYTESTORE_NOT_FOUND);
  const kytestore_status_t removed = kytestore_chunk_read(client, 102, 0, output, 0, &bytes, &error);
  assert(!bytes && (removed == KYTESTORE_CHUNK_DELETED || removed == KYTESTORE_NOT_FOUND));
  payload_limit(client);
  check(kytestore_client_shutdown(client, &error));
  assert(kytestore_chunk_create(client, 103, &error) == KYTESTORE_CLOSED);
  check(kytestore_client_shutdown(client, &error));
  kytestore_client_close(client);
  kytestore_client_close(NULL);
  puts("PASS pure C consumer: six operations, binary content, sparse read, sealed state, 4 MiB boundary, shutdown");
  return 0;
}
