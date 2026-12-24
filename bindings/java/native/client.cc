#include <array>
#include <cstring>
#include <memory>
#include <new>

#include "bridge.h"

namespace kytestore::jni {
static bool SetBytes(JNIEnv* env, jobjectArray array, jsize index, const char* data, jsize size) {
  auto bytes = NewBytes(env, data, size);
  if (!bytes) return false;
  env->SetObjectArrayElement(array, index, bytes);
  env->DeleteLocalRef(bytes);
  return !env->ExceptionCheck();
}

static void StoreId(JNIEnv* env, jlongArray out, kytestore_blob_status_t status, const kytestore_blob_id_t& id) {
  if (Check(env, status)) {
    const jlong words[] = {static_cast<jlong>(id.high), static_cast<jlong>(id.low)};
    env->SetLongArrayRegion(out, 0, 2, words);
  }
}
}  // namespace kytestore::jni

using namespace kytestore::jni;

JNIEXPORT jstring JNICALL Java_io_kytestore_Native_label(JNIEnv* env, jclass, jint code) {
  return env->NewStringUTF(kytestore_status_label(code));
}
JNIEXPORT jlong JNICALL Java_io_kytestore_Native_fromFile(JNIEnv* env, jclass, jbyteArray source) {
  Bytes bytes(env, source);
  if (!bytes) return 0;
  kytestore_blob_client_t* client = nullptr;
  auto status = kytestore_blob_client_init_from_file(bytes.view(), &client);
  return Check(env, status) ? reinterpret_cast<jlong>(client) : 0;
}
JNIEXPORT jlong JNICALL Java_io_kytestore_Native_connectWithConnectionPool(
    JNIEnv* env, jclass, jbyteArray seeds, jint control, jint source_timeout, jint cooldown, jlong memory, jint threads,
    jint inflight, jint read_timeout, jint write_timeout, jint connections, jint batch, jint transport_protocol,
    jint max_sge, jint direct_depth, jbyteArray cache_dir, jlong cache_bytes, jint block_bytes, jint cache_policy,
    jint cpu_budget, jint idle_timeout_ms) {
  Bytes bytes(env, seeds);
  if (!bytes) return 0;
  kytestore_blob_client_t* client = nullptr;
  kytestore_blob_sdk_options_t options{};
  options.coordinator_endpoints = bytes.view();
  options.request_timeout_ms = control;
  options.read_source_timeout_ms = source_timeout;
  options.read_source_cooldown_ms = cooldown;
  options.max_memory_bytes = memory;
  options.io_threads = threads;
  options.max_inflight_rpcs = inflight;
  kytestore_blob_io_options_t io{};
  io.read_timeout_ms = read_timeout;
  io.write_timeout_ms = write_timeout;
  io.connections_per_disk = connections;
  io.max_ec_append_batch_bytes = batch;
  if ((transport_protocol != KYTESTORE_TRANSPORT_TCP && transport_protocol != KYTESTORE_TRANSPORT_RDMA) ||
      cpu_budget < 0 || idle_timeout_ms < 0 || max_sge < 0 || direct_depth < 0 ||
      cache_policy != KYTESTORE_BLOB_CACHE_LRU) {
    Check(env, {KYTESTORE_INVALID_ARGUMENT, KYTESTORE_OK});
    return 0;
  }
  Bytes directory(env, cache_dir);
  if (!directory) return 0;
  kytestore_blob_cache_options_t cache{directory.view(), static_cast<uint64_t>(cache_bytes),
                                       static_cast<uint32_t>(block_bytes),
                                       static_cast<kytestore_blob_cache_policy_t>(cache_policy)};
  auto status = kytestore_blob_client_init_with_connection_pool(
      options, io, cache, static_cast<kytestore_transport_protocol_t>(transport_protocol),
      {static_cast<uint32_t>(max_sge), static_cast<uint32_t>(direct_depth)}, static_cast<uint32_t>(cpu_budget),
      static_cast<uint32_t>(idle_timeout_ms), &client);
  return Check(env, status) ? reinterpret_cast<jlong>(client) : 0;
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_probeAndSetParams(JNIEnv* env, jclass, jlong peer, jintArray out) {
  kytestore_rdma_qp_info_t qp{};
  if (Check(env, kytestore_blob_probe_and_set_params(Client(peer), &qp))) {
    const jint values[] = {static_cast<jint>(qp.read_sge), static_cast<jint>(qp.write_sge),
                           static_cast<jint>(qp.read_depth), static_cast<jint>(qp.write_depth)};
    env->SetIntArrayRegion(out, 0, 4, values);
  }
}
// JARs built before the pool timeout option retain the original JNI calling conventions.
extern "C" JNIEXPORT jlong JNICALL Java_io_kytestore_Native_connectWithResources(
    JNIEnv* env, jclass type, jbyteArray seeds, jint control, jint source_timeout, jint cooldown, jlong memory,
    jint threads, jint inflight, jint read_timeout, jint write_timeout, jint connections, jint batch, jint protocol,
    jint max_sge, jint depth, jbyteArray directory, jlong bytes, jint block, jint policy, jint cpu_budget) {
  return Java_io_kytestore_Native_connectWithConnectionPool(
      env, type, seeds, control, source_timeout, cooldown, memory, threads, inflight, read_timeout, write_timeout,
      connections, batch, protocol, max_sge, depth, directory, bytes, block, policy, cpu_budget, 0);
}
extern "C" JNIEXPORT jlong JNICALL Java_io_kytestore_Native_connectWithOptions(
    JNIEnv* env, jclass type, jbyteArray seeds, jint control, jint source_timeout, jint cooldown, jlong memory,
    jint threads, jint inflight, jint read_timeout, jint write_timeout, jint connections, jint batch, jint protocol,
    jint max_sge, jint depth, jbyteArray directory, jlong bytes, jint block, jint policy) {
  return Java_io_kytestore_Native_connectWithResources(
      env, type, seeds, control, source_timeout, cooldown, memory, threads, inflight, read_timeout, write_timeout,
      connections, batch, protocol, max_sge, depth, directory, bytes, block, policy, 0);
}
// Preserve the previous JNI signatures. An old JAR supplies no local cache settings.
extern "C" JNIEXPORT jlong JNICALL Java_io_kytestore_Native_connectWithRdmaParams(
    JNIEnv* env, jclass type, jbyteArray seeds, jint control, jint source_timeout, jint cooldown, jlong memory,
    jint threads, jint inflight, jint read_timeout, jint write_timeout, jint connections, jint batch,
    jint transport_protocol, jint max_sge, jint direct_depth) {
  auto empty = env->NewByteArray(0);
  if (!empty) return 0;
  return Java_io_kytestore_Native_connectWithOptions(
      env, type, seeds, control, source_timeout, cooldown, memory, threads, inflight, read_timeout, write_timeout,
      connections, batch, transport_protocol, max_sge, direct_depth, empty, 0, 0, KYTESTORE_BLOB_CACHE_LRU);
}
// Existing JARs call the original JNI entry point with automatic queue sizing.
extern "C" JNIEXPORT jlong JNICALL Java_io_kytestore_Native_connect(JNIEnv* env, jclass type, jbyteArray seeds,
                                                                    jint control, jint source_timeout, jint cooldown,
                                                                    jlong memory, jint threads, jint inflight,
                                                                    jint read_timeout, jint write_timeout,
                                                                    jint connections, jint batch,
                                                                    jint transport_protocol) {
  return Java_io_kytestore_Native_connectWithRdmaParams(env, type, seeds, control, source_timeout, cooldown, memory,
                                                        threads, inflight, read_timeout, write_timeout, connections,
                                                        batch, transport_protocol, 0, 0);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_releaseClient(JNIEnv*, jclass, jlong peer) {
  kytestore_blob_client_release(Client(peer));
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_create(JNIEnv* env, jclass, jlong peer, jbyteArray name, jlong capacity,
                                                       jint type, jint copies, jint data, jint parity, jint stripe,
                                                       jlong expected, jint namespace_id, jlongArray out) {
  Bytes bytes(env, name);
  if (!bytes) return;
  kytestore_blob_create_options_t options{};
  options.blob_name = bytes.view();
  options.capacity_bytes = capacity;
  options.replica_type = type;
  options.replica_count = copies;
  options.ec = {static_cast<uint16_t>(data), static_cast<uint16_t>(parity), static_cast<uint32_t>(stripe)};
  options.expected_blob_size_bytes = expected;
  options.namespace_id = namespace_id;
  kytestore_blob_id_t id{};
  auto status = kytestore_blob_create(Client(peer), options, &id);
  StoreId(env, out, status, id);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_lookup(JNIEnv* env, jclass, jlong peer, jbyteArray name,
                                                       jint namespace_id, jlongArray out) {
  Bytes bytes(env, name);
  if (!bytes) return;
  kytestore_blob_id_t id{};
  auto status = kytestore_blob_lookup_id_in_namespace(Client(peer), namespace_id, bytes.view(), &id);
  StoreId(env, out, status, id);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_link(JNIEnv* env, jclass, jlong peer, jlong high, jlong low,
                                                     jbyteArray name) {
  Bytes bytes(env, name);
  if (bytes) Check(env, kytestore_blob_hard_link(Client(peer), Id(high, low), bytes.view()));
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_unlink(JNIEnv* env, jclass, jlong peer, jlong high, jlong low,
                                                       jbyteArray name) {
  Bytes bytes(env, name);
  if (bytes) Check(env, kytestore_blob_unlink(Client(peer), Id(high, low), bytes.view()));
}
namespace kytestore::jni {
struct PageCheck {
  JNIEnv* env;       // The SDK calls this synchronously on the original Java caller.
  jobject check;     // Borrowed LongSupplier for the duration of the scan.
  jmethodID invoke;  // Returns the two packed status codes for this page.

  static kytestore_blob_status_t Run(void* context) {
    auto& guard = *static_cast<PageCheck*>(context);
    auto result = guard.env->CallLongMethod(guard.check, guard.invoke);
    if (guard.env->ExceptionCheck()) return {KYTESTORE_INTERNAL, 0};
    return UnpackStatus(result);
  }
};
}  // namespace kytestore::jni

JNIEXPORT jboolean JNICALL Java_io_kytestore_Native_checkedUnlinkByPrefix(
    JNIEnv* env, jclass, jlong peer, jint namespace_id, jbyteArray prefix, jint page_size, jint concurrency,
    jint max_pages, jbyteArray after, jlongArray fields, jobjectArray next, jobject guard) {
  Bytes filter(env, prefix);
  if (!filter) return false;
  Bytes cursor(env, after);
  if (!cursor) return false;
  kytestore_blob_unlink_options_t options{};
  options.page_size = page_size;
  options.concurrency = concurrency;
  options.max_pages = max_pages;
  options.after_name = cursor.view();
  PageCheck check{env, guard, nullptr};
  if (guard) {
    auto type = env->GetObjectClass(guard);
    if (!type) return false;
    check.invoke = env->GetMethodID(type, "getAsLong", "()J");
    if (!check.invoke) return false;
    options.check_page = PageCheck::Run;
    options.context = &check;
  }
  kytestore_blob_unlink_result_t result{};
  auto status = kytestore_blob_unlink_by_prefix(Client(peer), namespace_id, filter.view(), &options, &result);
  if (env->ExceptionCheck()) return false;
  // Preserve progress and the resume cursor even if a page fails.
  const jlong values[] = {status.code, status.cause_code, static_cast<jlong>(result.unlinked),
                          static_cast<jlong>(result.missing), static_cast<jlong>(result.failed)};
  env->SetLongArrayRegion(fields, 0, 5, values);
  if (env->ExceptionCheck() || !SetBytes(env, next, 0, result.next_after.data, result.next_after.size)) return false;
  return result.has_more;
}
extern "C" JNIEXPORT jboolean JNICALL Java_io_kytestore_Native_unlinkByPrefix(JNIEnv* env, jclass type, jlong peer,
                                                                              jint ns, jbyteArray prefix,
                                                                              jint page_size, jint concurrency,
                                                                              jint max_pages, jbyteArray after,
                                                                              jlongArray fields, jobjectArray next) {
  return Java_io_kytestore_Native_checkedUnlinkByPrefix(env, type, peer, ns, prefix, page_size, concurrency, max_pages,
                                                        after, fields, next, nullptr);
}

static void StoreUsage(JNIEnv* env, jlongArray out, const kytestore_namespace_usage_t& usage) {
  const jlong bytes[] = {static_cast<jlong>(usage.logical_bytes), static_cast<jlong>(usage.physical_bytes)};
  env->SetLongArrayRegion(out, 0, 2, bytes);
}

JNIEXPORT void JNICALL Java_io_kytestore_Native_estimateBlobUsage(JNIEnv* env, jclass, jlong capacity, jlong end,
                                                                  jlong first, jlong links, jint type, jint replicas,
                                                                  jint data, jint parity, jint stripe, jlongArray out) {
  kytestore_blob_stat_t stat{};
  stat.capacity_bytes = capacity;
  stat.link_count = links;
  stat.used_size_bytes = end;
  stat.first_valid_offset = first;
  stat.replica_type = type;
  stat.replica_count = replicas;
  stat.ec = {static_cast<uint16_t>(data), static_cast<uint16_t>(parity), static_cast<uint32_t>(stripe)};
  kytestore_namespace_usage_t usage{};
  if (Check(env, kytestore_blob_estimate_usage(&stat, &usage))) StoreUsage(env, out, usage);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_namespaceUsage(JNIEnv* env, jclass, jlong client, jint ns,
                                                               jlongArray out) {
  kytestore_namespace_usage_t usage{};
  if (Check(env, kytestore_blob_namespace_usage(Client(client), ns, &usage))) StoreUsage(env, out, usage);
}

JNIEXPORT void JNICALL Java_io_kytestore_Native_rename(JNIEnv* env, jclass, jlong peer, jlong high, jlong low,
                                                       jbyteArray old_name, jbyteArray new_name, jboolean replace) {
  Bytes old_bytes(env, old_name);
  if (!old_bytes) return;
  Bytes new_bytes(env, new_name);
  if (new_bytes)
    Check(env, kytestore_blob_rename_with_mode(
                   Client(peer), Id(high, low), old_bytes.view(), new_bytes.view(),
                   replace ? KYTESTORE_BLOB_RENAME_REPLACE_EXISTING : KYTESTORE_BLOB_RENAME_NO_REPLACE));
}
JNIEXPORT jboolean JNICALL Java_io_kytestore_Native_list(JNIEnv* env, jclass, jlong peer, jint namespace_id, jlong high,
                                                         jlong low, jbyteArray prefix, jbyteArray after,
                                                         jobjectArray names, jlongArray ids) {
  const jsize limit = env->GetArrayLength(names);
  if (limit < 1 || limit > KYTESTORE_BLOB_NAME_PAGE_MAX) {
    Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    return false;
  }
  Bytes cursor(env, after);
  if (!cursor) return false;
  uint32_t count{};
  uint8_t more{};
  std::unique_ptr<kytestore_blob_name_entry_t[]> aliases;
  std::unique_ptr<kytestore_blob_binding_t[]> bindings;
  if (high) {
    aliases.reset(new (std::nothrow) kytestore_blob_name_entry_t[limit]);
    if (!aliases) {
      Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
      return false;
    }
    if (!Check(env, kytestore_blob_list_names(Client(peer), Id(high, low), cursor.view(), limit, aliases.get(), &count,
                                              &more)))
      return false;
  } else {
    Bytes filter(env, prefix);
    if (!filter) return false;
    bindings.reset(new (std::nothrow) kytestore_blob_binding_t[limit]);
    if (!bindings) {
      Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
      return false;
    }
    if (!Check(env, kytestore_blob_list_in_namespace(Client(peer), namespace_id, filter.view(), cursor.view(), limit,
                                                     bindings.get(), &count, &more)))
      return false;
  }
  for (uint32_t i = 0; i < count; ++i) {
    const auto& entry = high ? aliases[i] : bindings[i].name;
    if (!SetBytes(env, names, i, entry.data, entry.size)) return false;
    if (bindings) {
      const jlong words[] = {static_cast<jlong>(bindings[i].id.high), static_cast<jlong>(bindings[i].id.low)};
      env->SetLongArrayRegion(ids, 2 * i, 2, words);
      if (env->ExceptionCheck()) return false;
    }
  }
  return more;
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_createNamespace(JNIEnv* env, jclass, jlong peer, jint id,
                                                                jbyteArray name, jbyteArray description) {
  Bytes n(env, name);
  if (!n) return;
  Bytes d(env, description);
  if (d) Check(env, kytestore_blob_namespace_create(Client(peer), id, n.view(), d.view()));
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_renameNamespace(JNIEnv* env, jclass, jlong peer, jint id,
                                                                jbyteArray name) {
  Bytes n(env, name);
  if (n) Check(env, kytestore_blob_namespace_rename(Client(peer), id, n.view()));
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_softDeleteNamespace(JNIEnv* env, jclass, jlong peer, jint id) {
  Check(env, kytestore_blob_namespace_soft_delete(Client(peer), id));
}
JNIEXPORT jboolean JNICALL Java_io_kytestore_Native_listNamespaces(JNIEnv* env, jclass, jlong peer, jint after,
                                                                   jintArray ids, jobjectArray names,
                                                                   jobjectArray descriptions, jbooleanArray deleted) {
  const auto limit = env->GetArrayLength(ids);
  if (limit < 1 || limit > KYTESTORE_NAMESPACE_PAGE_MAX) {
    Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    return false;
  }
  std::unique_ptr<kytestore_namespace_t[]> entries(new (std::nothrow) kytestore_namespace_t[limit]);
  if (!entries) {
    Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
    return false;
  }
  uint32_t count{};
  uint8_t more{};
  if (!Check(env, kytestore_blob_namespace_list(Client(peer), after, limit, entries.get(), &count, &more)))
    return false;
  for (uint32_t i = 0; i < count; ++i) {
    const auto& e = entries[i];
    if (!SetBytes(env, names, i, e.name, std::strlen(e.name)) ||
        !SetBytes(env, descriptions, i, e.description, std::strlen(e.description)))
      return false;
    const jint id = e.id;
    const jboolean soft_deleted = e.soft_deleted;
    env->SetIntArrayRegion(ids, i, 1, &id);
    if (env->ExceptionCheck()) return false;
    env->SetBooleanArrayRegion(deleted, i, 1, &soft_deleted);
    if (env->ExceptionCheck()) return false;
  }
  return more;
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_stat(JNIEnv* env, jclass, jlong peer, jlong high, jlong low,
                                                     jlongArray out) {
  kytestore_blob_stat_t s{};
  if (!Check(env, kytestore_blob_stat(Client(peer), Id(high, low), &s))) return;
  const jlong fields[] = {static_cast<jlong>(s.capacity_bytes),
                          static_cast<jlong>(s.used_size_bytes),
                          static_cast<jlong>(s.first_valid_offset),
                          s.link_count,
                          s.replica_type,
                          s.replica_count,
                          s.ec.data_units,
                          s.ec.parity_units,
                          s.ec.stripe_size_bytes};
  env->SetLongArrayRegion(out, 0, 9, fields);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_truncate(JNIEnv* env, jclass, jlong peer, jlong high, jlong low,
                                                         jlong length) {
  Check(env, kytestore_blob_truncate(Client(peer), Id(high, low), length));
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_discard(JNIEnv* env, jclass, jlong peer, jlong high, jlong low,
                                                        jlongArray input) {
  const auto n = input ? env->GetArrayLength(input) : 0;
  if (!n || n % 2 || n > 2 * KYTESTORE_BLOB_DISCARD_MAX_RANGES) {
    Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    return;
  }
  std::array<jlong, 2 * KYTESTORE_BLOB_DISCARD_MAX_RANGES> words;
  env->GetLongArrayRegion(input, 0, n, words.data());
  if (env->ExceptionCheck()) return;
  std::array<kytestore_blob_range_t, KYTESTORE_BLOB_DISCARD_MAX_RANGES> ranges;
  for (jsize i = 0; i < n; i += 2)
    ranges[i / 2] = {static_cast<uint64_t>(words[i]), static_cast<uint64_t>(words[i + 1])};
  Check(env, kytestore_blob_discard(Client(peer), Id(high, low), ranges.data(), n / 2));
}

JNIEXPORT jlong JNICALL Java_io_kytestore_Native_ftruncate(JNIEnv* env, jclass, jlong peer, jlong high, jlong low,
                                                           jlong before) {
  uint64_t first{};
  Check(env, kytestore_blob_ftruncate(Client(peer), Id(high, low), before, &first));
  return static_cast<jlong>(first);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_delete(JNIEnv* env, jclass, jlong peer, jlong high, jlong low) {
  Check(env, kytestore_blob_delete(Client(peer), Id(high, low)));
}
JNIEXPORT jbyteArray JNICALL Java_io_kytestore_Native_configJson(JNIEnv* env, jclass, jlong peer) {
  size_t size{};
  if (!Check(env, kytestore_blob_config_json(Client(peer), nullptr, 0, &size))) return nullptr;
  auto text = std::unique_ptr<char[]>(size <= INT32_MAX ? new (std::nothrow) char[size] : nullptr);
  if (!text) {
    Check(env, {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK});
    return nullptr;
  }
  if (!Check(env, kytestore_blob_config_json(Client(peer), text.get(), size, &size))) return nullptr;
  return NewBytes(env, text.get(), static_cast<jsize>(size - 1));
}
JNIEXPORT jstring JNICALL Java_io_kytestore_Native_metrics(JNIEnv* env, jclass, jlong peer) {
  std::array<char, KYTESTORE_BLOB_METRICS_TEXT_CAPACITY> text;
  size_t size{};
  if (!Check(env, kytestore_blob_metrics_text(Client(peer), text.data(), text.size(), &size))) return nullptr;
  return env->NewStringUTF(text.data());
}
JNIEXPORT jlong JNICALL Java_io_kytestore_Native_openMode(JNIEnv* env, jclass, jlong peer, jlong high, jlong low,
                                                          jint mode) {
  kytestore_blob_handle_t* handle = nullptr;
  auto status = kytestore_blob_open(Client(peer), Id(high, low), static_cast<uint32_t>(mode), &handle);
  return Check(env, status) ? reinterpret_cast<jlong>(handle) : 0;
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_closeHandle(JNIEnv* env, jclass, jlong handle) {
  Check(env, kytestore_blob_close(Handle(handle)));
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_releaseHandle(JNIEnv*, jclass, jlong handle) {
  kytestore_blob_handle_release(Handle(handle));
}
