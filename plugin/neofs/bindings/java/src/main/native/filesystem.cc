#include <algorithm>
#include <exception>

#include "bridge.h"

namespace neofs::jni {
class Entries {
 public:
  explicit Entries(JNIEnv* env) : env_(env), type_(env->FindClass("io/kytestore/neofs/Native$Entry")) {
    CheckJava(env);
    ctor_ = env_->GetMethodID(type_, "<init>", "([BJZIJJJ)V");
    CheckJava(env);
  }
  jobject Make(const neofs_hdfs_file_status_t& row) {
    auto path = Bytes(env_, row.path);
    CheckJava(env_);
    auto value = env_->NewObject(type_, ctor_, path, static_cast<jlong>(row.length), row.directory, row.replication,
                                 static_cast<jlong>(row.block_size), row.modification_time_ms, row.access_time_ms);
    env_->DeleteLocalRef(path);
    CheckJava(env_);
    return value;
  }
  jobjectArray StatMany(neofs_client_t* client, jobjectArray paths) {
    Require(paths);
    const auto count = env_->GetArrayLength(paths);
    Require(count > 0 && count <= 4096);
    std::vector<std::string> storage(count);
    std::vector<const char*> names(count);
    for (jsize i = 0; i < count; ++i) {
      auto path = static_cast<jbyteArray>(env_->GetObjectArrayElement(paths, i));
      CheckJava(env_);
      storage[i] = Text(env_, path);
      env_->DeleteLocalRef(path);
      names[i] = storage[i].c_str();
    }
    struct Page {
      Entries& entries;            // Converter on the invoking thread.
      jobjectArray rows;           // Destination Java array.
      jsize next = 0;              // Next row in original input order.
      std::exception_ptr error{};  // Never unwind through a C visitor.
    };
    Page page{*this, env_->NewObjectArray(count, type_, nullptr)};
    CheckJava(env_);
    auto append = [](void* context, const neofs_hdfs_file_status_t* row) -> neofs_status_t {
      auto& p = *static_cast<Page*>(context);
      try {
        auto* env = p.entries.env_;
        auto value = p.entries.Make(*row);
        env->SetObjectArrayElement(p.rows, p.next++, value);
        env->DeleteLocalRef(value);
        CheckJava(env);
        return KYTESTORE_OK;
      } catch (...) {
        p.error = std::current_exception();
        return KYTESTORE_INVALID_ARGUMENT;
      }
    };
    auto rc = neofs_hdfs_get_file_statuses(client, names.data(), count, append, &page);
    if (page.error) std::rethrow_exception(page.error);
    Check(rc);
    Require(page.next == count);
    return page.rows;
  }

  jobjectArray Page(neofs_hdfs_iterator_t* it) {
    constexpr int kRows = 128;
    auto page = env_->NewObjectArray(kRows, type_, nullptr);
    CheckJava(env_);
    for (int i = 0; i < kRows; ++i) {
      neofs_hdfs_file_status_t row;
      uint8_t present;
      Check(neofs_hdfs_iterator_next(it, &row, nullptr, &present));
      if (!present) break;
      auto value = Make(row);
      env_->SetObjectArrayElement(page, i, value);
      env_->DeleteLocalRef(value);
      CheckJava(env_);
    }
    return page;
  }

 private:
  JNIEnv* env_;     // Current JNI call, never shared between threads.
  jclass type_;     // Local reference to Native.Entry, valid until this JNI call returns.
  jmethodID ctor_;  // Constructor on the same class loader as the calling SDK.
};

template <typename F>
static jboolean Predicate(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, F f) {
  return Invoke(env, cls, [&]() -> jboolean {
    uint8_t result;
    Check(f(Client(ptr), Text(env, path).c_str(), &result));
    return result;
  });
}
}  // namespace neofs::jni

using namespace neofs::jni;
extern "C" {
JNIEXPORT jlong JNICALL NEOFS_JNI(connectWithStreams)(JNIEnv* env, jclass cls, jbyteArray seeds, jint ns, jint cpu,
                                                      jlong memory, jint address, jint port, jint workers,
                                                      jint per_peer, jint outbound, jint inbound, jint threads,
                                                      jint inflight, jint per_disk, jint read_ahead, jint write_buffer,
                                                      jlong read_budget, jlong write_budget) {
  return Invoke(env, cls, [&] {
    Require(ns > 0 && ns <= UINT16_MAX && cpu > 0 && memory > 0 && port >= 0 && port <= UINT16_MAX);
    auto endpoints = Text(env, seeds);
    neofs_options_t options;
    neofs_options_init(&options);
    options.coordinator_endpoints = endpoints.c_str();
    options.namespace_id = ns;
    options.cpu_cores = cpu;
    options.memory_bytes = memory;
    options.ipv4 = address;
    options.port = port;
    neofs_client_t* client = nullptr;
    Require(workers >= 0 && per_peer >= 0 && outbound >= 0 && inbound >= 0 && threads >= 0 && inflight >= 0 &&
            per_disk >= 0);
    const neofs_connection_settings_t settings{static_cast<uint32_t>(workers),  static_cast<uint32_t>(per_peer),
                                               static_cast<uint32_t>(outbound), static_cast<uint32_t>(inbound),
                                               static_cast<uint32_t>(threads),  static_cast<uint32_t>(inflight),
                                               static_cast<uint32_t>(per_disk)};
    const neofs_stream_options_t streams{read_ahead, write_buffer, read_budget, write_budget};
    Check(neofs_open_configured(&options, 0, &settings, &streams, &client));
    return reinterpret_cast<jlong>(client);
  });
}
JNIEXPORT void JNICALL NEOFS_JNI(release)(JNIEnv* env, jclass cls, jlong ptr, jint kind) {
  Invoke(env, cls, [&] {
    switch (kind) {
      case io_kytestore_neofs_Native_CLIENT:
        neofs_client_free(Client(ptr));
        break;
      case io_kytestore_neofs_Native_ITERATOR:
        neofs_hdfs_iterator_free(Handle<neofs_hdfs_iterator_t>(ptr));
        break;
      case io_kytestore_neofs_Native_INPUT: {
        std::unique_ptr<neofs_hdfs_input_stream_t, decltype(&neofs_hdfs_input_free)> stream(
            Handle<neofs_hdfs_input_stream_t>(ptr), neofs_hdfs_input_free);
        Check(neofs_hdfs_input_close(stream.get()));
        break;
      }
      case io_kytestore_neofs_Native_OUTPUT: {
        std::unique_ptr<neofs_hdfs_output_stream_t, decltype(&neofs_hdfs_output_free)> stream(
            Handle<neofs_hdfs_output_stream_t>(ptr), neofs_hdfs_output_free);
        Check(neofs_hdfs_output_close(stream.get()));
        break;
      }
      default:
        Require(false);
    }
  });
}
JNIEXPORT jbyteArray JNICALL NEOFS_JNI(uri)(JNIEnv* env, jclass cls, jlong ptr) {
  return Invoke(env, cls, [&] {
    char text[128];
    size_t size;
    Check(neofs_hdfs_get_uri(Client(ptr), text, sizeof(text), &size));
    return Bytes(env, text);
  });
}
JNIEXPORT jlongArray JNICALL NEOFS_JNI(defaults)(JNIEnv* env, jclass cls, jlong ptr) {
  return Invoke(env, cls, [&] {
    uint64_t block;
    uint16_t copies;
    Check(neofs_hdfs_get_default_block_size(Client(ptr), &block));
    Check(neofs_hdfs_get_default_replication(Client(ptr), &copies));
    neofs_client_stats_t stats;
    neofs_connection_settings_t settings;
    Check(neofs_get_client_stats(Client(ptr), &stats));
    Check(neofs_get_connection_settings(Client(ptr), &settings));
    return Longs(env, {block, copies, stats.settings.cpu_cores, settings.peer_workers, settings.per_peer,
                       settings.max_outbound, settings.max_inbound, settings.blob_io_threads,
                       settings.blob_max_inflight_rpcs, settings.blob_connections_per_disk});
  });
}
JNIEXPORT jbyteArray JNICALL NEOFS_JNI(resolve)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Invoke(env, cls, [&] {
    char text[NEOFS_PATH_MAX * 3 + 128];
    size_t size;
    Check(neofs_hdfs_resolve_path(Client(ptr), Text(env, path).c_str(), text, sizeof(text), &size));
    return Bytes(env, text);
  });
}
JNIEXPORT jboolean JNICALL NEOFS_JNI(capability)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jbyteArray name) {
  return Invoke(env, cls, [&]() -> jboolean {
    auto file = Text(env, path);
    uint8_t result;
    Check(neofs_hdfs_has_path_capability(Client(ptr), file.c_str(), Text(env, name).c_str(), &result));
    return result;
  });
}
JNIEXPORT jlongArray JNICALL NEOFS_JNI(identity)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Invoke(env, cls, [&] {
    neofs_file_info_t info;
    Check(neofs_stat(Client(ptr), Text(env, path).c_str(), &info));
    return Longs(env, {info.inode, info.size, info.directory});
  });
}
JNIEXPORT jobject JNICALL NEOFS_JNI(stat)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Invoke(env, cls, [&] {
    neofs_hdfs_file_status_t row;
    Check(neofs_hdfs_get_file_status(Client(ptr), Text(env, path).c_str(), &row));
    return Entries(env).Make(row);
  });
}
JNIEXPORT jobjectArray JNICALL NEOFS_JNI(statPaths)(JNIEnv* env, jclass cls, jlong ptr, jobjectArray paths) {
  return Invoke(env, cls, [&] { return Entries(env).StatMany(Client(ptr), paths); });
}
JNIEXPORT jboolean JNICALL NEOFS_JNI(hasType)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jboolean directory) {
  return Predicate(env, cls, ptr, path, directory ? neofs_hdfs_is_directory : neofs_hdfs_is_file);
}
JNIEXPORT jboolean JNICALL NEOFS_JNI(exists)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Predicate(env, cls, ptr, path, neofs_hdfs_exists);
}
JNIEXPORT void JNICALL NEOFS_JNI(mkdirsWithStripes)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jint width) {
  Invoke(env, cls, [&] { Check(neofs_mkdir_all(Client(ptr), Text(env, path).c_str(), width)); });
}
JNIEXPORT void JNICALL NEOFS_JNI(mkdirs)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  Invoke(env, cls, [&] { Check(neofs_hdfs_mkdirs(Client(ptr), Text(env, path).c_str())); });
}
JNIEXPORT jboolean JNICALL NEOFS_JNI(delete)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jboolean recursive) {
  return Predicate(env, cls, ptr, path, [&](auto* c, const char* p, uint8_t* r) {
    return neofs_hdfs_delete_with_result(c, p, recursive, r);
  });
}
JNIEXPORT jboolean JNICALL NEOFS_JNI(rename)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray src, jbyteArray dst) {
  return Invoke(env, cls, [&]() -> jboolean {
    auto source = Text(env, src);
    uint8_t renamed;
    Check(neofs_hdfs_rename_with_result(Client(ptr), source.c_str(), Text(env, dst).c_str(), &renamed));
    return renamed;
  });
}
JNIEXPORT void JNICALL NEOFS_JNI(renameExact)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray src, jbyteArray dst,
                                              jboolean overwrite) {
  Invoke(env, cls, [&] {
    auto source = Text(env, src);
    Check(neofs_hdfs_rename_exact(Client(ptr), source.c_str(), Text(env, dst).c_str(), overwrite));
  });
}
JNIEXPORT void JNICALL NEOFS_JNI(setTimes)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jlong modified,
                                           jlong accessed) {
  Invoke(env, cls, [&] { Check(neofs_hdfs_set_times(Client(ptr), Text(env, path).c_str(), modified, accessed)); });
}
static jbyteArray LocalReport(JNIEnv* env, jclass cls, jlong ptr, decltype(&neofs_get_metrics_text) render) {
  return Invoke(env, cls, [&] {
    std::vector<char> buffer(8192);
    size_t required;
    auto result = render(Client(ptr), buffer.data(), buffer.size(), &required);
    if (result == KYTESTORE_OUT_OF_RANGE) {
      // Decimal counters can grow between the two snapshots.
      buffer.resize(required + 4096);
      result = render(Client(ptr), buffer.data(), buffer.size(), &required);
    }
    Check(result);
    return Bytes(env, buffer.data());
  });
}
JNIEXPORT jbyteArray JNICALL NEOFS_JNI(metrics)(JNIEnv* env, jclass cls, jlong ptr) {
  return LocalReport(env, cls, ptr, neofs_get_metrics_text);
}
JNIEXPORT jbyteArray JNICALL NEOFS_JNI(configJson)(JNIEnv* env, jclass cls, jlong ptr) {
  return LocalReport(env, cls, ptr, neofs_get_config_json);
}
JNIEXPORT jlongArray JNICALL NEOFS_JNI(space)(JNIEnv* env, jclass cls, jlong ptr, jint age) {
  return Invoke(env, cls, [&] {
    Require(age >= 0);
    neofs_space_usage_t u;
    Check(neofs_get_space_usage(Client(ptr), age, &u));
    auto bytes = [](uint64_t v) { return std::min<uint64_t>(v, INT64_MAX); };
    return Longs(env, {bytes(u.capacity_bytes), bytes(u.user_bytes), bytes(u.file_count), bytes(u.directory_count),
                       bytes(u.meta_bytes), bytes(u.data_bytes), bytes(u.meta_physical_bytes),
                       bytes(u.data_physical_bytes), bytes(u.obsolete_data_bytes), bytes(u.pending_gc_bytes),
                       bytes(u.oldest_report_ms), u.stale_after_ms, u.total_shards, u.reported_shards, u.stale_shards});
  });
}
JNIEXPORT jlongArray JNICALL NEOFS_JNI(fsStatus)(JNIEnv* env, jclass cls, jlong ptr) {
  return Invoke(env, cls, [&] {
    neofs_hdfs_fs_status_t status;
    Check(neofs_hdfs_get_status(Client(ptr), &status));
    // Hadoop uses signed lengths and requires finite headroom even for an unbounded filesystem.
    auto capacity = std::min<uint64_t>(status.capacity, INT64_MAX);
    auto used = std::min<uint64_t>(status.used, INT64_MAX);
    return Longs(env, {capacity, used, std::min(status.remaining, capacity - std::min(capacity, used))});
  });
}
JNIEXPORT jlongArray JNICALL NEOFS_JNI(summary)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Invoke(env, cls, [&] {
    neofs_content_summary_t data;
    Check(neofs_hdfs_get_content_summary(Client(ptr), Text(env, path).c_str(), &data));
    auto bytes = [](uint64_t n) { return std::min<uint64_t>(n, INT64_MAX); };
    return Longs(env, {bytes(data.length), bytes(data.file_count), bytes(data.directory_count),
                       bytes(neofs_summary_replicated_bytes(data))});
  });
}
JNIEXPORT jlongArray JNICALL NEOFS_JNI(blocks)(JNIEnv* env, jclass cls, jlong length, jlong block, jlong start,
                                               jlong size) {
  return Invoke(env, cls, [&] {
    Require(length >= 0 && block > 0 && start >= 0 && size >= 0);
    neofs_hdfs_file_status_t file{};
    file.length = length;
    file.block_size = block;
    neofs_block_list_t blocks;
    Check(neofs_hdfs_get_file_block_locations_from_status(&file, start, size, &blocks));
    return Longs(env, {blocks.first, blocks.count});
  });
}
JNIEXPORT jlong JNICALL NEOFS_JNI(list)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jboolean files,
                                        jboolean recursive) {
  return Invoke(env, cls, [&] {
    neofs_hdfs_iterator_t* it = nullptr;
    auto p = Text(env, path);
    auto* c = Client(ptr);
    Check(files ? neofs_hdfs_list_files_iterator(c, p.c_str(), recursive, 128, &it)
                : neofs_hdfs_list_status_iterator(c, p.c_str(), 128, &it));
    return reinterpret_cast<jlong>(it);
  });
}
JNIEXPORT jobjectArray JNICALL NEOFS_JNI(next)(JNIEnv* env, jclass cls, jlong ptr) {
  return Invoke(env, cls, [&] { return Entries(env).Page(Handle<neofs_hdfs_iterator_t>(ptr)); });
}
JNIEXPORT jboolean JNICALL NEOFS_JNI(createNewFile)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Predicate(env, cls, ptr, path, neofs_hdfs_create_if_absent);
}
JNIEXPORT void JNICALL NEOFS_JNI(truncate)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jlong length) {
  Invoke(env, cls, [&] {
    Require(length >= 0);
    Check(neofs_hdfs_truncate(Client(ptr), Text(env, path).c_str(), length));
  });
}
JNIEXPORT jboolean JNICALL NEOFS_JNI(closed)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Predicate(env, cls, ptr, path, neofs_hdfs_is_file_closed);
}
JNIEXPORT jbyteArray JNICALL NEOFS_JNI(exclusiveLease)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Invoke(env, cls, [&]() -> jbyteArray {
    neofs_writer_lease_info_t info;
    Check(neofs_get_writer_lease(Client(ptr), Text(env, path).c_str(), &info));
    if (!info.exclusive) return nullptr;
    auto data = env->NewByteArray(sizeof(info.lease_id));
    if (data) env->SetByteArrayRegion(data, 0, sizeof(info.lease_id), reinterpret_cast<const jbyte*>(&info.lease_id));
    return data;
  });
}
JNIEXPORT void JNICALL NEOFS_JNI(recoverObserved)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path,
                                                  jbyteArray data) {
  Invoke(env, cls, [&] {
    neofs_writer_lease_id_t id;
    Require(data && env->GetArrayLength(data) == static_cast<jsize>(sizeof(id)));
    env->GetByteArrayRegion(data, 0, sizeof(id), reinterpret_cast<jbyte*>(&id));
    CheckJava(env);
    Check(neofs_recover_lease(Client(ptr), Text(env, path).c_str(), &id));
  });
}
JNIEXPORT jboolean JNICALL NEOFS_JNI(recover)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Predicate(env, cls, ptr, path, neofs_hdfs_recover_lease);
}
}
