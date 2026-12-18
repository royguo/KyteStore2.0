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
JNIEXPORT jlong JNICALL NEOFS_JNI(connectConfigured)(JNIEnv* env, jclass cls, jbyteArray seeds, jint ns, jint cpu,
                                                     jlong memory, jint address, jint port, jint workers, jint per_peer,
                                                     jint outbound, jint inbound, jint threads, jint inflight,
                                                     jint per_disk) {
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
    Check(neofs_open_with_connections(&options, 0, &settings, &client));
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
JNIEXPORT jobject JNICALL NEOFS_JNI(stat)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Invoke(env, cls, [&] {
    neofs_hdfs_file_status_t row;
    Check(neofs_hdfs_get_file_status(Client(ptr), Text(env, path).c_str(), &row));
    return Entries(env).Make(row);
  });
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
JNIEXPORT jlongArray JNICALL NEOFS_JNI(summary)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Invoke(env, cls, [&] {
    neofs_content_summary_t data;
    Check(neofs_hdfs_get_content_summary(Client(ptr), Text(env, path).c_str(), &data));
    return Longs(env, {data.length, data.file_count, data.directory_count});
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
JNIEXPORT jboolean JNICALL NEOFS_JNI(recover)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Predicate(env, cls, ptr, path, neofs_hdfs_recover_lease);
}
}
