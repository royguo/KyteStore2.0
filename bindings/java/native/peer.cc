#include "kytestore/c/peer.h"

#include <memory>

#include "topology.h"

namespace kytestore::jni {
// Blocking Java callbacks run on native threads. Attach each worker once, then detach when that worker exits.
// Never detach a thread which the JVM already owns.
class Worker {
 public:
  explicit Worker(JavaVM* vm) {
    void* env = nullptr;
    auto result = vm->GetEnv(&env, JNI_VERSION_1_8);
    if (result == JNI_EDETACHED) {
      if (vm->AttachCurrentThreadAsDaemon(&env, nullptr) != JNI_OK) return;
      attached_ = vm;
    } else if (result != JNI_OK)
      return;
    env_ = static_cast<JNIEnv*>(env);
  }
  ~Worker() {
    if (attached_) attached_->DetachCurrentThread();
  }
  JNIEnv* Env() const { return env_; }

 private:
  JavaVM* attached_ = nullptr;  // Set only when this worker is responsible for detaching.
  JNIEnv* env_ = nullptr;       // Valid exclusively on this worker.
};

struct Peer {
  uint32_t limit = KYTESTORE_PEER_DEFAULT_MESSAGE_BYTES;  // Reject oversize arrays before allocating a snapshot.
  JavaVM* vm = nullptr;                                   // JVM that owns the handler.
  jobject dispatcher = nullptr;         // Global reference kept until the last native handler has returned.
  jmethodID dispatch = nullptr;         // Dispatcher.dispatch(long, byte[], byte[][]).
  kytestore_peer_t* runtime = nullptr;  // Owned listener, connections and Coordinator membership.

  kytestore_blob_status_t Invoke(JNIEnv* env, uint64_t source, kytestore_blob_string_view_t request,
                                 kytestore_peer_reply_t* reply) const {
    constexpr kytestore_blob_status_t oom{KYTESTORE_OUT_OF_MEMORY, 0};
    auto bytes = NewBytes(env, request.data, request.size);
    if (!bytes) return oom;
    auto type = env->GetObjectClass(bytes);
    if (!type) return oom;
    auto out = env->NewObjectArray(1, type, nullptr);
    if (!out) return oom;
    auto result = env->CallLongMethod(dispatcher, dispatch, static_cast<jlong>(source), bytes, out);
    if (env->ExceptionCheck()) return {KYTESTORE_INTERNAL, 0};
    auto status = UnpackStatus(result);
    if (status.code) return status;
    auto array = static_cast<jbyteArray>(env->GetObjectArrayElement(out, 0));
    if (!array) return {KYTESTORE_INTERNAL, 0};
    PeerPayload response;
    auto s = response.Copy(env, limit, array);
    if (s.code) return s;
    s = kytestore_blob_peer_reply_take(
        reply, response.View(), [](void* p) { delete[] static_cast<char*>(p); }, response.data.get());
    if (!s.code) response.data.release();
    return s;
  }

  static kytestore_blob_status_t Handle(void* context, uint64_t source, kytestore_blob_string_view_t request,
                                        kytestore_peer_reply_t* reply) {
    auto& peer = *static_cast<Peer*>(context);
    static thread_local Worker worker(peer.vm);
    JNIEnv* env = worker.Env();
    if (!env) return {KYTESTORE_INTERNAL, 0};
    // An attached thread has no automatic JNI frame per RPC. Bound local references and isolate failures.
    if (env->PushLocalFrame(8) < 0) {
      env->ExceptionClear();
      return {KYTESTORE_OUT_OF_MEMORY, 0};
    }
    auto status = peer.Invoke(env, source, request, reply);
    if (env->ExceptionCheck()) env->ExceptionClear();
    env->PopLocalFrame(nullptr);
    return status;
  }
};

static Peer* Connection(jlong peer) { return reinterpret_cast<Peer*>(peer); }
kytestore_peer_t* PeerRuntime(jlong peer, uint32_t& limit) {
  limit = Connection(peer)->limit;
  return Connection(peer)->runtime;
}
kytestore_blob_status_t PeerPayload::Copy(JNIEnv* env, uint32_t limit, jbyteArray array) {
  auto n = env->GetArrayLength(array);
  if (static_cast<size_t>(n) > limit) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
  if (!n) return {};
  data.reset(new (std::nothrow) char[n]);
  if (!data) return {KYTESTORE_OUT_OF_MEMORY, 0};
  env->GetByteArrayRegion(array, 0, n, reinterpret_cast<jbyte*>(data.get()));
  if (env->ExceptionCheck()) return {KYTESTORE_OUT_OF_MEMORY, 0};
  size = n;
  return {};
}
static bool ReadOptions(JNIEnv* env, jintArray input, kytestore_peer_options_t& o) {
  jint v[13];
  env->GetIntArrayRegion(input, 0, 13, v);
  if (env->ExceptionCheck()) return false;
  o.advertise_ipv4 = v[0];
  o.bind_ipv4 = v[1];
  o.port = v[2];
  o.read_only = v[3];
  o.lease_ms = v[4];
  o.idle_ms = v[5];
  o.timeout_ms = v[6];
  o.route_cache_ms = v[7];
  o.max_outbound = v[8];
  o.max_per_peer = v[9];
  o.max_inbound = v[10];
  o.workers = v[11];
  o.max_message_bytes = v[12];
  return true;
}
}  // namespace kytestore::jni

using namespace kytestore::jni;
JNIEXPORT void JNICALL Java_io_kytestore_Native_validatePeer(JNIEnv* env, jclass, jintArray input) {
  kytestore_peer_options_t options{};
  if (ReadOptions(env, input, options)) Check(env, kytestore_blob_peer_validate_options(options));
}
JNIEXPORT jlong JNICALL Java_io_kytestore_Native_openPeer(JNIEnv* env, jclass, jlong client, jint ns, jbyteArray group,
                                                          jint shards, jintArray input, jcharArray ids,
                                                          jint capabilities, jboolean background, jobject dispatcher) {
  Bytes name(env, group);
  if (!name) return 0;
  Placement placement(env, ids);
  kytestore_peer_options_t options{};
  if (!placement || !ReadOptions(env, input, options)) return 0;
  std::unique_ptr<Peer> peer(new (std::nothrow) Peer);
  if (!peer) {
    Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
    return 0;
  }
  if (options.max_message_bytes) peer->limit = options.max_message_bytes;
  if (env->GetJavaVM(&peer->vm) != JNI_OK) {
    Check(env, {KYTESTORE_INTERNAL, 0});
    return 0;
  }
  auto type = env->GetObjectClass(dispatcher);
  if (!type) return 0;
  peer->dispatch = env->GetMethodID(type, "dispatch", "(J[B[[B)J");
  if (!peer->dispatch) return 0;
  // Install everything the callback needs before binding the listener. Failure drains its workers first.
  peer->dispatcher = env->NewGlobalRef(dispatcher);
  if (!peer->dispatcher) return 0;
  auto status =
      kytestore_blob_peer_open(Client(client), Scope(ns, name, shards), options, placement.Native(capabilities),
                               background, Peer::Handle, peer.get(), &peer->runtime);
  if (!Check(env, status)) {
    env->DeleteGlobalRef(peer->dispatcher);
    return 0;
  }
  return reinterpret_cast<jlong>(peer.release());
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_closePeer(JNIEnv* env, jclass, jlong id) {
  std::unique_ptr<Peer> peer(Connection(id));
  kytestore_blob_peer_close(peer->runtime);
  env->DeleteGlobalRef(peer->dispatcher);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_stopHeartbeat(JNIEnv*, jclass, jlong peer) {
  kytestore_blob_peer_stop_heartbeat(Connection(peer)->runtime);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_peerInfo(JNIEnv* env, jclass, jlong peer, jlongArray output) {
  auto info = kytestore_blob_peer_info(Connection(peer)->runtime);
  const jlong fields[] = {static_cast<jlong>(info.sdk_id), info.shard_id, info.port, info.pooled_outbound,
                          static_cast<jlong>(info.connections_opened)};
  env->SetLongArrayRegion(output, 0, 5, fields);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_peerIngress(JNIEnv* env, jclass, jlong peer, jlongArray output) {
  const auto s = kytestore_blob_peer_ingress(Connection(peer)->runtime);
  const jlong fields[] = {s.connections,
                          s.limit,
                          s.active,
                          s.peak,
                          s.callback_threads,
                          static_cast<jlong>(s.dispatched),
                          static_cast<jlong>(s.throttled),
                          static_cast<jlong>(s.rejected)};
  env->SetLongArrayRegion(output, 0, 8, fields);
}
JNIEXPORT jbyteArray JNICALL Java_io_kytestore_Native_peerCall(JNIEnv* env, jclass, jlong peer, jlong destination,
                                                               jbyteArray request) {
  Bytes bytes(env, request);
  if (!bytes) return nullptr;
  kytestore_peer_bytes_t response{};
  auto status = kytestore_blob_peer_call(Connection(peer)->runtime, destination, bytes.view(), &response);
  auto result = Check(env, status) ? NewBytes(env, response.data, response.size) : nullptr;
  kytestore_blob_peer_bytes_free(&response);
  return result;
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_cachedTopology(JNIEnv* env, jclass, jlong peer, jobject output) {
  kytestore_topology_snapshot_t snapshot{};
  if (Check(env, kytestore_blob_peer_cached_topology(Connection(peer)->runtime, &snapshot))) {
    ImportSnapshot(env, output, snapshot);
  }
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_cachedWriters(JNIEnv* env, jclass, jlong peer, jint first,
                                                              jlongArray output) try {
  std::vector<uint64_t> ids(env->GetArrayLength(output));
  if (Check(env, kytestore_blob_peer_cached_writers(Connection(peer)->runtime, first, ids.data(), ids.size()))) {
    std::vector<jlong> words(ids.begin(), ids.end());
    env->SetLongArrayRegion(output, 0, words.size(), words.data());
  }
} catch (const std::bad_alloc&) {
  Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_cachedWriterMembers(JNIEnv* env, jclass, jlong peer, jint first,
                                                                    jint count, jobject output) try {
  std::vector<kytestore_topology_member_t> members(count);
  if (Check(env, kytestore_blob_peer_cached_writer_members(Connection(peer)->runtime, first, members.data(), count))) {
    ImportMembers(env, output, members.data(), members.size(), nullptr);
  }
} catch (const std::bad_alloc&) {
  Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
}
