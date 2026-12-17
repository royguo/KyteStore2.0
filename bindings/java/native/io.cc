#include <pthread.h>

#include <array>
#include <memory>
#include <new>

#include "bridge.h"

namespace kytestore::jni {
enum class Operation { Append, Read, Batch, SyncBlobMeta, Close, Peer };

struct Request {
  jobject owner;                            // Retains the Java completion and any directly borrowed buffers.
  jmethodID completed;                      // Status and optional peer reply, invoked only on the Java dispatcher.
  Operation operation;                      // Selects the ABI result layout copied into the Java output buffer.
  jlong* words;                             // Java-owned result slots in native byte order.
  kytestore_blob_append_result_t append{};  // Absolute offset and byte count for Append.
  uint64_t published_end{};                 // Absolute EOF confirmed by MS for SyncBlobMeta.
  PeerPayload payload;                      // One request snapshot for peer I/O, released on completion.
  kytestore_peer_bytes_t reply{};           // Owned from the peer callback until delivery to the Java dispatcher.
  size_t bytes_read{};                      // Valid prefix length for PRead.
  std::unique_ptr<kytestore_blob_read_range_t[]> ranges;  // Owned C descriptors borrowing disjoint Java storage.
  jsize count{};                                          // Number of descriptors in a batch.
  kytestore_blob_status_t status{};                       // Final result published with the completion queue lock.
  Request* next{};                                        // Intrusive FIFO link, allocated before submitting I/O.

  static Request* Make(JNIEnv* env, jobject owner, jobject output, Operation operation, size_t slots) {
    if (operation != Operation::Peer &&
        env->GetDirectBufferCapacity(output) != static_cast<jlong>(slots * sizeof(jlong))) {
      Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
      return nullptr;
    }
    auto type = env->GetObjectClass(owner);
    if (!type) return nullptr;
    auto method = env->GetMethodID(type, "completed", operation == Operation::Peer ? "(II[B)V" : "(II)V");
    if (!method) return nullptr;
    auto* words = output ? static_cast<jlong*>(env->GetDirectBufferAddress(output)) : nullptr;
    auto* request = new (std::nothrow) Request{};
    if (!request) {
      Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
      return nullptr;
    }
    request->owner = env->NewGlobalRef(owner);
    if (!request->owner) {
      delete request;
      return nullptr;
    }
    request->completed = method;
    request->operation = operation;
    request->words = words;
    return request;
  }

  static void Destroy(JNIEnv* env, Request* request) {
    env->DeleteGlobalRef(request->owner);
    delete request;
  }

  // OK transfers ownership even if the callback has already run inline. Rejection guarantees no callback.
  static void Submitted(JNIEnv* env, Request* request, kytestore_blob_status_t status) {
    if (status.code != KYTESTORE_OK) {
      Destroy(env, request);
      Check(env, status);
    }
  }

  void StoreResults() const {
    switch (operation) {
      case Operation::Append:
        words[0] = static_cast<jlong>(append.offset);
        words[1] = static_cast<jlong>(append.length);
        break;
      case Operation::Read:
        words[0] = static_cast<jlong>(bytes_read);
        break;
      case Operation::SyncBlobMeta:
        words[0] = static_cast<jlong>(published_end);
        break;
      case Operation::Peer:
      case Operation::Close:
        break;
      case Operation::Batch:
        for (jsize i = 0; i < count; ++i) {
          words[i * 3] = static_cast<jlong>(ranges[i].bytes_read);
          words[i * 3 + 1] = ranges[i].status.code;
          words[i * 3 + 2] = ranges[i].status.cause_code;
        }
        break;
    }
  }
};

static pthread_mutex_t queue_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ready = PTHREAD_COND_INITIALIZER;
static Request* head = nullptr;
static Request* tail = nullptr;

// An SDK worker can be on a small native fiber stack. Enqueue using preallocated storage without entering the JVM.
static void Done(void* context, kytestore_blob_status_t status) {
  auto* request = static_cast<Request*>(context);
  request->status = status;
  pthread_mutex_lock(&queue_lock);
  if (tail)
    tail->next = request;
  else
    head = request;
  tail = request;
  pthread_cond_signal(&ready);
  pthread_mutex_unlock(&queue_lock);
}
}  // namespace kytestore::jni

using namespace kytestore::jni;

JNIEXPORT void JNICALL Java_io_kytestore_Native_peerCallAsync(JNIEnv* env, jclass, jlong peer, jlong destination,
                                                              jbyteArray data, jobject owner) {
  uint32_t limit;
  auto* runtime = PeerRuntime(peer, limit);
  auto* request = Request::Make(env, owner, nullptr, Operation::Peer, 0);
  if (!request) return;
  auto complete = [](void* context, kytestore_blob_status_t status, kytestore_peer_bytes_t reply) {
    auto* rpc = static_cast<Request*>(context);
    rpc->payload.data.reset();
    rpc->reply = reply;
    Done(context, status);
  };
  auto s = request->payload.Copy(env, limit, data);
  if (!s.code) s = kytestore_blob_peer_call_async(runtime, destination, request->payload.View(), {request, complete});
  Request::Submitted(env, request, s);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_append(JNIEnv* env, jclass, jlong peer, jobject data, jint timeout,
                                                       jobject owner, jobject result) {
  auto* request = Request::Make(env, owner, result, Operation::Append, 2);
  if (!request) return;
  auto status = kytestore_blob_append_with_timeout(Handle(peer), env->GetDirectBufferAddress(data),
                                                   env->GetDirectBufferCapacity(data), &request->append, timeout,
                                                   {Done, request});
  Request::Submitted(env, request, status);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_pread(JNIEnv* env, jclass, jlong peer, jlong offset, jobject data,
                                                      jint timeout, jobject owner, jobject result) {
  auto* request = Request::Make(env, owner, result, Operation::Read, 1);
  if (!request) return;
  auto status = kytestore_blob_pread_with_timeout(Handle(peer), offset, env->GetDirectBufferAddress(data),
                                                  env->GetDirectBufferCapacity(data), &request->bytes_read, timeout,
                                                  {Done, request});
  Request::Submitted(env, request, status);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_multiPread(JNIEnv* env, jclass, jlong peer, jlongArray offsets,
                                                           jintArray lengths, jobject data, jint timeout, jobject owner,
                                                           jobject result) {
  jsize count = env->GetArrayLength(offsets);
  if (count > KYTESTORE_BLOB_MAX_READ_RANGES || count != env->GetArrayLength(lengths)) {
    Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    return;
  }
  std::array<jlong, KYTESTORE_BLOB_MAX_READ_RANGES> starts;
  std::array<jint, KYTESTORE_BLOB_MAX_READ_RANGES> sizes;
  env->GetLongArrayRegion(offsets, 0, count, starts.data());
  env->GetIntArrayRegion(lengths, 0, count, sizes.data());
  auto* request = Request::Make(env, owner, result, Operation::Batch, 3 * count);
  if (!request) return;
  request->count = count;
  request->ranges.reset(new (std::nothrow) kytestore_blob_read_range_t[count]{});
  if (count && !request->ranges) {
    Request::Submitted(env, request, {KYTESTORE_OUT_OF_MEMORY, 0});
    return;
  }
  auto* buffer = static_cast<char*>(env->GetDirectBufferAddress(data));
  jlong remaining = env->GetDirectBufferCapacity(data);
  for (jsize i = 0; i < count; ++i) {
    if (sizes[i] < 0 || sizes[i] > remaining) {
      Request::Submitted(env, request, {KYTESTORE_INVALID_ARGUMENT, 0});
      return;
    }
    auto& range = request->ranges[i];
    range.offset = starts[i];
    range.length = sizes[i];
    range.buffer = buffer;
    if (range.length) buffer += range.length;
    remaining -= sizes[i];
  }
  auto status =
      kytestore_blob_multipread_with_timeout(Handle(peer), request->ranges.get(), count, timeout, {Done, request});
  Request::Submitted(env, request, status);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_syncBlobMetaAsync(JNIEnv* env, jclass, jlong peer, jobject owner,
                                                                  jobject result) {
  auto* request = Request::Make(env, owner, result, Operation::SyncBlobMeta, 1);
  if (!request) return;
  auto status = kytestore_blob_sync_meta_async(Handle(peer), &request->published_end, {Done, request});
  Request::Submitted(env, request, status);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_closeAsync(JNIEnv* env, jclass, jlong peer, jobject owner,
                                                           jobject result) {
  auto* request = Request::Make(env, owner, result, Operation::Close, 0);
  if (!request) return;
  auto status = kytestore_blob_close_async(Handle(peer), {Done, request});
  Request::Submitted(env, request, status);
}
JNIEXPORT void JNICALL Java_io_kytestore_Native_deliverNext(JNIEnv* env, jclass) {
  pthread_mutex_lock(&queue_lock);
  while (!head) pthread_cond_wait(&ready, &queue_lock);
  Request* request = head;
  head = head->next;
  if (!head) tail = nullptr;
  pthread_mutex_unlock(&queue_lock);

  if (request->operation == Operation::Peer) {
    auto& reply = request->reply;
    auto result = request->status.code ? nullptr : NewBytes(env, reply.data, reply.size);
    kytestore_blob_peer_bytes_free(&reply);
    if (env->ExceptionCheck()) {
      env->ExceptionClear();
      request->status = {KYTESTORE_OUT_OF_MEMORY, 0};
      result = nullptr;
    }
    env->CallVoidMethod(request->owner, request->completed, request->status.code, request->status.cause_code, result);
  } else {
    request->StoreResults();
    env->CallVoidMethod(request->owner, request->completed, request->status.code, request->status.cause_code);
  }
  Request::Destroy(env, request);
}
