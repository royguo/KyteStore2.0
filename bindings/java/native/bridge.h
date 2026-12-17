#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "io_kytestore_Native.h"
#include "kytestore/c/blob.h"
#include "kytestore/c/peer.h"

namespace kytestore::jni {
kytestore_peer_t* PeerRuntime(jlong peer, uint32_t& limit);
// One immutable snapshot for an asynchronous request or a returned handler array.
// No pin survives a JNI call, and the transport sends the snapshot directly.
struct PeerPayload {
  std::unique_ptr<char[]> data;  // Uninitialized until GetByteArrayRegion finishes.
  size_t size = 0;               // Bytes bounded by the configured peer limit.
  kytestore_blob_status_t Copy(JNIEnv*, uint32_t limit, jbyteArray);
  kytestore_blob_string_view_t View() const { return {data.get(), size}; }
};
inline kytestore_blob_client_t* Client(jlong value) { return reinterpret_cast<kytestore_blob_client_t*>(value); }
inline kytestore_blob_id_t Id(jlong high, jlong low) {
  return {static_cast<uint64_t>(high), static_cast<uint64_t>(low)};
}

// The Java byte array is immutable for the lifetime of this call. JNI may lend its storage or give us a copy.
class Bytes {
 public:
  Bytes(JNIEnv* env, jbyteArray array)
      : env_(env), array_(array), size_(env->GetArrayLength(array)), data_(env->GetByteArrayElements(array, nullptr)) {}
  ~Bytes() {
    if (data_) env_->ReleaseByteArrayElements(array_, data_, JNI_ABORT);
  }
  Bytes(const Bytes&) = delete;
  explicit operator bool() const { return data_ != nullptr; }
  kytestore_blob_string_view_t view() const {
    return {reinterpret_cast<const char*>(data_), static_cast<size_t>(size_)};
  }

 private:
  JNIEnv* env_;       // JVM interface belonging to this calling thread.
  jbyteArray array_;  // Local reference borrowed from the native call.
  jsize size_;        // Number of bytes, excluding any terminator.
  jbyte* data_;       // Borrowed or copied array contents, returned on scope exit.
};

inline kytestore_blob_status_t UnpackStatus(jlong status) {
  return {static_cast<kytestore_status_t>(status),
          static_cast<kytestore_status_t>(static_cast<uint64_t>(status) >> 32)};
}

inline kytestore_blob_handle_t* Handle(jlong peer) { return reinterpret_cast<kytestore_blob_handle_t*>(peer); }

// Preserve a pending JVM allocation failure. SDK errors always carry both public status words.
inline bool Check(JNIEnv* env, kytestore_blob_status_t status) {
  if (status.code == KYTESTORE_OK) return true;
  if (env->ExceptionCheck()) return false;
  jclass type = env->FindClass("io/kytestore/BlobException");
  if (!type) return false;
  jmethodID constructor = env->GetMethodID(type, "<init>", "(II)V");
  if (constructor) {
    auto error = static_cast<jthrowable>(env->NewObject(type, constructor, status.code, status.cause_code));
    if (error) env->Throw(error);
  }
  return false;
}
inline jbyteArray NewBytes(JNIEnv* env, const char* data, jsize length) {
  auto bytes = env->NewByteArray(length);
  if (!bytes) return nullptr;
  if (length) env->SetByteArrayRegion(bytes, 0, length, reinterpret_cast<const jbyte*>(data));
  return env->ExceptionCheck() ? nullptr : bytes;
}

// Copy batch inputs before the RPC. Delete each local reference immediately even for 1024-entry batches.
inline bool ReadNames(JNIEnv* env, jobjectArray input, std::vector<std::string>& names, size_t limit) {
  for (size_t i = 0; i < names.size(); ++i) {
    auto name = static_cast<jbyteArray>(env->GetObjectArrayElement(input, i));
    if (!name) return Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    auto size = env->GetArrayLength(name);
    if (static_cast<size_t>(size) > limit) return Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    names[i].resize(size);
    env->GetByteArrayRegion(name, 0, size, reinterpret_cast<jbyte*>(names[i].data()));
    env->DeleteLocalRef(name);
    if (env->ExceptionCheck()) return false;
  }
  return true;
}
inline kytestore_blob_string_view_t View(const std::string& name) { return {name.data(), name.size()}; }
}  // namespace kytestore::jni
