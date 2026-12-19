#include <algorithm>

#include "bridge.h"

namespace neofs::jni {
static auto* Input(jlong ptr) { return Handle<neofs_hdfs_input_stream_t>(ptr); }
static auto* Output(jlong ptr) { return Handle<neofs_hdfs_output_stream_t>(ptr); }

// A direct buffer stays reachable through the JNI arguments until the C call returns.
// Never hold a pinned JVM array across the SDK's blocking network or storage operations.
class Destination {
 public:
  Destination(JNIEnv* env, jclass bytes, jobject target, jint start, jint length) : start_(start) {
    Require(target && start >= 0 && length > 0);
    const jlong end = static_cast<jlong>(start) + length;
    if (env->IsInstanceOf(target, bytes)) {
      array_ = static_cast<jbyteArray>(target);
      Require(end <= env->GetArrayLength(array_));
      scratch_ = std::make_unique_for_overwrite<jbyte[]>(length);
      buffer_ = scratch_.get();
    } else {
      Require(end <= env->GetDirectBufferCapacity(target));
      auto* base = static_cast<jbyte*>(env->GetDirectBufferAddress(target));
      Require(base);
      buffer_ = base + start;
    }
  }
  jbyte* Data() const { return buffer_; }
  void Publish(JNIEnv* env, jint length) const {
    if (array_ && length) {
      env->SetByteArrayRegion(array_, start_, length, buffer_);
      CheckJava(env);
    }
  }

 private:
  jint start_;                        // First writable byte in the original target.
  jbyteArray array_ = nullptr;        // Borrowed JVM array, absent for direct buffers.
  std::unique_ptr<jbyte[]> scratch_;  // Owned staging for a movable JVM array.
  jbyte* buffer_;                     // C destination, valid until publication finishes.
};
static jclass BytesClass(JNIEnv* env) {
  auto bytes = env->FindClass("[B");
  CheckJava(env);
  return bytes;
}
}  // namespace neofs::jni

using namespace neofs::jni;
extern "C" {
JNIEXPORT jlong JNICALL NEOFS_JNI(openWithHint)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jint hint) {
  return Invoke(env, cls, [&] {
    neofs_hdfs_input_stream_t* in = nullptr;
    Require(hint > 0);
    Check(neofs_hdfs_open_with_hint(Client(ptr), Text(env, path).c_str(), hint, &in));
    return reinterpret_cast<jlong>(in);
  });
}
JNIEXPORT jlong JNICALL NEOFS_JNI(create)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path, jboolean replace,
                                          jboolean recursive) {
  return Invoke(env, cls, [&] {
    neofs_hdfs_output_stream_t* out = nullptr;
    auto fn = recursive ? neofs_hdfs_create_with_overwrite : neofs_hdfs_create_non_recursive;
    Check(fn(Client(ptr), Text(env, path).c_str(), replace, &out));
    return reinterpret_cast<jlong>(out);
  });
}
JNIEXPORT jlong JNICALL NEOFS_JNI(append)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray path) {
  return Invoke(env, cls, [&] {
    neofs_hdfs_output_stream_t* out = nullptr;
    Check(neofs_hdfs_append(Client(ptr), Text(env, path).c_str(), &out));
    return reinterpret_cast<jlong>(out);
  });
}
JNIEXPORT void JNICALL NEOFS_JNI(writeBuffered)(JNIEnv* env, jclass cls, jlong ptr, jbyteArray bytes, jint start,
                                                jint length) {
  Invoke(env, cls, [&] {
    Require(bytes && start >= 0 && length > 0 && start <= env->GetArrayLength(bytes) - length);
    // Keep the Java array unpinned while the SDK may block on IO. Only
    // allocate a bounded transfer buffer for calls larger than one block.
    constexpr jint window = 1 << 20;
    jbyte local[4096];
    std::unique_ptr<jbyte[]> storage;
    if (length > static_cast<jint>(sizeof(local))) {
      storage = std::make_unique_for_overwrite<jbyte[]>(std::min(length, window));
    }
    auto* data = storage ? storage.get() : local;
    while (length > 0) {
      auto n = std::min(length, window);
      env->GetByteArrayRegion(bytes, start, n, data);
      CheckJava(env);
      Check(neofs_hdfs_write_buffered(Output(ptr), {data, static_cast<size_t>(n)}));
      start += n;
      length -= n;
    }
  });
}
JNIEXPORT jlong JNICALL NEOFS_JNI(outputPosition)(JNIEnv* env, jclass cls, jlong ptr) {
  return Invoke(env, cls, [&]() -> jlong {
    uint64_t pos;
    Check(neofs_hdfs_output_get_pos(Output(ptr), &pos));
    return pos;
  });
}
JNIEXPORT void JNICALL NEOFS_JNI(flush)(JNIEnv* env, jclass cls, jlong ptr) {
  Invoke(env, cls, [&] { Check(neofs_hdfs_flush(Output(ptr))); });
}
JNIEXPORT void JNICALL NEOFS_JNI(hflush)(JNIEnv* env, jclass cls, jlong ptr) {
  Invoke(env, cls, [&] { Check(neofs_hdfs_hflush(Output(ptr))); });
}
JNIEXPORT void JNICALL NEOFS_JNI(hsync)(JNIEnv* env, jclass cls, jlong ptr) {
  Invoke(env, cls, [&] { Check(neofs_hdfs_hsync(Output(ptr))); });
}
JNIEXPORT void JNICALL NEOFS_JNI(seek)(JNIEnv* env, jclass cls, jlong ptr, jlong pos) {
  Invoke(env, cls, [&] {
    Require(pos >= 0);
    Check(neofs_hdfs_seek(Input(ptr), pos));
  });
}
JNIEXPORT jlong JNICALL NEOFS_JNI(skip)(JNIEnv* env, jclass cls, jlong ptr, jlong count) {
  return Invoke(env, cls, [&]() -> jlong {
    uint64_t n;
    Check(neofs_hdfs_skip(Input(ptr), count, &n));
    return n;
  });
}
JNIEXPORT jlong JNICALL NEOFS_JNI(position)(JNIEnv* env, jclass cls, jlong ptr) {
  return Invoke(env, cls, [&]() -> jlong {
    uint64_t pos;
    Check(neofs_hdfs_input_get_pos(Input(ptr), &pos));
    return pos;
  });
}
JNIEXPORT jlong JNICALL NEOFS_JNI(available)(JNIEnv* env, jclass cls, jlong ptr) {
  return Invoke(env, cls, [&]() -> jlong {
    uint64_t remaining;
    Check(neofs_hdfs_available(Input(ptr), &remaining));
    return remaining;
  });
}
JNIEXPORT jlong JNICALL NEOFS_JNI(visibleLength)(JNIEnv* env, jclass cls, jlong ptr) {
  return Invoke(env, cls, [&]() -> jlong {
    uint64_t n;
    Check(neofs_hdfs_get_visible_length(Input(ptr), &n));
    return n;
  });
}
JNIEXPORT jint JNICALL NEOFS_JNI(read)(JNIEnv* env, jclass cls, jlong ptr, jlong pos, jobject target, jint start,
                                       jint length, jboolean exact) {
  return Invoke(env, cls, [&]() -> jint {
    Require(pos >= (exact ? 0 : -1));
    auto* in = Input(ptr);
    Destination dst(env, BytesClass(env), target, start, length);
    size_t n = length;
    if (exact)
      Check(neofs_hdfs_read_fully(in, pos, dst.Data(), length));
    else if (pos >= 0)
      Check(neofs_hdfs_pread(in, pos, dst.Data(), length, &n));
    else
      Check(neofs_hdfs_read(in, dst.Data(), length, &n));
    dst.Publish(env, n);
    return n ? static_cast<jint>(n) : -1;
  });
}
JNIEXPORT void JNICALL NEOFS_JNI(readBatch)(JNIEnv* env, jclass cls, jlong ptr, jlongArray offsets,
                                            jobjectArray targets, jintArray bounds) {
  Invoke(env, cls, [&] {
    Require(offsets && targets && bounds);
    int n = env->GetArrayLength(offsets);
    Require(n > 0 && n <= 4096 && env->GetArrayLength(targets) == n && env->GetArrayLength(bounds) == 2 * n);
    if (env->EnsureLocalCapacity(n + 2) < 0) throw Pending{};
    auto bytes = BytesClass(env);
    std::vector<jlong> positions(n);
    std::vector<jint> slices(2 * n);
    env->GetLongArrayRegion(offsets, 0, n, positions.data());
    CheckJava(env);
    env->GetIntArrayRegion(bounds, 0, 2 * n, slices.data());
    CheckJava(env);
    std::vector<Destination> dest;
    std::vector<neofs_read_range_t> requests;
    dest.reserve(n);
    requests.reserve(n);
    for (int i = 0; i < n; ++i) {
      auto target = env->GetObjectArrayElement(targets, i);
      CheckJava(env);
      auto size = slices[2 * i + 1];
      Require(positions[i] >= 0);
      dest.emplace_back(env, bytes, target, slices[2 * i], size);
      requests.push_back({static_cast<uint64_t>(positions[i]), static_cast<uint32_t>(size), dest.back().Data()});
    }
    Check(neofs_hdfs_read_vectored(Input(ptr), requests.data(), requests.size()));
    for (int i = 0; i < n; ++i) dest[i].Publish(env, requests[i].length);
  });
}
}
