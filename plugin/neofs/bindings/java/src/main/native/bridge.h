#pragma once

#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "io_kytestore_neofs_Native.h"
#include "neofs/c/hdfs.h"
#include "neofs/c/sdk.h"

#define NEOFS_JNI(name) Java_io_kytestore_neofs_Native_##name

namespace neofs::jni {
// Throw only inside Invoke. Capture the thread-local details before a stream destructor calls the C ABI again.
struct Failure {
  neofs_status_t status;  // Operation result at the C boundary.
  neofs_status_t cause;   // Underlying failure, OK when the native call supplied none.
  std::string message;    // Owned UTF-8 diagnostic.
};
struct Pending {};
inline void Check(neofs_status_t code) {
  if (code != KYTESTORE_OK) throw Failure{code, neofs_last_cause(), neofs_last_error()};
}
inline void Require(bool ok) {
  if (!ok) throw std::invalid_argument("Invalid NeoFS JNI argument");
}
inline void CheckJava(JNIEnv* env) {
  if (env->ExceptionCheck()) throw Pending{};
}
inline jbyteArray Bytes(JNIEnv* env, const char* text) {
  auto n = static_cast<jsize>(std::strlen(text));
  auto bytes = env->NewByteArray(n);
  if (bytes) env->SetByteArrayRegion(bytes, 0, n, reinterpret_cast<const jbyte*>(text));
  return bytes;
}
inline void Raise(JNIEnv* env, const char* type, const char* message) {
  if (!env->ExceptionCheck()) {
    if (auto c = env->FindClass(type)) env->ThrowNew(c, message);
  }
}
template <typename F>
auto Invoke(JNIEnv* env, jclass owner, F body) noexcept -> decltype(body()) {
  try {
    return body();
  } catch (const Failure& error) {
    auto fail = env->GetStaticMethodID(owner, "fail", "(Ljava/lang/String;Ljava/lang/String;[B)V");
    if (fail) {
      auto status = env->NewStringUTF(kytestore_status_label(error.status));
      auto cause = status ? env->NewStringUTF(kytestore_status_label(error.cause)) : nullptr;
      auto message = cause ? Bytes(env, error.message.c_str()) : nullptr;
      if (!env->ExceptionCheck()) env->CallStaticVoidMethod(owner, fail, status, cause, message);
    }
  } catch (Pending&) {
    // Keep the pending JVM exception.
  } catch (const std::bad_alloc&) {
    Raise(env, "java/lang/OutOfMemoryError", "NeoFS JNI allocation failed");
  } catch (const std::invalid_argument&) {
    Raise(env, "java/lang/IllegalArgumentException", "Invalid NeoFS JNI argument");
  } catch (...) {
    Raise(env, "java/io/IOException", "Unexpected NeoFS JNI failure");
  }
  return decltype(body())();
}
template <typename T>
T* Handle(jlong pointer) {
  Require(pointer != 0);
  return reinterpret_cast<T*>(pointer);
}
inline neofs_client_t* Client(jlong pointer) { return Handle<neofs_client_t>(pointer); }
inline std::string Text(JNIEnv* env, jbyteArray data) {
  Require(data);
  auto n = env->GetArrayLength(data);
  std::string text(n, '\0');
  env->GetByteArrayRegion(data, 0, n, reinterpret_cast<jbyte*>(text.data()));
  CheckJava(env);
  Require(text.find('\0') == std::string::npos);
  return text;
}
inline jlongArray Longs(JNIEnv* env, std::initializer_list<uint64_t> values) {
  std::vector<jlong> data(values.begin(), values.end());
  auto result = env->NewLongArray(data.size());
  if (result) env->SetLongArrayRegion(result, 0, data.size(), data.data());
  return result;
}
}  // namespace neofs::jni
