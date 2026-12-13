#pragma once
#include "bridge.h"
#include "kytestore/c/topology.h"

namespace kytestore::jni {
inline kytestore_topology_scope_t Scope(jint ns, const Bytes& group, jint shards) {
  return {static_cast<uint16_t>(ns), group.view(), static_cast<uint16_t>(shards)};
}

class Placement {
 public:
  Placement(JNIEnv* env, jcharArray array)
      : env_(env), array_(array), count_(env->GetArrayLength(array)), ids_(env->GetCharArrayElements(array, nullptr)) {}
  Placement(const Placement&) = delete;
  ~Placement() {
    if (ids_) env_->ReleaseCharArrayElements(array_, ids_, JNI_ABORT);
  }
  explicit operator bool() const { return ids_ != nullptr; }
  kytestore_shard_placement_t Native(jint capabilities) const {
    return {ids_, count_, static_cast<uint8_t>(capabilities)};
  }

 private:
  JNIEnv* env_;       // JVM interface for this caller.
  jcharArray array_;  // Borrowed Java shard IDs.
  size_t count_;      // Number of shard IDs, without a terminator.
  jchar* ids_;        // Unsigned 16-bit values borrowed for this registration.
};

void ImportMembers(JNIEnv* env, jobject output, const kytestore_topology_member_t* members, size_t count,
                   const kytestore_blob_string_view_t* masks);
void ImportSnapshot(JNIEnv* env, jobject output, kytestore_topology_snapshot_t& snapshot);
}  // namespace kytestore::jni
