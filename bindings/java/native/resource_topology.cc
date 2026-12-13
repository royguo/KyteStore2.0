#include "kytestore/c/resource_topology.h"

#include <memory>

#include "bridge.h"

using namespace kytestore::jni;

JNIEXPORT jlong JNICALL Java_io_kytestore_Native_readAssignments(JNIEnv* env, jclass, jlong client, jint ns,
                                                                 jbyteArray directory, jobject groups) try {
  Bytes dir(env, directory);
  if (!dir) return 0;
  auto type = env->GetObjectClass(groups);
  if (!type) return 0;
  auto add = env->GetMethodID(type, "add", "([B[J)V");
  if (!add) return 0;
  kytestore_resource_snapshot_t snapshot{};
  if (!Check(env, kytestore_blob_read_assignments(Client(client), {static_cast<uint16_t>(ns), dir.view()}, &snapshot)))
    return 0;
  auto release = kytestore_blob_resource_snapshot_free;
  std::unique_ptr<kytestore_resource_snapshot_t, decltype(release)> guard(&snapshot, release);
  for (size_t i = 0; i < snapshot.group_count; ++i) {
    const auto& group = snapshot.groups[i];
    auto name = NewBytes(env, group.name.data, group.name.size);
    if (!name) return 0;
    auto ids = env->NewLongArray(group.count);
    if (!ids) return 0;
    if (group.count) {
      std::vector<jlong> words(group.resources, group.resources + group.count);
      env->SetLongArrayRegion(ids, 0, words.size(), words.data());
      if (env->ExceptionCheck()) return 0;
    }
    env->CallVoidMethod(groups, add, name, ids);
    env->DeleteLocalRef(name);
    env->DeleteLocalRef(ids);
    if (env->ExceptionCheck()) return 0;
  }
  return snapshot.revision;
} catch (const std::bad_alloc&) {
  Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
  return 0;
}

JNIEXPORT jlong JNICALL Java_io_kytestore_Native_applyAssignments(JNIEnv* env, jclass, jlong client, jint ns,
                                                                  jbyteArray directory, jlong revision,
                                                                  jbyteArray request, jlongArray resources,
                                                                  jobjectArray from, jobjectArray to) try {
  const size_t count = env->GetArrayLength(resources);
  if (!count || count > KYTESTORE_RESOURCE_BATCH_MAX) {
    Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    return 0;
  }
  Bytes dir(env, directory);
  if (!dir) return 0;
  Bytes key(env, request);
  if (!key) return 0;
  std::vector<std::string> previous(count), next(count);
  if (!ReadNames(env, from, previous, KYTESTORE_RESOURCE_NAME_MAX) ||
      !ReadNames(env, to, next, KYTESTORE_RESOURCE_NAME_MAX))
    return 0;
  std::vector<jlong> ids(count);
  env->GetLongArrayRegion(resources, 0, count, ids.data());
  if (env->ExceptionCheck()) return 0;
  std::vector<kytestore_resource_change_t> changes(count);
  for (size_t i = 0; i < count; ++i) {
    changes[i] = {static_cast<uint64_t>(ids[i]), View(previous[i]), View(next[i])};
  }
  uint64_t committed = 0;
  auto status = kytestore_blob_apply_assignments(Client(client), {static_cast<uint16_t>(ns), dir.view()}, revision,
                                                 key.view(), changes.data(), count, &committed);
  return Check(env, status) ? static_cast<jlong>(committed) : 0;
} catch (const std::bad_alloc&) {
  Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
  return 0;
}
