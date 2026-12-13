#include "kytestore/c/lease.h"

#include "bridge.h"

namespace kytestore::jni {
static void StoreLease(jlong* words, const kytestore_lease_state_t& state) {
  words[0] = state.owner;
  words[1] = state.fence;
  words[2] = state.expires_us;
  words[3] = state.head.high;
  words[4] = state.head.low;
}
}  // namespace kytestore::jni
using namespace kytestore::jni;

JNIEXPORT void JNICALL Java_io_kytestore_Native_changeLease(JNIEnv* env, jclass, jlong client, jint ns,
                                                            jbyteArray resource, jint action, jlong owner, jlong fence,
                                                            jint ttl, jlong high, jlong low, jlongArray result) {
  Bytes name(env, resource);
  if (!name) return;
  kytestore_lease_state_t state{};
  auto status = action == 0 ? kytestore_blob_inspect_lease(Client(client), ns, name.view(), &state)
                            : kytestore_blob_change_lease(Client(client), ns, name.view(),
                                                          static_cast<kytestore_lease_action_t>(action), owner, fence,
                                                          ttl, Id(high, low), &state);
  if (!Check(env, status)) return;
  jlong words[5];
  StoreLease(words, state);
  env->SetLongArrayRegion(result, 0, 5, words);
}

JNIEXPORT void JNICALL Java_io_kytestore_Native_batchRenewLeases(JNIEnv* env, jclass, jlong client, jint ns,
                                                                 jobjectArray resources, jlongArray grants, jint ttl,
                                                                 jint timeout, jlongArray results) try {
  const size_t count = env->GetArrayLength(resources);
  if (!count || count > KYTESTORE_LEASE_RENEW_BATCH_MAX || timeout <= 0) {
    Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    return;
  }
  std::vector<std::string> names(count);
  if (!ReadNames(env, resources, names, KYTESTORE_BLOB_NAME_MAX_BYTES)) return;
  std::vector<jlong> input(2 * count), output(6 * count);
  env->GetLongArrayRegion(grants, 0, input.size(), input.data());
  if (env->ExceptionCheck()) return;
  std::vector<kytestore_lease_renewal_t> requests(count);
  std::vector<kytestore_lease_renewal_result_t> out(count);
  for (size_t i = 0; i < count; ++i) {
    requests[i] = {View(names[i]), static_cast<uint64_t>(input[2 * i]), static_cast<uint64_t>(input[2 * i + 1])};
  }
  // The RPC status controls the whole batch. An individual CONFLICT must still reach its own caller.
  if (!Check(env,
             kytestore_blob_batch_renew_leases(Client(client), ns, requests.data(), count, ttl, timeout, out.data())))
    return;
  for (size_t i = 0; i < count; ++i) {
    output[6 * i] = out[i].code;
    StoreLease(&output[6 * i + 1], out[i].state);
  }
  env->SetLongArrayRegion(results, 0, output.size(), output.data());
} catch (const std::bad_alloc&) {
  Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
}

JNIEXPORT void JNICALL Java_io_kytestore_Native_leaseHeads(JNIEnv* env, jclass, jlong client, jint ns,
                                                           jbyteArray resource, jlong owner, jlong fence,
                                                           jbyteArray directory, jlongArray slots, jlong high,
                                                           jlong low, jlongArray results) try {
  const size_t count = env->GetArrayLength(slots);
  if (!count || count > KYTESTORE_LEASE_HEAD_BATCH_MAX) {
    Check(env, {KYTESTORE_INVALID_ARGUMENT, 0});
    return;
  }
  Bytes dir(env, directory);
  if (!dir) return;
  std::vector<jlong> words(count * 2);
  env->GetLongArrayRegion(slots, 0, count, words.data());
  if (env->ExceptionCheck()) return;
  std::vector<uint64_t> ids(words.begin(), words.begin() + count);
  std::vector<kytestore_blob_id_t> heads(count);
  if (resource) {
    Bytes name(env, resource);
    if (!name ||
        !Check(env, kytestore_blob_change_lease_heads(Client(client), ns, name.view(), owner, fence, dir.view(),
                                                      ids.data(), count, Id(high, low), heads.data())))
      return;
  } else if (!Check(env, kytestore_blob_inspect_lease_heads(Client(client), ns, dir.view(), ids.data(), count,
                                                            heads.data()))) {
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    words[2 * i] = heads[i].high;
    words[2 * i + 1] = heads[i].low;
  }
  env->SetLongArrayRegion(results, 0, words.size(), words.data());
} catch (const std::bad_alloc&) {
  Check(env, {KYTESTORE_OUT_OF_MEMORY, 0});
}
