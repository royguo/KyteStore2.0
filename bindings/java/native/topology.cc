#include "topology.h"

namespace kytestore::jni {
static bool LoadTicket(JNIEnv* env, jbyteArray incarnation, jlongArray fields, kytestore_topology_ticket_t& ticket) {
  // The final NUL remains in the zero-initialized native ticket. No native struct padding crosses JNI.
  env->GetByteArrayRegion(incarnation, 0, sizeof(ticket.incarnation) - 1, reinterpret_cast<jbyte*>(ticket.incarnation));
  if (env->ExceptionCheck()) return false;
  jlong words[4];
  env->GetLongArrayRegion(fields, 0, 4, words);
  if (env->ExceptionCheck()) return false;
  ticket.sdk_id = words[0];
  ticket.sequence = words[1];
  ticket.shard_id = words[2];
  ticket.remaining_ms = words[3];
  return true;
}
static void StoreTicket(JNIEnv* env, jlongArray fields, const kytestore_topology_ticket_t& ticket) {
  const jlong words[] = {static_cast<jlong>(ticket.sdk_id), static_cast<jlong>(ticket.sequence), ticket.shard_id,
                         ticket.remaining_ms};
  env->SetLongArrayRegion(fields, 0, 4, words);
}
void ImportMembers(JNIEnv* env, jobject output, const kytestore_topology_member_t* members, size_t count,
                   const kytestore_blob_string_view_t* masks) {
  auto type = env->GetObjectClass(output);
  if (!type) return;
  auto add = env->GetMethodID(type, "add", "(JIIIZI[B)V");
  if (!add) return;
  for (size_t i = 0; i < count; ++i) {
    const auto& m = members[i];
    jbyteArray mask = nullptr;
    if (masks && masks[i].size) {
      mask = NewBytes(env, masks[i].data, masks[i].size);
      if (!mask) return;
    }
    env->CallVoidMethod(output, add, static_cast<jlong>(m.sdk_id), static_cast<jint>(m.ipv4), m.port, m.shard_id,
                        m.read_only, m.capabilities, mask);
    if (mask) env->DeleteLocalRef(mask);
    if (env->ExceptionCheck()) return;
  }
}
void ImportSnapshot(JNIEnv* env, jobject output, kytestore_topology_snapshot_t& snapshot) {
  ImportMembers(env, output, snapshot.members, snapshot.count, snapshot.shard_masks);
  kytestore_blob_topology_snapshot_free(&snapshot);
}
}  // namespace kytestore::jni

using namespace kytestore::jni;

JNIEXPORT void JNICALL Java_io_kytestore_Native_join(JNIEnv* env, jclass, jlong client, jint ns, jbyteArray group,
                                                     jint shards, jint ipv4, jint port, jboolean read_only, jint ttl,
                                                     jcharArray ids, jint capabilities, jbyteArray incarnation,
                                                     jlongArray fields) {
  Bytes name(env, group);
  if (!name) return;
  Placement placement(env, ids);
  kytestore_topology_ticket_t ticket{};
  if (!placement || !LoadTicket(env, incarnation, fields, ticket)) return;
  auto status = kytestore_blob_topology_join(Client(client), Scope(ns, name, shards), ipv4, port, read_only, ttl,
                                             placement.Native(capabilities), &ticket);
  // Coordinator may have accepted a join whose reply was lost. Keep the nonce on failure for an idempotent retry.
  env->SetByteArrayRegion(incarnation, 0, sizeof(ticket.incarnation) - 1,
                          reinterpret_cast<const jbyte*>(ticket.incarnation));
  if (!env->ExceptionCheck() && Check(env, status)) StoreTicket(env, fields, ticket);
}

JNIEXPORT void JNICALL Java_io_kytestore_Native_updateTicket(JNIEnv* env, jclass, jlong client, jint ns,
                                                             jbyteArray group, jint shards, jbyteArray incarnation,
                                                             jlongArray fields, jboolean leave) {
  Bytes name(env, group);
  kytestore_topology_ticket_t ticket{};
  if (!name || !LoadTicket(env, incarnation, fields, ticket)) return;
  auto scope = Scope(ns, name, shards);
  if (leave)
    Check(env, kytestore_blob_topology_leave(Client(client), scope, &ticket));
  else if (Check(env, kytestore_blob_topology_renew(Client(client), scope, &ticket)))
    StoreTicket(env, fields, ticket);
}

JNIEXPORT void JNICALL Java_io_kytestore_Native_listTopology(JNIEnv* env, jclass, jlong client, jint ns,
                                                             jbyteArray group, jint shards, jobject output) {
  Bytes name(env, group);
  if (!name) return;
  kytestore_topology_snapshot_t snapshot{};
  if (Check(env, kytestore_blob_topology_list(Client(client), Scope(ns, name, shards), &snapshot))) {
    ImportSnapshot(env, output, snapshot);
  }
}
