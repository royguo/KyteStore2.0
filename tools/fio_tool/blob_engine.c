// External fio engine. One job owns a Blob SDK client. fio owns each io_u and its data until the completion is reaped.
#include "common.h"
#include "kytestore/c/blob.h"

struct blob_job {
  kytestore_blob_client_t* client;  // SDK owned by this fio worker.
  pthread_mutex_t lock;             // Protects callback publication and waiter lifetime.
  pthread_cond_t completed;         // Signals a completion or a draining io_u.
  struct io_u** ready;              // Circular completion queue, bounded by fio iodepth.
  struct io_u** events;             // Current getevents batch, read by fio's event callback.
  unsigned depth;                   // Capacity of each array.
  unsigned head;                    // Next completed request to reap.
  unsigned count;                   // Completed requests awaiting getevents.
};
struct blob_file {
  kytestore_blob_handle_t* handle;  // Exclusive writer or shared read view for this open file.
  uint64_t next;                    // Next expected absolute offset for a sequential write submission.
};
struct blob_request {
  struct blob_job* job;                  // Owning job, alive through its last callback.
  struct io_u* io;                       // Borrowed fio descriptor, including data buffer and absolute offset.
  kytestore_blob_append_result_t write;  // Final published Append offset and length.
  size_t bytes;                          // Valid byte count from PRead.
  bool pending;                          // An SDK callback still owns this descriptor.
};
static int blob_init(struct thread_data* td) {
  if (td_trim(td) || td_rw(td) || (td_write(td) && td_random(td)) || td->o.unlink)
    return job_error(td, EINVAL, "supported workloads: read, randread, sequential write");
  const char* seeds = getenv("KYTE_COORDINATOR_ENDPOINTS");
  if (!seeds || !*seeds) return job_error(td, EINVAL, "set KYTE_COORDINATOR_ENDPOINTS");
  kytestore_transport_protocol_t transport_protocol = KYTESTORE_TRANSPORT_TCP;
  const char* value = getenv("KYTE_TRANSPORT_PROTOCOL");
  if (value) {
    if (!strcmp(value, "RDMA"))
      transport_protocol = KYTESTORE_TRANSPORT_RDMA;
    else if (strcmp(value, "TCP"))
      return job_error(td, EINVAL, "KYTE_TRANSPORT_PROTOCOL expects TCP or RDMA");
  }
  struct blob_job* j = calloc(1, sizeof(*j));
  if (!j) return ENOMEM;
  j->depth = td->o.iodepth;
  j->ready = calloc(j->depth, sizeof(*j->ready));
  j->events = calloc(j->depth, sizeof(*j->events));
  int error = ENOMEM;
  if (j->ready && j->events) {
    kytestore_blob_sdk_options_t opts = {.coordinator_endpoints = {seeds, strlen(seeds)}};
    kytestore_blob_io_options_t io = {0};
    kytestore_blob_cache_options_t cache = {0};
    error = fio_status_errno(
        kytestore_blob_client_init_with_transport(opts, io, cache, transport_protocol, &j->client).code);
    if (!error) {
      error = pthread_mutex_init(&j->lock, NULL);
      if (!error) {
        error = pthread_cond_init(&j->completed, NULL);
        if (!error) {
          td->io_ops_data = j;
          return 0;
        }
        pthread_mutex_destroy(&j->lock);
      }
    }
  }
  kytestore_blob_client_release(j->client);
  free(j->events);
  free(j->ready);
  free(j);
  return job_error(td, error, "initialize Blob SDK");
}
static void blob_cleanup(struct thread_data* td) {
  struct blob_job* j = td->io_ops_data;
  if (j) {
    kytestore_blob_client_release(j->client);
    pthread_cond_destroy(&j->completed);
    pthread_mutex_destroy(&j->lock);
    free(j->events);
    free(j->ready);
    free(j);
    td->io_ops_data = NULL;
  }
}
static int blob_open(struct thread_data* td, struct fio_file* f) {
  struct blob_job* j = td->io_ops_data;
  kytestore_blob_id_t id;
  kytestore_blob_stat_t stat;
  kytestore_blob_string_view_t name = {f->file_name, strlen(f->file_name)};
  kytestore_blob_status_t s = kytestore_blob_lookup_id(j->client, name, &id);
  if (!s.code) s = kytestore_blob_stat(j->client, id, &stat);
  if (s.code) return job_error(td, fio_status_errno(s.code), kytestore_status_label(s.code));
  if (f->file_offset < stat.first_valid_offset ||
      (td_write(td) && !td->o.verify_only && f->file_offset != stat.used_size_bytes))
    return job_error(td, EINVAL, "write offset must equal published EOF, reads must start in the retained range");
  const bool writer = td_write(td) && !td->o.verify_only;
  if (!writer && (f->file_offset > stat.used_size_bytes || f->io_size > stat.used_size_bytes - f->file_offset))
    return job_error(td, EINVAL, "read range exceeds published EOF");
  struct blob_file* file = calloc(1, sizeof(*file));
  if (!file) return ENOMEM;
  s = kytestore_blob_open(j->client, id, writer ? KYTESTORE_BLOB_APPEND : KYTESTORE_BLOB_READ_ONLY, &file->handle);
  if (s.code) {
    free(file);
    return job_error(td, fio_status_errno(s.code), kytestore_status_label(s.code));
  }
  // Another writer can close between the first Stat and our Open. Recheck after the exclusive lease is granted.
  if (writer) {
    s = kytestore_blob_stat(j->client, id, &stat);
    if (s.code || f->file_offset != stat.used_size_bytes) {
      kytestore_blob_close(file->handle);
      kytestore_blob_handle_release(file->handle);
      free(file);
      return job_error(td, s.code ? fio_status_errno(s.code) : EINVAL,
                       "published EOF changed before writer acquisition");
    }
  }
  file->next = stat.used_size_bytes;
  f->engine_data = file;
  return 0;
}
static int blob_close(struct thread_data* td, struct fio_file* f) {
  struct blob_file* file = f->engine_data;
  if (!file) return 0;
  kytestore_blob_status_t s = kytestore_blob_close(file->handle);
  kytestore_blob_handle_release(file->handle);
  free(file);
  f->engine_data = NULL;
  return s.code ? job_error(td, fio_status_errno(s.code), kytestore_status_label(s.code)) : 0;
}
static int blob_request_init(struct thread_data* td, struct io_u* io) {
  struct blob_request* r = calloc(1, sizeof(*r));
  if (!r) return ENOMEM;
  r->io = io;
  r->job = td->io_ops_data;
  io->engine_data = r;
  return 0;
}
static void blob_request_free(struct thread_data* td, struct io_u* io) {
  struct blob_request* r = io->engine_data;
  if (!r) return;
  pthread_mutex_lock(&r->job->lock);
  while (r->pending) pthread_cond_wait(&r->job->completed, &r->job->lock);
  pthread_mutex_unlock(&r->job->lock);
  free(r);
  io->engine_data = NULL;
}
static void blob_done(void* opaque, kytestore_blob_status_t status) {
  struct blob_request* r = opaque;
  struct blob_job* j = r->job;
  struct io_u* io = r->io;
  pthread_mutex_lock(&j->lock);
  io->error = fio_status_errno(status.code);
  if (!io->error) {
    if (io->ddir == DDIR_WRITE && (r->write.offset != io->offset || r->write.length != io->xfer_buflen))
      io->error = EIO;
    if (io->ddir == DDIR_READ && r->bytes != io->xfer_buflen) io->error = EIO;
  }
  io->resid = io->error ? io->xfer_buflen : 0;
  j->ready[(j->head + j->count) % j->depth] = io;
  ++j->count;
  r->pending = false;
  pthread_cond_broadcast(&j->completed);
  pthread_mutex_unlock(&j->lock);
}
static enum fio_q_status blob_queue(struct thread_data* td, struct io_u* io) {
  struct blob_file* file = io->file->engine_data;
  struct blob_request* r = io->engine_data;
  kytestore_blob_completion_t cb = {blob_done, r};
  io->error = 0;
  io->resid = 0;
  if (ddir_sync(io->ddir)) {
    uint64_t end;
    io->error = fio_status_errno(kytestore_blob_sync_meta(file->handle, &end).code);
    return FIO_Q_COMPLETED;
  }
  if ((io->ddir != DDIR_READ && io->ddir != DDIR_WRITE) || (io->ddir == DDIR_WRITE && io->offset != file->next)) {
    io->error = EINVAL;
    return FIO_Q_COMPLETED;
  }
  // Completion can run inline. Publish ownership before submission and roll it back only on synchronous rejection.
  pthread_mutex_lock(&r->job->lock);
  r->pending = true;
  pthread_mutex_unlock(&r->job->lock);
  kytestore_blob_status_t s;
  if (io->ddir == DDIR_READ)
    s = kytestore_blob_pread(file->handle, io->offset, io->xfer_buf, io->xfer_buflen, &r->bytes, cb);
  else
    s = kytestore_blob_append(file->handle, io->xfer_buf, io->xfer_buflen, &r->write, cb);
  if (s.code) {
    pthread_mutex_lock(&r->job->lock);
    r->pending = false;
    pthread_mutex_unlock(&r->job->lock);
    io->error = fio_status_errno(s.code);
    io->resid = io->xfer_buflen;
    return FIO_Q_COMPLETED;
  }
  if (io->ddir == DDIR_WRITE) file->next += io->xfer_buflen;
  return FIO_Q_QUEUED;
}
static int blob_events(struct thread_data* td, unsigned min, unsigned max, const struct timespec* timeout) {
  struct blob_job* j = td->io_ops_data;
  struct timespec until;
  if (timeout) {
    clock_gettime(CLOCK_REALTIME, &until);
    until.tv_sec += timeout->tv_sec;
    until.tv_nsec += timeout->tv_nsec;
    if (until.tv_nsec >= 1000000000L) {
      ++until.tv_sec;
      until.tv_nsec -= 1000000000L;
    }
  }
  pthread_mutex_lock(&j->lock);
  while (j->count < min) {
    int e =
        timeout ? pthread_cond_timedwait(&j->completed, &j->lock, &until) : pthread_cond_wait(&j->completed, &j->lock);
    if (e) break;
  }
  unsigned n = j->count < max ? j->count : max;
  for (unsigned i = 0; i < n; ++i) {
    j->events[i] = j->ready[j->head];
    j->head = (j->head + 1) % j->depth;
  }
  j->count -= n;
  pthread_mutex_unlock(&j->lock);
  return n;
}
static struct io_u* blob_event(struct thread_data* td, int event) {
  return ((struct blob_job*)td->io_ops_data)->events[event];
}
static int blob_unlink(struct thread_data* td, struct fio_file* f) {
  return job_error(td, ENOTSUP, "use blob_tool for deletion");
}
struct ioengine_ops ioengine = {
    .name = "kytestore_blob",
    .version = FIO_IOOPS_VERSION,
    .flags = FIO_DISKLESSIO | FIO_NOEXTEND | FIO_NODISKUTIL | FIO_NOFILEHASH | FIO_NO_OFFLOAD,
    .init = blob_init,
    .cleanup = blob_cleanup,
    .get_file_size = object_size,
    .open_file = blob_open,
    .close_file = blob_close,
    .queue = blob_queue,
    .getevents = blob_events,
    .event = blob_event,
    .io_u_init = blob_request_init,
    .io_u_free = blob_request_free,
    .unlink_file = blob_unlink};
