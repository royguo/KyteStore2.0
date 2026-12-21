#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <unordered_map>

namespace kytestore::client {
// One instance per bound disk. Its owner serializes transitions. The queue borrows admitted requests until
// selection or cancellation and owns no clocks, payloads, locks, sockets or callbacks.
template <class Request>
class ChunkRpcQueue {
 public:
  struct Link {
    Request* prev = nullptr;  // Previous pending request of this Chunk and operation class.
    Request* next = nullptr;  // Next pending request of this Chunk and operation class.
    uint64_t run = 0;         // Admission run separated by an opposite operation on the same Chunk.
    bool write = false;       // A mutation occupies the Chunk's exclusive writer until FinishWrite.
  };
  static constexpr size_t kLookahead = 16;
  ChunkRpcQueue() = default;
  ChunkRpcQueue(const ChunkRpcQueue&) = delete;
  ChunkRpcQueue& operator=(const ChunkRpcQueue&) = delete;

  void Push(Request& r, bool write) {
    auto& c = chunks_[r.id];  // The only potentially allocating queue operation.
    c.id = r.id;
    auto& list = write ? c.writes : c.reads;
    if (!c.reads.first && !c.writes.first && !c.writing) c.prefer_write = write;
    if (write != c.last_write) ++c.run;
    c.last_write = write;
    r.link = {list.last, nullptr, c.run, write};
    if (list.last)
      list.last->link.next = &r;
    else
      list.first = &r;
    list.last = &r;
    ++size_;
    Update(c);
  }

  // Inspect the next dispatchable request without claiming its Chunk or changing the round-robin order.
  // Expired heads leave the queue before notification. The caller may immediately release them.
  template <class Time, class Expire>
  Request* Ready(Time now, Expire expire) {
    while (head_) {
      auto& c = *head_;
      Request* first = c.reads.first;
      if (!c.writing && c.writes.first && (!first || c.prefer_write)) first = c.writes.first;
      if (first->deadline > now) return first;
      Unready(c);
      Detach(first->link.write ? c.writes : c.reads, *first);
      Update(c);
      expire(*first);
    }
    return nullptr;
  }

  // Take one physical batch per turn. Even a continuously replenished Chunk goes behind its peers.
  template <class Time, class Compatible, class Expire>
  size_t Take(Time now, std::span<Request*> out, Compatible compatible, Expire expire) {
    if (out.empty()) return 0;
    auto* first = Ready(now, expire);
    if (!first) return 0;
    auto& c = *head_;
    auto& list = first->link.write ? c.writes : c.reads;
    Unready(c);
    const bool write = first->link.write;
    out[0] = first;
    size_t n = 1;
    if (list.first->link.next && out.size() > 1) {
      size_t total = first->length;
      if (write) {
        for (auto* p = first->link.next; p && n < out.size() && p->link.run == first->link.run; p = p->link.next) {
          if (p->deadline <= now || !Adjacent(first->offset, total, p->offset) || !compatible(*first, *p, total)) break;
          out[n++] = p;
          total += p->length;
        }
      } else {
        std::array<Request*, kLookahead> nearby;
        size_t used = 0;
        for (auto* p = first; p && used < nearby.size() && p->link.run == first->link.run; p = p->link.next)
          nearby[used++] = p;
        std::sort(nearby.begin(), nearby.begin() + used, [](auto* a, auto* b) { return a->offset < b->offset; });
        const size_t anchor = std::find(nearby.begin(), nearby.begin() + used, first) - nearby.begin();
        size_t lo = anchor, hi = anchor + 1;
        while (lo && hi - lo < out.size()) {
          auto* p = nearby[lo - 1];
          if (!Adjacent(p->offset, p->length, nearby[lo]->offset) || p->deadline <= now ||
              !compatible(*first, *p, total))
            break;
          total += p->length;
          --lo;
        }
        while (hi < used && hi - lo < out.size()) {
          auto* p = nearby[hi];
          if (!Adjacent(nearby[hi - 1]->offset, nearby[hi - 1]->length, p->offset) || p->deadline <= now ||
              !compatible(*first, *p, total))
            break;
          total += p->length;
          ++hi;
        }
        n = hi - lo;
        std::copy_n(nearby.begin() + lo, n, out.begin());
      }
    }
    for (auto* p : out.first(n)) Detach(list, *p);
    c.writing |= write;
    c.prefer_write = !write;
    Update(c);
    return n;
  }

  // Borrow at most one ready read per other Chunk. Preserve each writer turn, leave incompatible
  // requests in place and stop at the original tail, even if a selected Chunk becomes ready again.
  template <class Time, class Offer>
  size_t GatherReads(Time now, std::span<Request*> out, Offer offer) {
    size_t count = 0, checked = 0;
    auto* tail = last_;
    for (auto* c = head_; c && count < out.size() && checked++ < kLookahead;) {
      auto* next = c == tail ? nullptr : c->next;
      auto* head = c->reads.first;
      if (head && head->deadline > now && (c->writing || !c->writes.first || !c->prefer_write) && offer(*head)) {
        Unready(*c);
        Detach(c->reads, *head);
        c->prefer_write = true;
        Update(*c);
        out[count++] = head;
      }
      c = next;
    }
    return count;
  }

  void Cancel(Request& r) {
    auto& c = chunks_.at(r.id);
    Detach(r.link.write ? c.writes : c.reads, r);
    Update(c);
  }
  void FinishWrite(uint64_t id) {
    auto& c = chunks_.at(id);
    c.writing = false;
    Update(c);
  }
  size_t Size() const noexcept { return size_; }
  template <class Visit>
  void VisitPending(Visit visit) const {
    for (const auto& [id, c] : chunks_) {
      for (auto* r = c.reads.first; r; r = r->link.next) visit(*r, false);
      for (auto* r = c.writes.first; r; r = r->link.next) visit(*r, c.writing);
    }
  }
  template <class Visit>
  void Drain(Visit visit) {
    for (auto it = chunks_.begin(); it != chunks_.end();) {
      auto& c = it->second;
      for (auto* list : {&c.reads, &c.writes}) {
        while (auto* r = list->first) {
          Detach(*list, *r);
          visit(*r);
        }
      }
      Unready(c);
      if (c.writing)
        ++it;
      else
        it = chunks_.erase(it);
    }
  }

 private:
  static bool Adjacent(uint64_t offset, size_t length, uint64_t next) {
    return next >= offset && next - offset == length;
  }
  struct List {
    Request* first = nullptr;  // Oldest pending request.
    Request* last = nullptr;   // Newest pending request.
  };
  struct Chunk {
    uint64_t id = 0;            // Disk-local scheduling key.
    uint64_t run = 0;           // Requests with the same run may be coalesced.
    bool last_write = false;    // Class of the most recent admission.
    List reads, writes;         // Pending reads and mutations in arrival order within each class.
    Chunk* prev = nullptr;      // Previous ready Chunk.
    Chunk* next = nullptr;      // Next ready Chunk.
    bool ready = false;         // The Chunk is represented in the ready ring.
    bool writing = false;       // A mutation has been dispatched.
    bool prefer_write = false;  // Class to select at the next mixed turn.
  };
  void Detach(List& q, Request& r) noexcept {
    if (r.link.prev)
      r.link.prev->link.next = r.link.next;
    else
      q.first = r.link.next;
    if (r.link.next)
      r.link.next->link.prev = r.link.prev;
    else
      q.last = r.link.prev;
    --size_;
  }
  void Unready(Chunk& c) noexcept {
    if (!c.ready) return;
    if (c.prev)
      c.prev->next = c.next;
    else
      head_ = c.next;
    if (c.next)
      c.next->prev = c.prev;
    else
      last_ = c.prev;
    c.prev = c.next = nullptr;
    c.ready = false;
  }
  void Update(Chunk& c) {
    if (c.reads.first || (!c.writing && c.writes.first)) {
      if (!c.ready) {
        c.ready = true;
        c.prev = last_;
        if (last_)
          last_->next = &c;
        else
          head_ = &c;
        last_ = &c;
      }
    } else {
      Unready(c);
      if (!c.writing && chunks_.size() > 1) chunks_.erase(c.id);
    }
  }
  std::unordered_map<uint64_t, Chunk> chunks_;
  Chunk* head_ = nullptr;
  Chunk* last_ = nullptr;
  size_t size_ = 0;
};
}  // namespace kytestore::client
