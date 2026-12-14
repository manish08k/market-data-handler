// pipeline.hpp - multi-threaded handler: 1 producer (socket / parser) -> N book shards via lock-free SPSC rings.
//
//  * Sharding key = ITCH "stock locate". Every order message (A F E C X D U) carries it in its header, so the producer
//    routes with ONE table lookup, no shared order table, no cross-shard lookups, no locks. Per-symbol order is preserved
//    (a symbol always maps to one shard, rings are FIFO), so the final book is identical to the single-threaded result.
//  * Rings: power-of-two arrays of 64-byte slots {rx timestamp, len, <=55 bytes of message}; the producer publishes in
//    batches of 32 (one release store), the consumer publishes its head per 64 messages; producer/consumer indices and their
//    cached copies live on separate cache lines (no false sharing). acquire/release only (correct on x86 and ARM).
//  * Backpressure: a full ring stalls the producer (counted), never drops.
#pragma once
#include "book.hpp"
#include "hist.hpp"
#include <atomic>
#include <memory>
#include <thread>
#include <vector>
namespace fh {
struct alignas(64) Slot64 { u64 rx_ns; u8 len; u8 data[55]; };
static_assert(sizeof(Slot64) == 64);

class SpscRing {
public:
  explicit SpscRing(u32 slots) : N(slots), mask(slots - 1) { buf = (Slot64*)alloc_prefault(sizeof(Slot64) * slots); }
  ~SpscRing() { free_region(buf, sizeof(Slot64) * N); }
  SpscRing(const SpscRing&) = delete; SpscRing& operator=(const SpscRing&) = delete;
  // producer
  FH_INLINE Slot64* claim() {
    if (UNLIKELY(ptail_ - phead_ >= N)) { phead_ = head_.load(std::memory_order_acquire); if (ptail_ - phead_ >= N) return nullptr; }
    return &buf[ptail_ & mask];
  }
  FH_INLINE void commit() { ++ptail_; if (++pending_ >= 32) publish(); }
  FH_INLINE void publish() { if (pending_) { tail_.store(ptail_, std::memory_order_release); pending_ = 0; } }
  // consumer
  FH_INLINE u64 tail_acquire() const { return tail_.load(std::memory_order_acquire); }
  FH_INLINE void head_release(u64 h) { head_.store(h, std::memory_order_release); }
  Slot64* buf; u32 N, mask;
  u64 chead = 0;                                                    // consumer-private
private:
  alignas(64) std::atomic<u64> tail_{0};
  alignas(64) std::atomic<u64> head_{0};
  alignas(64) u64 ptail_ = 0, phead_ = 0; u32 pending_ = 0;         // producer-private
};

template <class Lis = NullListener>
struct Shard {
  using Book = BookBuilderT<Lis>;
  Shard(size_t cap, size_t arena, u32 slots, u32 sample_mask) : book(cap, arena), ring(slots), smask(sample_mask) {}
  void run(int cpu) {
#ifdef FH_HAVE_AFFINITY
    if (cpu >= 0) { cpu_set_t s; CPU_ZERO(&s); CPU_SET(cpu, &s); pthread_setaffinity_np(pthread_self(), sizeof s, &s); }
#else
    (void)cpu;
#endif
    u32 idle = 0, n = 0;
    for (;;) {
      u64 t = ring.tail_acquire();
      if (t == ring.chead) {
        if (done.load(std::memory_order_acquire)) { t = ring.tail_acquire(); if (t == ring.chead) break; else continue; }
        if (++idle < 200) FH_PAUSE(); else { std::this_thread::yield(); }
        continue;
      }
      idle = 0;
      while (ring.chead < t) {
        const Slot64& s = ring.buf[ring.chead & ring.mask];
        itch::dispatch<Book, true>(s.data, s.len, book, st); ++applied;
        if (s.rx_ns && ((++n) & smask) == 0) hist.add(real_ns() - s.rx_ns);
        if ((++ring.chead & 63) == 0) ring.head_release(ring.chead);
      }
      ring.head_release(ring.chead);
    }
    ring.head_release(ring.chead);
  }
  Book book; SpscRing ring; itch::ParseStats st; LatHist hist; u64 applied = 0; u32 smask;
  std::atomic<bool> done{false}; std::thread th;
};

template <class Lis = NullListener>
class Pipeline {
public:
  using ShardT = Shard<Lis>;
  Pipeline(int S, size_t cap_total, size_t arena_total, u32 ring_slots = 1u << 16, bool pin = true, u32 sample_mask = 7) : S_(S) {
    size_t cap = std::max<size_t>(1u << 18, cap_total * 5 / (4 * (size_t)S)), arena = std::max<size_t>(32u << 20, arena_total * 2 / (size_t)S);
    for (int i = 0; i < S; ++i) sh_.emplace_back(new ShardT(cap, arena, ring_slots, sample_mask));
    for (u32 l = 0; l < 65536; ++l) shard_of_[l] = (u8)(l % (u32)S);
    int ncpu = (int)std::thread::hardware_concurrency(); pin_ = pin && ncpu >= S + 1;
    for (int i = 0; i < S; ++i) { ShardT* s = sh_[i].get(); int cpu = pin_ ? i + 1 : -1; s->th = std::thread([s, cpu] { s->run(cpu); }); }
  }
  ~Pipeline() { finish(); }
  // producer thread only. m = ITCH message (type byte first)
  FH_INLINE void feed(const u8* m, u32 len, u64 rx_ns) {
    if (UNLIKELY(len > 55 || len < 3)) { ++bad_len; return; }
    SpscRing& r = sh_[shard_of_[ld16(m + 1)]]->ring;
    Slot64* sl = r.claim();
    while (UNLIKELY(!sl)) { r.publish(); ++full_stalls; std::this_thread::yield(); sl = r.claim(); }
    sl->rx_ns = rx_ns; sl->len = (u8)len; memcpy(sl->data, m, len); r.commit();
  }
  void flush() { for (auto& s : sh_) s->ring.publish(); }
  void finish() { if (finished_) return; finished_ = true; flush(); for (auto& s : sh_) s->done.store(true, std::memory_order_release); for (auto& s : sh_) if (s->th.joinable()) s->th.join(); }
  // valid after finish()
  u64 state_hash(u32* nsyms = nullptr) const { StateHash h; u32 ns = 0; for (u32 l = 0; l < 65536; ++l) sh_[shard_of_[l]]->book.hash_symbol(h, l, ns); if (nsyms) *nsyms = ns; return h.h; }
  size_t live_orders() const { size_t n = 0; for (auto& s : sh_) n += s->book.live_orders(); return n; }
  typename ShardT::Book::Counters counters() const { typename ShardT::Book::Counters t{}; u64* d = (u64*)&t; for (auto& s : sh_) { const u64* p = (const u64*)&s->book.c; for (size_t i = 0; i < sizeof t / 8; ++i) d[i] += p[i]; } return t; }
  itch::ParseStats parse_stats() const { itch::ParseStats t; for (auto& s : sh_) { t.msgs += s->st.msgs; t.unknown += s->st.unknown; t.malformed += s->st.malformed; for (int i = 0; i < 256; ++i) t.by_type[i] += s->st.by_type[i]; } return t; }
  LatHist latency() const { LatHist h; for (auto& s : sh_) h.merge(s->hist); return h; }
  u64 applied() const { u64 n = 0; for (auto& s : sh_) n += s->applied; return n; }
  ShardT& shard(int i) { return *sh_[i]; }
  int shards() const { return S_; }
  bool pinned() const { return pin_; }
  u64 full_stalls = 0, bad_len = 0;
private:
  int S_; bool pin_ = false, finished_ = false; std::vector<std::unique_ptr<ShardT>> sh_; u8 shard_of_[65536];
};
} // namespace fh
