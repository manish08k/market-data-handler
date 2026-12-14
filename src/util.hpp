// util.hpp - types, big-endian loads, timing, prefaulted memory, state hash.
#pragma once
#include <cstdint>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <algorithm>
#include <sys/mman.h>
#if defined(__x86_64__) && !defined(FH_PORTABLE)
#include <x86intrin.h>
#else
#include <chrono>                       // portable fallback (macOS / ARM): nanosecond clock instead of rdtsc
#endif
#if defined(__linux__) && !defined(FH_PORTABLE)
#include <sched.h>
#include <pthread.h>
#ifndef FH_HAVE_AFFINITY
#define FH_HAVE_AFFINITY 1
#endif
#endif
#include <time.h>
#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif
#ifndef MAP_POPULATE
#define MAP_POPULATE 0
#endif
namespace fh {
using u8 = uint8_t; using u16 = uint16_t; using u32 = uint32_t; using u64 = uint64_t; using i64 = int64_t;
#define FH_INLINE inline __attribute__((always_inline))
#define LIKELY(x)   __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)

// Unaligned big-endian loads/stores compile to one mov(be) / bswap.
static FH_INLINE u16 ld16(const void* p) { u16 v; memcpy(&v, p, 2); return __builtin_bswap16(v); }
static FH_INLINE u32 ld32(const void* p) { u32 v; memcpy(&v, p, 4); return __builtin_bswap32(v); }
static FH_INLINE u64 ld64(const void* p) { u64 v; memcpy(&v, p, 8); return __builtin_bswap64(v); }
static FH_INLINE u64 ld48(const void* p) { return ((u64)ld32(p) << 16) | ld16((const u8*)p + 4); }
static FH_INLINE void st16(void* p, u16 v) { v = __builtin_bswap16(v); memcpy(p, &v, 2); }
static FH_INLINE void st32(void* p, u32 v) { v = __builtin_bswap32(v); memcpy(p, &v, 4); }
static FH_INLINE void st64(void* p, u64 v) { v = __builtin_bswap64(v); memcpy(p, &v, 8); }
static FH_INLINE void st48(void* p, u64 v) { for (int i = 0; i < 6; ++i) ((u8*)p)[i] = (u8)(v >> (8 * (5 - i))); }

#if defined(__x86_64__) && !defined(FH_PORTABLE)
static FH_INLINE u64 tsc_begin() { _mm_lfence(); u64 t = __rdtsc(); _mm_lfence(); return t; }
static FH_INLINE u64 tsc_end() { unsigned a; u64 t = __rdtscp(&a); _mm_lfence(); return t; }
#else
static FH_INLINE u64 tsc_begin() { return (u64)std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count(); }
static FH_INLINE u64 tsc_end() { return tsc_begin(); }
#endif

static inline size_t round2m(size_t b) { return (b + (2u << 20) - 1) & ~((size_t)(2u << 20) - 1); }
// zeroed, THP-hinted, pre-faulted region: the hot path never page-faults or calls malloc
static inline void* alloc_prefault(size_t bytes) {
  size_t a = round2m(bytes);
  void* p = mmap(nullptr, a, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (p == MAP_FAILED) { perror("mmap"); exit(1); }
#ifdef MADV_HUGEPAGE
  madvise(p, a, MADV_HUGEPAGE);
#endif
  for (size_t i = 0; i < a; i += 4096) ((volatile char*)p)[i] = 0;
  return p;
}
static inline void free_region(void* p, size_t bytes) { munmap(p, round2m(bytes)); }

static FH_INLINE u64 real_ns() { timespec t; clock_gettime(CLOCK_REALTIME, &t); return (u64)t.tv_sec * 1000000000ull + (u64)t.tv_nsec; }
#if defined(__x86_64__) && !defined(FH_PORTABLE)
#define FH_PAUSE() __builtin_ia32_pause()
#elif defined(__aarch64__)
#define FH_PAUSE() __asm__ __volatile__("yield")
#else
#define FH_PAUSE() ((void)0)
#endif

// Order-dependent state hash shared by the handler and the (independent) oracle in the generator.
struct StateHash {
  u64 h = 0x9E3779B97F4A7C15ull;
  FH_INLINE void mix(u64 a, u64 b) { h = (((h << 13) | (h >> 51)) ^ (a * 0xC2B2AE3D27D4EB4Full + b)) * 0xFF51AFD7ED558CCDull; }
};
} // namespace fh
