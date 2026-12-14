// hist.hpp - fixed-size log-linear latency histogram (32 sub-buckets per power of two, ~3 % resolution), no allocation.
#pragma once
#include "util.hpp"
namespace fh {
struct LatHist {
  static constexpr int NB = 64 + 36 * 32;
  u64 b[NB] = {0}; u64 n = 0, mx = 0;
  FH_INLINE void add(u64 v) {
    ++n; if (v > mx) mx = v; u32 i;
    if (v < 64) i = (u32)v; else { u32 msb = 63 - __builtin_clzll(v); if (msb > 41) { msb = 41; v = (1ull << 42) - 1; } i = 64 + (msb - 6) * 32 + (u32)((v >> (msb - 5)) & 31); }
    ++b[i];
  }
  static u64 lower(u32 i) { if (i < 64) return i; u32 k = (i - 64) / 32, sub = (i - 64) % 32; return (u64)(32 + sub) << (k + 1); }
  u64 q(double p) const { if (!n) return 0; u64 want = (u64)(p * n); if (want >= n) want = n - 1; u64 c = 0; for (u32 i = 0; i < NB; ++i) { c += b[i]; if (c > want) return lower(i); } return mx; }
  void merge(const LatHist& o) { for (int i = 0; i < NB; ++i) b[i] += o.b[i]; n += o.n; if (o.mx > mx) mx = o.mx; }
};
} // namespace fh
