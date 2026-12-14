// book.hpp - multi-symbol order book RECONSTRUCTION from ITCH order flow (no matching: ITCH is exchange output).
//
//  * order table: flat open-addressing map ref -> {price|side, shares} (16 B slot), cache-line-blocked hash
//    (4 consecutive refs share one line; groups scatter), backshift deletion, prefaulted, never grows
//  * per-symbol, per-side price levels: contiguous arrays sorted by "key" so the BEST level is always the
//    LAST element (bids: key=price, asks: key=~price). Activity is concentrated at the touch, so lookups
//    scan back from the end and inserts/erases are tiny memmoves.
//  * level arrays come from a prefaulted arena with power-of-two size-class free lists:
//    zero malloc/new on the hot path.
//  Symbol identity is the ITCH "stock locate" (u16); messages that modify an order carry it in their header.
#pragma once
#include "itch50.hpp"
namespace fh {
// Top-of-book listener. Called whenever the BEST level of a symbol/side may have changed (insert at the touch,
// quantity change at the touch, touch level removed). Compiled out entirely for NullListener.
struct NullListener { static constexpr bool enabled = false; FH_INLINE void on_bbo(u16, u32, bool, u32, u64, bool, u32) {} };
template <class Lis = NullListener>
class BookBuilderT {
public:
  struct Level { u32 key; u32 count; u64 qty; };           // price = key ^ (side ? ~0u : 0)
  struct Slot { u64 ref; u32 pxs; u32 shares; };           // pxs = side<<31 | price  (ITCH price < 2^31)
  struct Side { Level* lv = nullptr; u32 n = 0, cap = 0; };
  struct Sym { Side s[2]; char name[8] = {0}; u8 state = 0, seen = 0; };
  struct Counters { u64 adds = 0, deletes = 0, execs = 0, exec_shares = 0, cancels = 0, replaces = 0, trades = 0,
                    trade_shares = 0, crosses = 0, unknown_ref = 0, dup_ref = 0, level_missing = 0, level_grows = 0,
                    table_full = 0, arena_full = 0, anomalies = 0; };

  BookBuilderT(size_t max_orders, size_t arena_bytes) : max_orders_(max_orders) {
    size_t n = 1024; while (n < max_orders * 2) n <<= 1;
    mask_ = n - 1; shift4_ = 64 - (__builtin_ctzll(n) - 2);
    tbytes_ = n * sizeof(Slot); tab_ = (Slot*)alloc_prefault(tbytes_);
    abytes_ = arena_bytes; arena_ = (char*)alloc_prefault(abytes_); cur_ = arena_; end_ = arena_ + abytes_;
    syms_ = (Sym*)alloc_prefault(sizeof(Sym) * 65536); sbytes_ = sizeof(Sym) * 65536;
  }
  ~BookBuilderT() { free_region(tab_, tbytes_); free_region(arena_, abytes_); free_region(syms_, sbytes_); }
  BookBuilderT(const BookBuilderT&) = delete; BookBuilderT& operator=(const BookBuilderT&) = delete;
  Lis lis;                                                     // listener instance (empty for NullListener)

  // ---- handler interface (called by itch::dispatch) -------------------------------------------
  template <class T> FH_INLINE void operator()(const T&) {}                       // everything else: ignored
  FH_INLINE void operator()(const itch::AddOrder& m) { add(m.h.locate.get(), m.ref.get(), m.side == 'B' ? 0 : 1, m.shares.get(), m.price.get()); }
  FH_INLINE void operator()(const itch::AddOrderMpid& m) { (*this)(m.a); }
  FH_INLINE void operator()(const itch::OrderExecuted& m) { ++c.execs; c.exec_shares += m.shares.get(); reduce(m.h.locate.get(), m.ref.get(), m.shares.get()); }
  FH_INLINE void operator()(const itch::OrderExecutedPrice& m) { (*this)(m.e); }
  FH_INLINE void operator()(const itch::OrderCancel& m) { ++c.cancels; reduce(m.h.locate.get(), m.ref.get(), m.shares.get()); }
  FH_INLINE void operator()(const itch::OrderDelete& m) { ++c.deletes; reduce(m.h.locate.get(), m.ref.get(), 0xFFFFFFFFu); }
  FH_INLINE void operator()(const itch::OrderReplace& m) {
    ++c.replaces; u16 loc = m.h.locate.get();
    size_t i = find(m.orig.get());
    if (UNLIKELY(i == NPOS)) { ++c.unknown_ref; return; }
    u32 side = tab_[i].pxs >> 31;
    reduce_at(i, loc, 0xFFFFFFFFu);
    add(loc, m.neu.get(), side, m.shares.get(), m.price.get());
  }
  FH_INLINE void operator()(const itch::StockDirectory& m) { Sym& s = syms_[m.h.locate.get()]; memcpy(s.name, m.stock, 8); s.seen = 1; }
  FH_INLINE void operator()(const itch::TradingAction& m) { syms_[m.h.locate.get()].state = m.state; }
  FH_INLINE void operator()(const itch::Trade& m) { ++c.trades; c.trade_shares += m.shares.get(); }
  FH_INLINE void operator()(const itch::CrossTrade&) { ++c.crosses; }

  // software-pipelining hook: warm the order-table line for a ref that will be processed shortly
  FH_INLINE void prefetch_ref(u64 ref) const { __builtin_prefetch(&tab_[home(ref)]); }

  // Two-stage lookahead (software pipelining over the already-framed stream):
  //   stage 1 (far ahead):  warm the order-table line (ref) and the symbol record (locate)
  //   stage 2 (near ahead): the slot is cached now -> read side/price, warm the TAIL of that side's level array
  FH_INLINE void warm1(const u8* m, u32 len) const {
    u8 t = m[0]; if (len < 19 || !(t == 'A' || t == 'F' || t == 'D' || t == 'U' || t == 'E' || t == 'X' || t == 'C')) return;
    __builtin_prefetch(&tab_[home(ld64(m + 11))]); __builtin_prefetch(&syms_[ld16(m + 1)]);
  }
  FH_INLINE void warm2(const u8* m, u32 len) const {
    u8 t = m[0]; if (len < 19) return; u32 side;
    if (t == 'A' || t == 'F') side = m[19] == 'B' ? 0 : 1;
    else if (t == 'D' || t == 'U' || t == 'E' || t == 'X' || t == 'C') { size_t i = find(ld64(m + 11)); if (i == NPOS) return; side = tab_[i].pxs >> 31; }
    else return;
    const Side& s = syms_[ld16(m + 1)].s[side]; if (!s.n) return;
    __builtin_prefetch(&s.lv[s.n - 1]); __builtin_prefetch(&s.lv[s.n > 4 ? s.n - 4 : 0]);
  }

  // ---- queries ----------------------------------------------------------------------------------
  size_t live_orders() const { return live_; }
  bool best(u16 loc, int side, u32& price, u64& qty) const {
    const Side& s = syms_[loc].s[side]; if (!s.n) return false;
    const Level& l = s.lv[s.n - 1]; price = l.key ^ (side ? ~0u : 0u); qty = l.qty; return true;
  }
  u32 depth(u16 loc, int side) const { return syms_[loc].s[side].n; }
  const Sym& sym(u16 loc) const { return syms_[loc]; }
  size_t order_table_bytes() const { return tbytes_; }
  size_t arena_used() const { size_t u = (size_t)(cur_ - arena_); return u; }
  // Full-state hash: for each symbol, each side, levels best -> worst. Compared against the oracle.
  void hash_symbol(StateHash& h, u32 loc, u32& ns) const {
    const Sym& s = syms_[loc]; if (!s.s[0].n && !s.s[1].n) return; ++ns; h.mix(loc, 0);
    for (int sd = 0; sd < 2; ++sd) {
      const Side& x = s.s[sd]; h.mix(sd, x.n);
      for (u32 i = x.n; i-- > 0;) h.mix(((u64)(x.lv[i].key ^ (sd ? ~0u : 0u)) << 32) | x.lv[i].count, x.lv[i].qty);
    }
  }
  u64 state_hash(u32* syms_with_book = nullptr) const {
    StateHash h; u32 ns = 0; for (u32 loc = 0; loc < 65536; ++loc) hash_symbol(h, loc, ns);
    if (syms_with_book) *syms_with_book = ns; return h.h;
  }
  Counters c;

private:
  static constexpr size_t NPOS = (size_t)-1;
  FH_INLINE size_t home(u64 k) const { return ((((k >> 2) * 0x9E3779B97F4A7C15ull) >> shift4_) << 2) | (k & 3); }
  FH_INLINE size_t find(u64 ref) const {
    size_t i = home(ref);
    for (;;) { u64 k = tab_[i].ref; if (k == ref) return i; if (!k) return NPOS; i = (i + 1) & mask_; }
  }
  FH_INLINE void erase_slot(size_t i) {
    size_t j = i;
    for (;;) {
      j = (j + 1) & mask_; u64 kj = tab_[j].ref; if (!kj) break;
      size_t h = home(kj);
      if ((i <= j) ? (i < h && h <= j) : (i < h || h <= j)) continue;
      tab_[i] = tab_[j]; i = j;
    }
    tab_[i].ref = 0;
  }
  FH_INLINE void fire(u16 loc, u32 side) {
    if constexpr (Lis::enabled) {
      const Side& s = syms_[loc].s[side]; const Side& o = syms_[loc].s[side ^ 1]; bool has = s.n != 0, oh = o.n != 0;
      lis.on_bbo(loc, side, has, has ? (s.lv[s.n - 1].key ^ (side ? ~0u : 0u)) : 0, has ? s.lv[s.n - 1].qty : 0, oh, oh ? (o.lv[o.n - 1].key ^ (side ? 0u : ~0u)) : 0);
    }
  }
  // ---- level arrays ----
  void* arena_alloc(u32 cap_levels) {
    u32 cls = __builtin_ctz(cap_levels); size_t bytes = (size_t)cap_levels * sizeof(Level);
    if (freel_[cls]) { void* r = freel_[cls]; freel_[cls] = *(void**)r; return r; }
    if (UNLIKELY(cur_ + bytes > end_)) { ++c.arena_full; return nullptr; }
    void* r = cur_; cur_ += bytes; return r;
  }
  void arena_free(void* p, u32 cap_levels) { u32 cls = __builtin_ctz(cap_levels); *(void**)p = freel_[cls]; freel_[cls] = p; }
  bool grow(Side& s) {
    u32 nc = s.cap ? s.cap * 2 : 8; Level* nl = (Level*)arena_alloc(nc); if (UNLIKELY(!nl)) return false;
    if (s.n) memcpy(nl, s.lv, s.n * sizeof(Level));
    if (s.lv) arena_free(s.lv, s.cap);
    s.lv = nl; s.cap = nc; ++c.level_grows; return true;
  }
  // lower_bound by key, scanning back from the best end first
  FH_INLINE u32 lower_bound(const Side& s, u32 key) const {
    u32 i = s.n, steps = 0; const Level* a = s.lv;
    while (i > 0 && a[i - 1].key >= key) { if (++steps == 8) { u32 lo = 0, hi = i - 1; while (lo < hi) { u32 mid = (lo + hi) >> 1; if (a[mid].key < key) lo = mid + 1; else hi = mid; } return lo; } --i; }
    return i;
  }
  FH_INLINE void add(u16 loc, u64 ref, u32 side, u32 shares, u32 price) {
    ++c.adds;
    if (UNLIKELY(live_ >= max_orders_)) { ++c.table_full; return; }
    size_t i = home(ref);
    for (;;) { u64 k = tab_[i].ref; if (!k) break; if (UNLIKELY(k == ref)) { ++c.dup_ref; return; } i = (i + 1) & mask_; }
    Side& s = syms_[loc].s[side]; u32 key = price ^ (side ? ~0u : 0u);
    u32 pos = lower_bound(s, key);
    if (pos == s.n || s.lv[pos].key != key) {
      if (UNLIKELY(s.n == s.cap) && UNLIKELY(!grow(s))) return;
      memmove(&s.lv[pos + 1], &s.lv[pos], (s.n - pos) * sizeof(Level)); s.lv[pos] = Level{key, 0, 0}; ++s.n;
    }
    s.lv[pos].qty += shares; ++s.lv[pos].count;
    tab_[i] = Slot{ref, (side << 31) | price, shares}; ++live_;
    if constexpr (Lis::enabled) { if (pos == s.n - 1) fire(loc, side); }
  }
  FH_INLINE void reduce(u16 loc, u64 ref, u32 shares) {
    size_t i = find(ref); if (UNLIKELY(i == NPOS)) { ++c.unknown_ref; return; }
    reduce_at(i, loc, shares);
  }
  FH_INLINE void reduce_at(size_t i, u16 loc, u32 shares) {
    Slot& sl = tab_[i]; u32 side = sl.pxs >> 31, price = sl.pxs & 0x7FFFFFFFu;
    Side& s = syms_[loc].s[side]; u32 key = price ^ (side ? ~0u : 0u);
    u32 pos = lower_bound(s, key);
    if (UNLIKELY(pos == s.n || s.lv[pos].key != key)) { ++c.level_missing; erase_slot(i); --live_; return; }
    Level& L = s.lv[pos]; [[maybe_unused]] const bool touch = (pos == s.n - 1);
    u32 d = shares < sl.shares ? shares : sl.shares;
    L.qty -= d; sl.shares -= d;
    if (sl.shares == 0) {
      erase_slot(i); --live_;
      if (--L.count == 0) { memmove(&s.lv[pos], &s.lv[pos + 1], (s.n - pos - 1) * sizeof(Level)); --s.n; }
    }
    if constexpr (Lis::enabled) { if (touch) fire(loc, side); }
  }
  size_t max_orders_, live_ = 0, mask_, tbytes_, abytes_, sbytes_; unsigned shift4_;
  Slot* tab_; char *arena_, *cur_, *end_; Sym* syms_; void* freel_[32] = {nullptr};
};
using BookBuilder = BookBuilderT<NullListener>;
} // namespace fh
