// bbo.hpp - example listener: tracks the last published best bid/offer per symbol, counts updates and
// locked/crossed states. Verified against the book's final state.
#pragma once
#include "book.hpp"
namespace fh {
struct BboTracker {
  static constexpr bool enabled = true;
  struct Last { u64 qty = 0; u32 price = 0; bool has = false; };
  Last last[65536][2]; u64 updates = 0, locked_or_crossed = 0, to_empty = 0;
  FH_INLINE void on_bbo(u16 loc, u32 side, bool has, u32 px, u64 qty, bool ohas, u32 opx) {
    ++updates; last[loc][side] = Last{qty, px, has}; if (!has) ++to_empty;
    if (has && ohas) { bool bad = side == 0 ? px >= opx : opx >= px; if (bad) ++locked_or_crossed; }
  }
  template <class Book> bool consistent_with(const Book& b) const {          // last published BBO == actual best, every symbol
    for (u32 loc = 1; loc < 65536; ++loc) for (int sd = 0; sd < 2; ++sd) {
      u32 p = 0; u64 q = 0; bool has = b.best((u16)loc, sd, p, q); const Last& l = last[loc][sd];
      if (has != l.has || (has && (p != l.price || q != l.qty))) return false; }
    return true;
  }
};
} // namespace fh
