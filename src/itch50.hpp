// itch50.hpp - NASDAQ TotalView-ITCH 5.0: zero-copy wire views + static-dispatch parser.
//
// Every message type is a packed struct made only of byte-arrays (alignment 1), so a pointer into
// the receive buffer / mmap'd file IS the message: no copy, no decode pass. Accessors do the
// big-endian load only for fields the handler actually reads. Dispatch is a switch inlined into the
// caller (handler type is a template parameter -> no virtual calls, no std::function, no allocation).
#pragma once
#include "util.hpp"
namespace fh { namespace itch {

struct __attribute__((packed)) U16 { u8 b[2]; u16 get() const { return ld16(b); } };
struct __attribute__((packed)) U32 { u8 b[4]; u32 get() const { return ld32(b); } };
struct __attribute__((packed)) U48 { u8 b[6]; u64 get() const { return ld48(b); } };
struct __attribute__((packed)) U64 { u8 b[8]; u64 get() const { return ld64(b); } };

#define ITCH_PACKED struct __attribute__((packed))
ITCH_PACKED Hdr { u8 type; U16 locate; U16 tracking; U48 ts; };                         // 11
ITCH_PACKED SystemEvent { Hdr h; u8 event; };                                            // 12  'S'
ITCH_PACKED StockDirectory { Hdr h; char stock[8]; u8 market_category, financial_status; U32 round_lot;
  u8 round_lots_only, issue_class; char issue_subtype[2]; u8 authenticity, short_sale_threshold, ipo_flag,
  luld_tier, etp_flag; U32 etp_leverage; u8 inverse; };                                  // 39  'R'
ITCH_PACKED TradingAction { Hdr h; char stock[8]; u8 state, reserved; char reason[4]; }; // 25  'H'
ITCH_PACKED RegSho { Hdr h; char stock[8]; u8 action; };                                 // 20  'Y'
ITCH_PACKED MpPosition { Hdr h; char mpid[4]; char stock[8]; u8 primary, mode, state; }; // 26  'L'
ITCH_PACKED MwcbDecline { Hdr h; U64 l1, l2, l3; };                                      // 35  'V'
ITCH_PACKED MwcbStatus { Hdr h; u8 level; };                                             // 12  'W'
ITCH_PACKED IpoQuote { Hdr h; char stock[8]; U32 release; u8 qualifier; U32 price; };    // 28  'K'
ITCH_PACKED Luld { Hdr h; char stock[8]; U32 ref, upper, lower, ext; };                  // 35  'J'
ITCH_PACKED OpHalt { Hdr h; char stock[8]; u8 market_code, action; };                    // 21  'h'
ITCH_PACKED AddOrder { Hdr h; U64 ref; u8 side; U32 shares; char stock[8]; U32 price; }; // 36  'A'
ITCH_PACKED AddOrderMpid { AddOrder a; char attribution[4]; };                           // 40  'F'
ITCH_PACKED OrderExecuted { Hdr h; U64 ref; U32 shares; U64 match; };                    // 31  'E'
ITCH_PACKED OrderExecutedPrice { OrderExecuted e; u8 printable; U32 price; };            // 36  'C'
ITCH_PACKED OrderCancel { Hdr h; U64 ref; U32 shares; };                                 // 23  'X'
ITCH_PACKED OrderDelete { Hdr h; U64 ref; };                                             // 19  'D'
ITCH_PACKED OrderReplace { Hdr h; U64 orig, neu; U32 shares; U32 price; };               // 35  'U'
ITCH_PACKED Trade { Hdr h; U64 ref; u8 side; U32 shares; char stock[8]; U32 price; U64 match; }; // 44 'P'
ITCH_PACKED CrossTrade { Hdr h; U64 shares; char stock[8]; U32 price; U64 match; u8 cross_type; }; // 40 'Q'
ITCH_PACKED BrokenTrade { Hdr h; U64 match; };                                           // 19  'B'
ITCH_PACKED Noii { Hdr h; U64 paired, imbalance; u8 dir; char stock[8]; U32 far_price, near_price, ref_price;
  u8 cross_type, variation; };                                                           // 50  'I'
ITCH_PACKED Rpii { Hdr h; char stock[8]; u8 flag; };                                     // 20  'N'

static_assert(sizeof(Hdr) == 11 && sizeof(SystemEvent) == 12 && sizeof(StockDirectory) == 39 && sizeof(TradingAction) == 25);
static_assert(sizeof(RegSho) == 20 && sizeof(MpPosition) == 26 && sizeof(MwcbDecline) == 35 && sizeof(MwcbStatus) == 12);
static_assert(sizeof(IpoQuote) == 28 && sizeof(Luld) == 35 && sizeof(OpHalt) == 21 && sizeof(AddOrder) == 36);
static_assert(sizeof(AddOrderMpid) == 40 && sizeof(OrderExecuted) == 31 && sizeof(OrderExecutedPrice) == 36);
static_assert(sizeof(OrderCancel) == 23 && sizeof(OrderDelete) == 19 && sizeof(OrderReplace) == 35 && sizeof(Trade) == 44);
static_assert(sizeof(CrossTrade) == 40 && sizeof(BrokenTrade) == 19 && sizeof(Noii) == 50 && sizeof(Rpii) == 20);

// expected wire length per message type (0 = unknown type: skipped using the frame length)
struct LenTable { u8 v[256]; constexpr LenTable() : v() {
  v['S']=12; v['R']=39; v['H']=25; v['Y']=20; v['L']=26; v['V']=35; v['W']=12; v['K']=28; v['J']=35; v['h']=21;
  v['A']=36; v['F']=40; v['E']=31; v['C']=36; v['X']=23; v['D']=19; v['U']=35; v['P']=44; v['Q']=40; v['B']=19;
  v['I']=50; v['N']=20; } };
inline constexpr LenTable LEN{};

struct ParseStats { u64 msgs = 0, unknown = 0, malformed = 0, truncated = 0, by_type[256] = {0}; };

// Dispatch one message. H must provide operator()(const T&) for the types it cares about and a
// catch-all template for the rest. Returns false if the message was malformed/unknown.
template <class H, bool COUNT = true>
static FH_INLINE bool dispatch(const u8* m, u32 len, H& h, ParseStats& st) {
  const u8 t = m[0];
  const u8 want = LEN.v[t];
  if (UNLIKELY(want != len)) { if (want) ++st.malformed; else ++st.unknown; return false; }
  if constexpr (COUNT) { ++st.by_type[t]; ++st.msgs; }
#define CASE(ch, T) case ch: h(*reinterpret_cast<const T*>(m)); return true;
  switch (t) {
    CASE('A', AddOrder) CASE('D', OrderDelete) CASE('U', OrderReplace) CASE('E', OrderExecuted)
    CASE('X', OrderCancel) CASE('F', AddOrderMpid) CASE('P', Trade) CASE('C', OrderExecutedPrice)
    CASE('I', Noii) CASE('Q', CrossTrade) CASE('B', BrokenTrade) CASE('S', SystemEvent)
    CASE('R', StockDirectory) CASE('H', TradingAction) CASE('Y', RegSho) CASE('L', MpPosition)
    CASE('V', MwcbDecline) CASE('W', MwcbStatus) CASE('K', IpoQuote) CASE('J', Luld) CASE('h', OpHalt)
    CASE('N', Rpii)
  }
#undef CASE
  return false;
}

// Same as dispatch() but tests the five dominant message types (A, D, U, E, X ~ 95 % of a real day) with a
// predictable if-chain first, so the common case avoids the indirect jump-table branch.
template <class H, bool COUNT = true>
static FH_INLINE bool dispatch_hot(const u8* m, u32 len, H& h, ParseStats& st) {
  const u8 t = m[0];
#define HOT(ch, T) if (t == ch) { if (UNLIKELY(len != sizeof(T))) { ++st.malformed; return false; } \
    if constexpr (COUNT) { ++st.by_type[t]; ++st.msgs; } h(*reinterpret_cast<const T*>(m)); return true; }
  HOT('A', AddOrder) HOT('D', OrderDelete) HOT('U', OrderReplace) HOT('E', OrderExecuted) HOT('X', OrderCancel)
#undef HOT
  return dispatch<H, COUNT>(m, len, h, st);
}

// Parse a BinaryFILE buffer (u16 big-endian length + message, repeated). Zero-copy: handler sees
// pointers into [p, end). Returns bytes consumed (stops at a truncated tail).
template <class H, bool COUNT = true>
static size_t parse_stream(const u8* p, const u8* end, H& h, ParseStats& st) {
  const u8* start = p;
  while (LIKELY(p + 2 <= end)) {
    u32 len = ld16(p);
    if (UNLIKELY(p + 2 + len > end)) { ++st.truncated; break; }
    if (LIKELY(len)) dispatch<H, COUNT>(p + 2, len, h, st);
    p += 2 + len;
  }
  return (size_t)(p - start);
}

template <class H, bool COUNT = true>
static size_t parse_stream_hot(const u8* p, const u8* end, H& h, ParseStats& st) {
  const u8* start = p;
  while (LIKELY(p + 2 <= end)) {
    u32 len = ld16(p);
    if (UNLIKELY(p + 2 + len > end)) { ++st.truncated; break; }
    if (LIKELY(len)) dispatch_hot<H, COUNT>(p + 2, len, h, st);
    p += 2 + len;
  }
  return (size_t)(p - start);
}
// Byte offset just after the first n frames (used for --limit)
static inline size_t skip_frames(const u8* p, const u8* end, u64 n) {
  const u8* s = p; while (n-- && p + 2 <= end) { u32 len = ld16(p); if (p + 2 + len > end) break; p += 2 + len; } return (size_t)(p - s);
}
}} // namespace fh::itch
