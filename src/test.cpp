// test.cpp - (1) ITCH 5.0 parser: every field of every hot message, malformed/unknown/truncated framing
//            (2) BookBuilder: scripted semantics + randomized fuzz vs a std::map oracle
//            (3) Sequencer: deterministic simulated network (loss/dup/reorder/jitter on two lines, retransmit server
//                with latency and loss, blackouts, dead retransmit) -> delivered stream must be EXACTLY 1..N in order
#include "book.hpp"
#include "bbo.hpp"
#include "pipeline.hpp"
#include "mold.hpp"
#include <map>
#include <memory>
#include <queue>
#include <unordered_map>
#include <vector>
using namespace fh;
static int fails = 0, checks = 0;
#define CHECK(c) do { ++checks; if (!(c)) { printf("  FAIL %s:%d  %s\n", __FILE__, __LINE__, #c); ++fails; } } while (0)
struct Rng { u64 s; u64 n() { s ^= s << 13; s ^= s >> 7; s ^= s << 17; return s; } double u() { return (n() >> 11) * (1.0 / 9007199254740992.0); } };

// ---- tiny encoder (explicit offsets from the spec) ----
struct B { u8 b[64]; u32 n; };
static B mk(char t, u16 loc, u32 len) { B m; memset(m.b, 0, sizeof m.b); m.b[0] = t; st16(m.b + 1, loc); st16(m.b + 3, 7); st48(m.b + 5, 0x0102030405ull); m.n = len; return m; }
static B add(u16 loc, u64 ref, char side, u32 sh, u32 px, bool mpid = false) { B m = mk(mpid ? 'F' : 'A', loc, mpid ? 40 : 36); st64(m.b + 11, ref); m.b[19] = side; st32(m.b + 20, sh); memcpy(m.b + 24, "ABCD    ", 8); st32(m.b + 32, px); if (mpid) memcpy(m.b + 36, "NSDQ", 4); return m; }
static B exec(u16 loc, u64 ref, u32 sh) { B m = mk('E', loc, 31); st64(m.b + 11, ref); st32(m.b + 19, sh); st64(m.b + 23, 0xAABBCCDDEEFF0011ull); return m; }
static B cxl(u16 loc, u64 ref, u32 sh) { B m = mk('X', loc, 23); st64(m.b + 11, ref); st32(m.b + 19, sh); return m; }
static B del(u16 loc, u64 ref) { B m = mk('D', loc, 19); st64(m.b + 11, ref); return m; }
static B rep(u16 loc, u64 o, u64 nw, u32 sh, u32 px) { B m = mk('U', loc, 35); st64(m.b + 11, o); st64(m.b + 19, nw); st32(m.b + 27, sh); st32(m.b + 31, px); return m; }

struct Cap { char last = 0; int count = 0; u64 ref = 0, ref2 = 0, match = 0, ts = 0; u32 shares = 0, price = 0; u16 loc = 0, trk = 0; char side = 0; char stock[9] = {0}; char attr[5] = {0};
  template <class T> void operator()(const T& m) { last = m.h.type; ++count; loc = m.h.locate.get(); trk = m.h.tracking.get(); ts = m.h.ts.get(); }
  void operator()(const itch::AddOrder& m) { (*this)(m.h); ref = m.ref.get(); side = m.side; shares = m.shares.get(); price = m.price.get(); memcpy(stock, m.stock, 8); }
  void operator()(const itch::AddOrderMpid& m) { (*this)(m.a); memcpy(attr, m.attribution, 4); }
  void operator()(const itch::OrderExecuted& m) { (*this)(m.h); ref = m.ref.get(); shares = m.shares.get(); match = m.match.get(); }
  void operator()(const itch::OrderExecutedPrice& m) { (*this)(m.e); price = m.price.get(); last = 'C'; }
  void operator()(const itch::OrderCancel& m) { (*this)(m.h); ref = m.ref.get(); shares = m.shares.get(); }
  void operator()(const itch::OrderDelete& m) { (*this)(m.h); ref = m.ref.get(); }
  void operator()(const itch::OrderReplace& m) { (*this)(m.h); ref = m.orig.get(); ref2 = m.neu.get(); shares = m.shares.get(); price = m.price.get(); }
  void operator()(const itch::Hdr& h) { last = h.type; ++count; loc = h.locate.get(); trk = h.tracking.get(); ts = h.ts.get(); } };

static void test_parser() {
  itch::ParseStats st; Cap c;
  B a = add(0x1234, 0x1122334455667788ull, 'S', 4000000000u, 1999999999u);
  itch::dispatch(a.b, a.n, c, st);
  CHECK(c.last == 'A' && c.loc == 0x1234 && c.trk == 7 && c.ts == 0x0102030405ull && c.ref == 0x1122334455667788ull && c.side == 'S' && c.shares == 4000000000u && c.price == 1999999999u && !memcmp(c.stock, "ABCD    ", 8));
  B f = add(9, 5, 'B', 100, 150000, true); itch::dispatch(f.b, f.n, c, st); CHECK(c.last == 'F' && !memcmp(c.attr, "NSDQ", 4) && c.ref == 5);
  B e = exec(77, 42, 300); itch::dispatch(e.b, e.n, c, st); CHECK(c.last == 'E' && c.ref == 42 && c.shares == 300 && c.match == 0xAABBCCDDEEFF0011ull && c.loc == 77);
  B cc = mk('C', 3, 36); st64(cc.b + 11, 8); st32(cc.b + 19, 50); st64(cc.b + 23, 99); cc.b[31] = 'Y'; st32(cc.b + 32, 123456); itch::dispatch(cc.b, cc.n, c, st); CHECK(c.last == 'C' && c.ref == 8 && c.shares == 50 && c.match == 99 && c.price == 123456);
  B u = rep(5, 10, 11, 700, 4242); itch::dispatch(u.b, u.n, c, st); CHECK(c.last == 'U' && c.ref == 10 && c.ref2 == 11 && c.shares == 700 && c.price == 4242);
  B x = cxl(5, 10, 25); itch::dispatch(x.b, x.n, c, st); CHECK(c.last == 'X' && c.shares == 25 && c.ref == 10 && c.loc == 5);
  B d = del(5, 10); itch::dispatch(d.b, d.n, c, st); c.ref = 0; itch::dispatch(d.b, d.n, c, st); CHECK(c.last == 'D' && c.ref == 10 && c.loc == 5);
  CHECK(st.msgs == 8 && st.malformed == 0 && st.unknown == 0);
  // wrong length for a known type -> malformed, handler NOT called; unknown type -> skipped
  int before = c.count; B bad = add(1, 1, 'B', 1, 1); itch::dispatch(bad.b, 35, c, st); CHECK(st.malformed == 1 && c.count == before);
  B unk = mk('?', 1, 20); itch::dispatch(unk.b, unk.n, c, st); CHECK(st.unknown == 1 && c.count == before);
  // all 22 types accepted at their exact spec lengths
  const char types[] = "SRHYLVWKJhAFECXDUPQBIN"; const u8 lens[] = {12,39,25,20,26,35,12,28,35,21,36,40,31,36,23,19,35,44,40,19,50,20};
  itch::ParseStats s2; Cap c2; for (int i = 0; i < 22; ++i) { B m = mk(types[i], 1, lens[i]); itch::dispatch(m.b, m.n, c2, s2); } CHECK(s2.msgs == 22 && s2.malformed == 0 && c2.count == 22);
  // stream framing: frames, zero-length frame, unknown type skipped via its length, truncated tail
  std::vector<u8> buf; auto put = [&](const B& m) { u8 h[2]; st16(h, (u16)m.n); buf.insert(buf.end(), h, h + 2); buf.insert(buf.end(), m.b, m.b + m.n); };
  put(add(1, 1, 'B', 10, 100)); { u8 z[2] = {0, 0}; buf.insert(buf.end(), z, z + 2); } put(unk); put(del(1, 1)); size_t good = buf.size(); put(add(1, 2, 'B', 5, 5)); buf.resize(buf.size() - 3);
  itch::ParseStats s3; Cap c3; size_t used = itch::parse_stream(buf.data(), buf.data() + buf.size(), c3, s3);
  CHECK(used == good && s3.msgs == 2 && s3.unknown == 1 && s3.truncated == 1 && c3.count == 2);
  itch::ParseStats s4; Cap c4; itch::parse_stream_hot(buf.data(), buf.data() + buf.size(), c4, s4); CHECK(s4.msgs == 2 && c4.count == 2 && s4.unknown == 1);   // hot-first dispatch equivalent
  printf("parser      : done\n");
}

static void feed(BookBuilder& b, const B& m) { itch::ParseStats st; itch::dispatch(m.b, m.n, b, st); }
static void test_book_scripted() {
  BookBuilder b(1024, 1 << 20); u32 p; u64 q;
  feed(b, add(1, 1, 'B', 100, 10000)); feed(b, add(1, 2, 'B', 200, 10100)); feed(b, add(1, 3, 'B', 300, 10100)); feed(b, add(1, 4, 'S', 50, 10200)); feed(b, add(1, 5, 'S', 70, 10300));
  CHECK(b.best(1, 0, p, q) && p == 10100 && q == 500); CHECK(b.best(1, 1, p, q) && p == 10200 && q == 50); CHECK(b.depth(1, 0) == 2 && b.depth(1, 1) == 2 && b.live_orders() == 5);
  feed(b, exec(1, 2, 80)); CHECK(b.best(1, 0, p, q) && q == 420 && b.live_orders() == 5);          // partial execution keeps the order
  feed(b, exec(1, 2, 120)); CHECK(b.best(1, 0, p, q) && q == 300 && b.live_orders() == 4);         // full execution removes it
  feed(b, cxl(1, 3, 100)); CHECK(b.best(1, 0, p, q) && q == 200);                                   // partial cancel
  feed(b, rep(1, 3, 30, 400, 10300)); CHECK(b.best(1, 0, p, q) && p == 10300 && q == 400 && b.live_orders() == 4);   // replace moves to a new price, same side
  feed(b, del(1, 30)); CHECK(b.best(1, 0, p, q) && p == 10000 && q == 100 && b.depth(1, 0) == 1);   // level disappears when empty
  feed(b, del(1, 999)); feed(b, exec(1, 998, 5)); CHECK(b.c.unknown_ref == 2);                      // unknown refs are counted, not fatal
  feed(b, add(1, 1, 'B', 1, 1)); CHECK(b.c.dup_ref == 1);                                           // duplicate ref ignored
  feed(b, add(2, 77, 'S', 10, 5)); feed(b, add(2, 78, 'S', 10, 7)); feed(b, add(2, 79, 'S', 10, 6)); CHECK(b.best(2, 1, p, q) && p == 5);   // asks: best is LOWEST price
  feed(b, add(1, 6, 'B', 10, 2000000000u)); CHECK(b.best(1, 0, p, q) && p == 2000000000u && b.live_orders() == 7);      // prices up to 2^31-1 (side bit separate)
  printf("book        : scripted semantics done\n");
}
// randomized: BookBuilder vs std::map oracle (levels hash compared); exercises arena growth/shrink, level insert/erase at all positions
static void test_book_fuzz() {
  for (int seed = 1; seed <= 6; ++seed) {
    Rng R{0xC0FFEEull * seed}; BookBuilder b(1 << 16, 8 << 20); struct O { u32 px, sh; u16 loc; u8 side; }; std::unordered_map<u64, O> orders; std::vector<u64> ids; u64 ref = 1;
    const int NS = 5; std::map<u32, std::pair<u64, u32>> lv[NS + 1][2];
    auto lsub = [&](u16 l, u8 s, u32 px, u32 sh, bool last) { auto& mp = lv[l][s]; auto it = mp.find(px); it->second.first -= sh; if (last && --it->second.second == 0) mp.erase(it); };
    for (int i = 0; i < 60000; ++i) {
      u32 r = R.n() % 100;
      if (r < 45 || ids.empty()) { u16 l = 1 + R.n() % NS; u8 s = R.n() & 1; u32 px = seed % 2 ? 1000 + R.n() % 300 : 1000 + R.n() % 6; u32 sh = 1 + R.n() % 500; u64 id = ref++;
        feed(b, add(l, id, s ? 'S' : 'B', sh, px, R.n() & 1)); orders[id] = {px, sh, l, s}; ids.push_back(id); auto& e = lv[l][s][px]; e.first += sh; ++e.second; }
      else { size_t k = R.n() % ids.size(); u64 id = ids[k]; auto it = orders.find(id); if (it == orders.end()) { ids[k] = ids.back(); ids.pop_back(); continue; } O& o = it->second;
        if (r < 65) { u32 d = 1 + R.n() % o.sh; bool last = d >= o.sh; feed(b, last ? del(o.loc, id) : cxl(o.loc, id, d)); lsub(o.loc, o.side, o.px, last ? o.sh : d, last); if (last) orders.erase(it); else o.sh -= d; }
        else if (r < 80) { u32 d = 1 + R.n() % o.sh; bool last = d >= o.sh; feed(b, exec(o.loc, id, d)); lsub(o.loc, o.side, o.px, d, last); if (last) orders.erase(it); else o.sh -= d; }
        else if (r < 90) { feed(b, del(o.loc, id)); lsub(o.loc, o.side, o.px, o.sh, true); orders.erase(it); }
        else { u64 nid = ref++; u32 px = 1000 + R.n() % 300, sh = 1 + R.n() % 500; O old = o; feed(b, rep(old.loc, id, nid, sh, px)); lsub(old.loc, old.side, old.px, old.sh, true); orders.erase(it);
               orders[nid] = {px, sh, old.loc, old.side}; ids.push_back(nid); auto& e = lv[old.loc][old.side][px]; e.first += sh; ++e.second; } }
    }
    StateHash h; u32 n = 0; for (u32 l = 1; l <= (u32)NS; ++l) { if (lv[l][0].empty() && lv[l][1].empty()) continue; ++n; h.mix(l, 0);
      h.mix(0, lv[l][0].size()); for (auto it = lv[l][0].rbegin(); it != lv[l][0].rend(); ++it) h.mix(((u64)it->first << 32) | it->second.second, it->second.first);
      h.mix(1, lv[l][1].size()); for (auto it = lv[l][1].begin(); it != lv[l][1].end(); ++it) h.mix(((u64)it->first << 32) | it->second.second, it->second.first); }
    u32 nb; CHECK(b.state_hash(&nb) == h.h && nb == n && b.live_orders() == orders.size() && b.c.unknown_ref == 0 && b.c.level_missing == 0 && b.c.dup_ref == 0);
  }
  printf("book        : fuzz vs std::map oracle done (6 seeds x 60k ops, sparse + dense price ranges)\n");
}

// BBO listener: after every op the last PUBLISHED best bid/offer must equal the book's actual best (no missed or stale events)
static void test_bbo() {
  for (int seed = 1; seed <= 4; ++seed) {
    Rng R{0xBB0ull * seed}; auto b = std::make_unique<BookBuilderT<BboTracker>>(1 << 16, 8 << 20); std::vector<u64> ids; u64 ref = 1; std::unordered_map<u64, std::pair<u16, u32>> live;
    bool ok = true; itch::ParseStats st;
    auto go = [&](const B& m) { itch::dispatch(m.b, m.n, *b, st); };
    for (int i = 0; i < 40000 && ok; ++i) {
      u32 r = R.n() % 100;
      if (r < 48 || ids.empty()) { u16 l = 1 + R.n() % 4; u64 id = ref++; u32 sh = 1 + R.n() % 300; go(add(l, id, R.n() & 1 ? 'S' : 'B', sh, 1000 + R.n() % (seed % 2 ? 40 : 4000))); ids.push_back(id); live[id] = {l, sh}; }
      else { size_t k = R.n() % ids.size(); u64 id = ids[k]; auto it = live.find(id); if (it == live.end()) { ids[k] = ids.back(); ids.pop_back(); continue; } auto [l, sh] = it->second;
        if (r < 70) { u32 d = 1 + R.n() % sh; if (d >= sh) { go(del(l, id)); live.erase(it); } else { go(cxl(l, id, d)); it->second.second -= d; } }
        else if (r < 85) { u32 d = 1 + R.n() % sh; go(exec(l, id, d)); if (d >= sh) live.erase(it); else it->second.second -= d; }
        else if (r < 93) { go(del(l, id)); live.erase(it); }
        else { u64 nid = ref++; u32 nsh = 1 + R.n() % 300; go(rep(l, id, nid, nsh, 1000 + R.n() % 40)); live.erase(it); live[nid] = {l, nsh}; ids.push_back(nid); } }
      if (i % 250 == 0) ok = b->lis.consistent_with(*b);
    }
    CHECK(ok && b->lis.consistent_with(*b) && b->lis.updates > 100);
  }
  printf("bbo         : published top-of-book == actual best after every checkpoint (4 seeds x 40k ops)\n");
}

// Sharded multi-threaded pipeline must produce a book IDENTICAL to the single-threaded one, for any shard count,
// including with tiny rings (forces producer back-pressure) and messages with locate 0.
static void test_pipeline() {
  Rng R{0xFEED5ull}; std::vector<B> msgs; std::vector<u64> ids; std::unordered_map<u64, std::pair<u16, u32>> live; u64 ref = 1;
  for (int i = 0; i < 300000; ++i) {
    u32 r = R.n() % 100;
    if (r < 50 || ids.empty()) { u16 l = 1 + (R.n() % 3 == 0 ? R.n() % 5 : R.n() % 60); u64 id = ref++; u32 sh = 1 + R.n() % 400; msgs.push_back(add(l, id, R.n() & 1 ? 'S' : 'B', sh, 1000 + R.n() % 200, R.n() & 1)); ids.push_back(id); live[id] = {l, sh}; }
    else if (r < 52) { B s = mk('S', 0, 12); s.b[11] = 'Q'; msgs.push_back(s); }
    else { size_t k = R.n() % ids.size(); u64 id = ids[k]; auto it = live.find(id); if (it == live.end()) { ids[k] = ids.back(); ids.pop_back(); continue; } auto [l, sh] = it->second;
      if (r < 70) { u32 d = 1 + R.n() % sh; if (d >= sh) { msgs.push_back(del(l, id)); live.erase(it); } else { msgs.push_back(cxl(l, id, d)); it->second.second -= d; } }
      else if (r < 85) { u32 d = 1 + R.n() % sh; msgs.push_back(exec(l, id, d)); if (d >= sh) live.erase(it); else it->second.second -= d; }
      else if (r < 92) { msgs.push_back(del(l, id)); live.erase(it); }
      else { u64 nid = ref++; u32 nsh = 1 + R.n() % 400; msgs.push_back(rep(l, id, nid, nsh, 1000 + R.n() % 200)); live.erase(it); live[nid] = {l, nsh}; ids.push_back(nid); } }
  }
  BookBuilder ref_book(1 << 18, 16 << 20); itch::ParseStats rst; for (auto& m : msgs) itch::dispatch(m.b, m.n, ref_book, rst);
  u32 rn; u64 want = ref_book.state_hash(&rn);
  for (int S : {1, 2, 3, 4, 7}) for (u32 slots : {1024u, 65536u}) {
    Pipeline<> p(S, 1 << 18, 16 << 20, slots, false, 3);
    for (auto& m : msgs) p.feed(m.b, m.n, 1); p.finish();
    u32 n; bool ok = p.state_hash(&n) == want && n == rn && p.live_orders() == ref_book.live_orders() && p.parse_stats().msgs == rst.msgs && p.counters().adds == ref_book.c.adds &&
                     p.counters().execs == ref_book.c.execs && p.counters().unknown_ref == 0 && p.applied() == msgs.size();
    CHECK(ok); if (!ok) printf("  pipeline S=%d slots=%u mismatch\n", S, slots);
  }
  printf("pipeline    : sharded (1,2,3,4,7 threads x tiny/large rings) == single-thread book, %zu msgs\n", msgs.size());
}

// ---------- sequencer simulation ----------
struct SimSink { u64 next = 1, delivered = 0, lost = 0, bad = 0; std::vector<u64> lost_from, lost_n;
  void deliver(const u8* m, u32 len, bool) { u64 s = ld64(m); if (len < 19 || len > 50 || s != next) { ++bad; } if (len < 9 || m[8] != (u8)len) ++bad; for (u32 i = 9; i < len; ++i) if (m[i] != (u8)(s * 31 + i)) { ++bad; break; } next = s + 1; ++delivered; }
  void on_lost(u64 first, u64 n) { if (first != next) ++bad; lost += n; next = first + n; lost_from.push_back(first); lost_n.push_back(n); } };
struct Ev { u64 t; int line; std::vector<u8> d; bool operator>(const Ev& o) const { return t > o.t; } };
struct SimNet; 
struct SimReq { SimNet* net; void request(u64 seq, u16 count); };
struct SimNet {
  std::priority_queue<Ev, std::vector<Ev>, std::greater<Ev>> q; u64 now = 0; Rng R; double loss_rt = 0; u64 rtt_lo = 300000, rtt_hi = 2000000; u64 reqs = 0;
  std::vector<std::vector<u8>> msgs; char session[10] = {'T','E','S','T','S','E','S','S','0','1'};
  std::vector<u8> packet(u64 first, u32 n) { std::vector<u8> p(20); memcpy(p.data(), session, 10); st64(&p[10], first); st16(&p[18], (u16)n); for (u32 i = 0; i < n; ++i) { auto& m = msgs[first - 1 + i]; u8 h[2]; st16(h, (u16)m.size()); p.insert(p.end(), h, h + 2); p.insert(p.end(), m.begin(), m.end()); } return p; }
  std::vector<u8> ctl(u64 seq, u16 count) { std::vector<u8> p(20); memcpy(p.data(), session, 10); st64(&p[10], seq); st16(&p[18], count); return p; }
};
void SimReq::request(u64 seq, u16 count) {
  ++net->reqs; u64 e = std::min<u64>(net->msgs.size() + 1, seq + count); u64 i = seq;
  while (i < e) { u32 k = (u32)std::min<u64>(e - i, 1 + net->R.n() % 30); u64 t = net->now + net->rtt_lo + net->R.n() % (net->rtt_hi - net->rtt_lo); if (net->R.u() >= net->loss_rt) net->q.push({t, 2, net->packet(i, k)}); i += k; }
}
struct Scn { const char* name; u64 N; double loss[2], dup, jitter_ms; int blackout_pkts; double loss_rt; bool dead_rt; bool lineB; };
static void sim(const Scn& sc, int seed) {
  SimNet net; net.R = Rng{0x5EEDull * seed + 99}; net.loss_rt = sc.dead_rt ? 1.0 : sc.loss_rt;
  for (u64 i = 1; i <= sc.N; ++i) { u32 len = 19 + net.R.n() % 32; std::vector<u8> m(len); st64(m.data(), i); m[8] = (u8)len; for (u32 k = 9; k < len; ++k) m[k] = (u8)(i * 31 + k); net.msgs.push_back(std::move(m)); }
  SimSink sink; SimReq rq{&net}; auto seq = std::make_unique<mold::Sequencer<SimSink, SimReq>>(sink, rq, 1500000, 4000000, sc.dead_rt ? 5 : 12);
  u64 t = 0; u64 i = 1; u32 pk = 0; std::vector<std::pair<u64, u64>> blackout;
  while (i <= sc.N) { u32 k = 1 + net.R.n() % 30; k = (u32)std::min<u64>(k, sc.N - i + 1); t += 10000 + net.R.n() % 20000; ++pk;
    bool bo = sc.blackout_pkts && pk >= 300 && pk < 300 + (u32)sc.blackout_pkts;
    for (int l = 0; l < (sc.lineB ? 2 : 1); ++l) { if (bo || net.R.u() < sc.loss[l]) continue; u64 dt = (u64)(net.R.u() * sc.jitter_ms * 1e6); net.q.push({t + dt, l, net.packet(i, k)}); if (net.R.u() < sc.dup) net.q.push({t + dt + net.R.n() % 500000, l, net.packet(i, k)}); }
    if (pk % 40 == 0) for (int l = 0; l < (sc.lineB ? 2 : 1); ++l) net.q.push({t, l, net.ctl(i + k, 0)});             // heartbeat
    i += k; }
  for (int rep = 0; rep < 400; ++rep) for (int l = 0; l < (sc.lineB ? 2 : 1); ++l) net.q.push({t + 3000000ull * rep + 1000000, l, net.ctl(sc.N + 1, mold::END_OF_SESSION)});   // EOS + continuing heartbeats
  for (net.now = 0; net.now < t + 2000000000ull && !seq->complete(); net.now += 100000) {
    while (!net.q.empty() && net.q.top().t <= net.now) { Ev e = net.q.top(); net.q.pop(); seq->on_packet(e.d.data(), e.d.size(), e.line, net.now); }
    seq->poll(net.now);
  }
  const auto& s = seq->st; bool ok = sink.bad == 0 && seq->complete();
  if (sc.dead_rt) ok = ok && sink.lost > 0 && sink.delivered + sink.lost == sc.N && s.lost_msgs == sink.lost;          // loss is reported and exactly accounted
  else ok = ok && sink.delivered == sc.N && sink.lost == 0;                                                              // everything delivered exactly once, in order
  CHECK(ok);
  if (!ok) printf("  scenario %s seed %d: delivered %llu/%llu lost %llu bad %llu complete=%d\n", sc.name, seed, (unsigned long long)sink.delivered, (unsigned long long)sc.N, (unsigned long long)sink.lost, (unsigned long long)sink.bad, (int)seq->complete());
}
static void test_sequencer() {
  Scn scns[] = {
    {"clean A only", 30000, {0, 0}, 0, 0, 0, 0, false, false}, {"clean A+B", 30000, {0, 0}, 0, 0, 0, 0, false, true},
    {"reorder (jitter 4ms)", 30000, {0, 0}, 0, 4, 0, 0, false, false}, {"dup + jitter", 30000, {0, 0}, 0.2, 3, 0, 0, false, true},
    {"A 10% loss, B clean", 30000, {0.1, 0}, 0, 2, 0, 0, false, true}, {"independent 10% loss", 30000, {0.1, 0.1}, 0.05, 3, 0, 0, false, true},
    {"A only 8% loss (needs retrans)", 30000, {0.08, 0}, 0.02, 2, 0, 0, false, false}, {"heavy 30%/30% loss", 30000, {0.3, 0.3}, 0.1, 5, 0, 0, false, true},
    {"blackout both lines", 30000, {0, 0}, 0, 1, 200, 0, false, true}, {"blackout + 40% retrans loss", 30000, {0.02, 0.02}, 0, 1, 150, 0.4, false, true},
    {"dead retransmit server", 30000, {0.01, 0.01}, 0, 1, 100, 0, true, true}};
  for (auto& sc : scns) { int f0 = fails; for (int seed = 1; seed <= 8; ++seed) sim(sc, seed); printf("sequencer   : %-34s 8 seeds %s\n", sc.name, fails == f0 ? "ok" : "FAILED"); }
}

int main(int argc, char** argv) {
  if (argc > 1 && !strcmp(argv[1], "pipe")) { test_pipeline(); printf("%d checks, %s\n", checks, fails ? "FAILURES" : "ALL PASSED"); return fails != 0; }   // (used by the ThreadSanitizer build)
  test_parser(); test_book_scripted(); test_book_fuzz(); test_bbo(); test_pipeline(); test_sequencer();
  printf("\n%d checks, %s\n", checks, fails ? "FAILURES" : "ALL PASSED"); return fails != 0;
}
