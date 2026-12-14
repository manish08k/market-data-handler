// gen_itch.cpp - synthetic NASDAQ ITCH 5.0 trading day (BinaryFILE framing), multi-symbol, with an
// INDEPENDENT oracle (std::unordered_map/std::map, own byte-offset encoder) that writes expected book-state
// hashes at checkpoints so the feed handler's reconstruction can be verified end to end.
// usage: gen_itch out.itch [msgs=8000000] [symbols=3000] [target_live=600000] [seed=1]
#include "util.hpp"
#include <cmath>
#include <string>
#include <map>
#include <unordered_map>
#include <vector>
using namespace fh;
struct Rng { u64 s; u64 next() { u64 z = (s += 0x9E3779B97F4A7C15ull); z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull; z = (z ^ (z >> 27)) * 0x94D049BB133111EBull; return z ^ (z >> 31); }
  double u() { return (next() >> 11) * (1.0 / 9007199254740992.0); } double expo(double m) { return -m * std::log(1.0 - u()); } };

struct Ord { u32 px, sh; u16 loc; u8 side; };
struct Lv { u64 qty = 0; u32 cnt = 0; };
static std::vector<u8> out; static u64 ts = 4ull * 3600 * 1000000000ull, nmsgs = 0, type_cnt[256];
static u64 c_adds, c_del, c_exec, c_exec_sh, c_cxl, c_rep, c_trades, c_trade_sh, c_cross;
static std::unordered_map<u64, Ord> orders;
static std::vector<std::map<u32, Lv>> lv[2];
static u32 NS;

// ---- encoder: explicit offsets straight from the ITCH 5.0 spec (independent of itch50.hpp) ----
struct M { u8 b[64]; u32 n; };
static M begin(char t, u16 loc, u32 len) { M m; memset(m.b, 0, sizeof m.b); m.b[0] = (u8)t; st16(m.b + 1, loc); st16(m.b + 3, 0); st48(m.b + 5, ts); m.n = len; return m; }
static void emit(const M& m) { size_t o = out.size(); out.resize(o + 2 + m.n); st16(&out[o], (u16)m.n); memcpy(&out[o + 2], m.b, m.n); ++nmsgs; ++type_cnt[m.b[0]]; }
static void stock(u8* p, u16 loc) { char s[9]; snprintf(s, sizeof s, "S%06u ", loc); memcpy(p, s, 8); }

static void lv_add(u16 loc, u8 side, u32 px, u32 sh) { Lv& l = lv[side][loc][px]; l.qty += sh; ++l.cnt; }
static void lv_sub(u16 loc, u8 side, u32 px, u32 sh, bool last) { auto& mp = lv[side][loc]; auto it = mp.find(px); it->second.qty -= sh; if (last && --it->second.cnt == 0) mp.erase(it); }
static void o_add(u64 ref, u16 loc, u8 side, u32 px, u32 sh) { orders[ref] = Ord{px, sh, loc, side}; lv_add(loc, side, px, sh); }
static void o_reduce(u64 ref, u32 d) { auto it = orders.find(ref); Ord& o = it->second; bool last = d >= o.sh; if (last) d = o.sh; lv_sub(o.loc, o.side, o.px, d, last); if (last) orders.erase(it); else o.sh -= d; }

static u64 oracle_hash(u32* nsyms) {
  StateHash h; u32 n = 0;
  for (u32 loc = 1; loc <= NS; ++loc) {
    if (lv[0][loc].empty() && lv[1][loc].empty()) continue; ++n; h.mix(loc, 0);
    h.mix(0, lv[0][loc].size()); for (auto it = lv[0][loc].rbegin(); it != lv[0][loc].rend(); ++it) h.mix(((u64)it->first << 32) | it->second.cnt, it->second.qty);
    h.mix(1, lv[1][loc].size()); for (auto it = lv[1][loc].begin(); it != lv[1][loc].end(); ++it) h.mix(((u64)it->first << 32) | it->second.cnt, it->second.qty);
  }
  if (nsyms) *nsyms = n; return h.h;
}

int main(int argc, char** argv) {
  if (argc < 2) { fprintf(stderr, "usage: gen_itch out.itch [msgs] [symbols] [target_live] [seed]\n"); return 1; }
  const u64 N = argc > 2 ? strtoull(argv[2], 0, 10) : 8000000; NS = argc > 3 ? atoi(argv[3]) : 3000;
  const size_t target = argc > 4 ? strtoull(argv[4], 0, 10) : 600000; Rng R{argc > 5 ? strtoull(argv[5], 0, 10) : 1};
  lv[0].resize(NS + 1); lv[1].resize(NS + 1); orders.reserve(target * 2); out.reserve(N * 36);
  std::vector<double> cdf(NS); { double a = 0; for (u32 i = 0; i < NS; ++i) { a += 1.0 / (i + 1); cdf[i] = a; } for (auto& x : cdf) x /= a; }
  std::vector<u32> mid(NS + 1); for (u32 i = 1; i <= NS; ++i) mid[i] = (u32)(std::exp(std::log(5.0) + R.u() * std::log(80.0)) * 100) * 100;   // $5..$400 on a $0.01 tick
  const u32 TICK = 100; u64 next_ref = 100000, next_match = 1; std::vector<u64> cand; cand.reserve(N);
  std::string ck; char buf[256]; u64 prev_match = 0;

  // ---- start of day ----
  { M m = begin('S', 0, 12); m.b[11] = 'O'; emit(m); }
  for (u32 i = 1; i <= NS; ++i) { M m = begin('R', i, 39); stock(m.b + 11, i); m.b[19] = 'Q'; m.b[20] = 'N'; st32(m.b + 21, 100); m.b[25] = 'N'; m.b[26] = 'C'; memcpy(m.b + 27, "Z ", 2); m.b[29] = 'P'; m.b[30] = 'N'; m.b[31] = 'N'; m.b[32] = '1'; m.b[33] = 'N'; m.b[35] = 0; m.b[38] = 'N'; emit(m); }
  for (u32 i = 1; i <= NS; ++i) { M m = begin('H', i, 25); stock(m.b + 11, i); m.b[19] = 'T'; memcpy(m.b + 21, "    ", 4); emit(m); if (i % 7 == 0) { M y = begin('Y', i, 20); stock(y.b + 11, i); y.b[19] = '0'; emit(y); } if (i % 11 == 0) { M l = begin('L', i, 26); memcpy(l.b + 11, "MMKR", 4); stock(l.b + 15, i); l.b[23] = 'Y'; l.b[24] = 'N'; l.b[25] = 'A'; emit(l); } }
  { M m = begin('S', 0, 12); m.b[11] = 'S'; emit(m); } { M m = begin('S', 0, 12); m.b[11] = 'Q'; emit(m); }
  { M v = begin('V', 0, 35); st64(v.b + 11, 1000000000ull); st64(v.b + 19, 2000000000ull); st64(v.b + 27, 3000000000ull); emit(v); }
  { M k = begin('K', 1, 28); stock(k.b + 11, 1); st32(k.b + 19, 36000); k.b[23] = 'A'; st32(k.b + 24, 100000); emit(k); }
  { M j = begin('J', 1, 35); stock(j.b + 11, 1); st32(j.b + 19, 100000); st32(j.b + 23, 105000); st32(j.b + 27, 95000); st32(j.b + 31, 1); emit(j); }
  { M o = begin('h', 2, 21); stock(o.b + 11, 2); o.b[19] = 'Q'; o.b[20] = 'H'; emit(o); }
  { M n = begin('N', 3, 20); stock(n.b + 11, 3); n.b[19] = 'B'; emit(n); }
  for (u32 i = 1; i <= NS / 3; ++i) { M q = begin('Q', i, 40); st64(q.b + 11, 1000 + i); stock(q.b + 19, i); st32(q.b + 27, mid[i]); st64(q.b + 31, next_match++); q.b[39] = 'O'; emit(q); ++c_cross; }

  auto symbol = [&]() -> u16 { double u = R.u(); return (u16)(std::lower_bound(cdf.begin(), cdf.end(), u) - cdf.begin() + 1); };
  auto ppx = [&](u16 loc, u8 side) -> u32 {
    double d = 1 + std::floor(R.u() < 0.9 ? R.expo(6) : R.expo(60)); u32 m = mid[loc]; u32 p;
    if (side == 0) { p = m > (u32)(d + 1) * TICK ? m - (u32)d * TICK : TICK; auto& as = lv[1][loc]; if (!as.empty() && p >= as.begin()->first) p = as.begin()->first - TICK; if (p < TICK) p = TICK; }
    else           { p = m + (u32)d * TICK; auto& bs = lv[0][loc]; if (!bs.empty() && p <= bs.rbegin()->first) p = bs.rbegin()->first + TICK; }
    return p; };
  auto pick = [&]() -> long { for (int t = 0; t < 12 && !cand.empty(); ++t) { size_t n = cand.size(), i = R.u() < 0.7 ? n - 1 - std::min<size_t>(n - 1, (size_t)R.expo(3000)) : R.next() % n;
      if (orders.count(cand[i])) return (long)i; cand[i] = cand.back(); cand.pop_back(); } return -1; };
  auto checkpoint = [&]() { u32 ns; u64 h = oracle_hash(&ns); snprintf(buf, sizeof buf, "ckpt %llu %016llx %zu %u\n", (unsigned long long)nmsgs, (unsigned long long)h, orders.size(), ns); ck += buf; };
  auto do_add = [&]() {
    u16 loc = symbol(); u8 side = R.next() & 1; u32 px = ppx(loc, side); u32 sh = 100 * (1 + (u32)(R.next() % 10)); u64 ref = next_ref++; bool mp = R.u() < 0.06;
    M m = begin(mp ? 'F' : 'A', loc, mp ? 40 : 36); st64(m.b + 11, ref); m.b[19] = side ? 'S' : 'B'; st32(m.b + 20, sh); stock(m.b + 24, loc); st32(m.b + 32, px); if (mp) memcpy(m.b + 36, "NSDQ", 4);
    emit(m); o_add(ref, loc, side, px, sh); cand.push_back(ref); ++c_adds; if (R.u() < 0.02) mid[loc] += (R.next() & 1) ? TICK : (mid[loc] > 10 * TICK ? -(i64)TICK : 0); };
  const u64 tail = N / 100;
  while (nmsgs < N - tail - 8) {
    ts += 20 + R.next() % 2000;
    if (nmsgs % 500000 == 0) checkpoint();
    double err = ((double)target - (double)orders.size()) / (double)target;
    bool seed = orders.size() < target * 7 / 10 && nmsgs < N / 3;
    if (seed || R.u() < std::min(0.8, std::max(0.3, 0.36 + 0.3 * err))) { do_add(); continue; }
    double r = R.u(); long i;
    if (r < 0.03) { u16 loc = symbol(); M m = begin('P', loc, 44); u8 sd = R.next() & 1; st64(m.b + 11, 0); m.b[19] = sd ? 'S' : 'B'; u32 sh = 100 * (1 + R.next() % 5); st32(m.b + 20, sh); stock(m.b + 24, loc); st32(m.b + 32, mid[loc]); prev_match = next_match; st64(m.b + 36, next_match++); emit(m); ++c_trades; c_trade_sh += sh; continue; }
    if (r < 0.0305 && prev_match) { M m = begin('B', 0, 19); st64(m.b + 11, prev_match); emit(m); prev_match = 0; continue; }
    if ((i = pick()) < 0) { do_add(); continue; }
    u64 ref = cand[i]; Ord o = orders[ref];
    if (r < 0.12) {                                                        // E / C: executions
      u32 sh = (R.u() < 0.5 || o.sh == 1) ? o.sh : 1 + (u32)(R.next() % (o.sh - 1)); bool c = R.u() < 0.03;
      M m = begin(c ? 'C' : 'E', o.loc, c ? 36 : 31); st64(m.b + 11, ref); st32(m.b + 19, sh); st64(m.b + 23, next_match++); if (c) { m.b[31] = 'Y'; st32(m.b + 32, o.px + 100); }
      emit(m); o_reduce(ref, sh); ++c_exec; c_exec_sh += sh; if (sh == o.sh) { cand[i] = cand.back(); cand.pop_back(); }
    } else if (r < 0.20 && o.sh > 1) {                                      // X: partial cancel
      u32 d = 1 + (u32)(R.next() % (o.sh - 1)); M m = begin('X', o.loc, 23); st64(m.b + 11, ref); st32(m.b + 19, d); emit(m); o_reduce(ref, d); ++c_cxl;
    } else if (r < 0.34) {                                                  // U: replace
      u64 nref = next_ref++; u32 px = ppx(o.loc, o.side), sh = 100 * (1 + (u32)(R.next() % 10));
      M m = begin('U', o.loc, 35); st64(m.b + 11, ref); st64(m.b + 19, nref); st32(m.b + 27, sh); st32(m.b + 31, px); emit(m);
      o_reduce(ref, o.sh); o_add(nref, o.loc, o.side, px, sh); cand[i] = nref; ++c_rep;
    } else {                                                                // D: delete
      M m = begin('D', o.loc, 19); st64(m.b + 11, ref); emit(m); o_reduce(ref, o.sh); cand[i] = cand.back(); cand.pop_back(); ++c_del;
    }
  }
  // ---- closing: imbalance indicators, closing crosses, end of day ----
  while (nmsgs < N - 8) { ts += 1000; u16 loc = symbol(); M m = begin('I', loc, 50); st64(m.b + 11, 5000); st64(m.b + 19, 1200); m.b[27] = 'B'; stock(m.b + 28, loc); st32(m.b + 36, mid[loc] + 500); st32(m.b + 40, mid[loc] + 100); st32(m.b + 44, mid[loc]); m.b[48] = 'C'; m.b[49] = 'L'; emit(m); }
  for (u32 i = 1; i <= 3; ++i) { M q = begin('Q', i, 40); st64(q.b + 11, 7000 + i); stock(q.b + 19, i); st32(q.b + 27, mid[i]); st64(q.b + 31, next_match++); q.b[39] = 'C'; emit(q); ++c_cross; }
  { M m = begin('S', 0, 12); m.b[11] = 'M'; emit(m); } { M m = begin('S', 0, 12); m.b[11] = 'E'; emit(m); } { M m = begin('S', 0, 12); m.b[11] = 'C'; emit(m); }
  checkpoint();
  FILE* f = fopen(argv[1], "wb"); fwrite(out.data(), 1, out.size(), f); fclose(f);
  std::string ex = std::string(argv[1]) + ".expected"; f = fopen(ex.c_str(), "w"); u32 ns; u64 h = oracle_hash(&ns);
  fprintf(f, "msgs %llu\nlive %zu\nsyms_with_book %u\nhash %016llx\nadds %llu\ndeletes %llu\nexecs %llu\nexec_shares %llu\ncancels %llu\nreplaces %llu\ntrades %llu\ntrade_shares %llu\ncrosses %llu\n",
          (unsigned long long)nmsgs, orders.size(), ns, (unsigned long long)h, (unsigned long long)(type_cnt['A'] + type_cnt['F']), (unsigned long long)c_del, (unsigned long long)c_exec,
          (unsigned long long)c_exec_sh, (unsigned long long)c_cxl, (unsigned long long)c_rep, (unsigned long long)c_trades, (unsigned long long)c_trade_sh, (unsigned long long)type_cnt['Q']);
  for (int t = 0; t < 256; ++t) if (type_cnt[t]) fprintf(f, "type_%c %llu\n", t, (unsigned long long)type_cnt[t]);
  fputs(ck.c_str(), f); fclose(f);
  fprintf(stderr, "wrote %s: %llu msgs, %.1f MB (%.1f B/msg), live=%zu, symbols with book=%u, hash=%016llx\n", argv[1], (unsigned long long)nmsgs, out.size() / 1e6, (double)out.size() / nmsgs, orders.size(), ns, (unsigned long long)h);
  fprintf(stderr, "mix: A=%llu F=%llu D=%llu U=%llu X=%llu E=%llu C=%llu P=%llu Q=%llu I=%llu\n", (unsigned long long)type_cnt['A'], (unsigned long long)type_cnt['F'], (unsigned long long)type_cnt['D'], (unsigned long long)type_cnt['U'], (unsigned long long)type_cnt['X'], (unsigned long long)type_cnt['E'], (unsigned long long)type_cnt['C'], (unsigned long long)type_cnt['P'], (unsigned long long)type_cnt['Q'], (unsigned long long)type_cnt['I']);
}
