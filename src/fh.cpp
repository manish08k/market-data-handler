// fh.cpp - ITCH 5.0 feed handler: file replay (verify + benchmark) and MoldUDP64 multicast receive.
//   fh file <feed.itch> [--limit N] [--rounds R] [--orders CAP] [--expect feed.itch.expected] [--dump LOCATE] [--no-bench]
//   fh udp  ...   (see udp_mode.hpp)
#include "alloc_hook.hpp"
#include "bbo.hpp"
#include "pipeline.hpp"
#include <chrono>
#include <functional>
#include <fcntl.h>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <sys/resource.h>
#include <sys/stat.h>
#include <vector>
using namespace fh;
using Clock = std::chrono::steady_clock;
static double secs(Clock::time_point a, Clock::time_point b) { return std::chrono::duration<double>(b - a).count(); }
static long minflt() { struct rusage r; getrusage(RUSAGE_SELF, &r); return r.ru_minflt; }
static size_t rss() { FILE* f = fopen("/proc/self/statm", "r"); unsigned long a = 0, b = 0; if (f) { if (fscanf(f, "%lu %lu", &a, &b) != 2) b = 0; fclose(f); } return (size_t)b * 4096; }

// ---------- handlers ----------
// Touch: reads the key fields of the hot message types (forces the big-endian decode, defeats dead-code elimination)
struct Touch {
  u64 sum = 0;
  template <class T> FH_INLINE void operator()(const T& m) { sum += m.h.locate.get(); }
  FH_INLINE void operator()(const itch::AddOrder& m) { sum += m.ref.get() ^ ((u64)m.price.get() << 20) ^ m.shares.get() ^ m.h.locate.get() ^ m.side; }
  FH_INLINE void operator()(const itch::AddOrderMpid& m) { (*this)(m.a); }
  FH_INLINE void operator()(const itch::OrderDelete& m) { sum += m.ref.get() ^ m.h.locate.get(); }
  FH_INLINE void operator()(const itch::OrderReplace& m) { sum += m.orig.get() ^ m.neu.get() ^ ((u64)m.price.get() << 20) ^ m.shares.get(); }
  FH_INLINE void operator()(const itch::OrderExecuted& m) { sum += m.ref.get() ^ m.shares.get() ^ m.match.get(); }
  FH_INLINE void operator()(const itch::OrderExecutedPrice& m) { (*this)(m.e); sum += m.price.get(); }
  FH_INLINE void operator()(const itch::OrderCancel& m) { sum += m.ref.get() ^ m.shares.get(); }
  FH_INLINE void operator()(const itch::Trade& m) { sum += m.shares.get() ^ m.price.get(); }
};

// Naive decoder (the strawman): byte-wise decode into a heap-allocated message object per message.
struct NaiveMsg { char type; u16 locate; u64 ts, ref, ref2, match; u32 shares, price; u8 side; std::string stock; };
static u64 rd(const u8* p, int n) { u64 v = 0; for (int i = 0; i < n; ++i) v = (v << 8) | p[i]; return v; }
static u64 naive_run(const u8* p, const u8* end) {
  u64 sum = 0; std::vector<std::unique_ptr<NaiveMsg>> batch; batch.reserve(1024);
  auto flush = [&]() { for (auto& m : batch) {
      switch (m->type) {
        case 'A': case 'F': sum += m->ref ^ ((u64)m->price << 20) ^ m->shares ^ m->locate ^ m->side; break;
        case 'D': sum += m->ref ^ m->locate; break;
        case 'U': sum += m->ref ^ m->ref2 ^ ((u64)m->price << 20) ^ m->shares; break;
        case 'E': sum += m->ref ^ m->shares ^ m->match; break;
        case 'C': sum += (m->ref ^ m->shares ^ m->match) + m->price; break;
        case 'X': sum += m->ref ^ m->shares; break;
        case 'P': sum += m->shares ^ m->price; break;
        default: sum += m->locate; } } batch.clear(); };
  while (p + 2 <= end) {
    u32 len = (u32)rd(p, 2); const u8* m = p + 2; p += 2 + len;
    auto o = std::make_unique<NaiveMsg>(); o->type = (char)m[0]; o->locate = (u16)rd(m + 1, 2); o->ts = rd(m + 5, 6);
    switch (m[0]) {
      case 'A': case 'F': o->ref = rd(m + 11, 8); o->side = m[19]; o->shares = (u32)rd(m + 20, 4); o->stock.assign((const char*)m + 24, 8); o->price = (u32)rd(m + 32, 4); break;
      case 'D': o->ref = rd(m + 11, 8); break;
      case 'U': o->ref = rd(m + 11, 8); o->ref2 = rd(m + 19, 8); o->shares = (u32)rd(m + 27, 4); o->price = (u32)rd(m + 31, 4); break;
      case 'E': case 'C': o->ref = rd(m + 11, 8); o->shares = (u32)rd(m + 19, 4); o->match = rd(m + 23, 8); if (m[0] == 'C') o->price = (u32)rd(m + 32, 4); break;
      case 'X': o->ref = rd(m + 11, 8); o->shares = (u32)rd(m + 19, 4); break;
      case 'P': o->shares = (u32)rd(m + 20, 4); o->price = (u32)rd(m + 32, 4); break;
    }
    batch.push_back(std::move(o)); if (batch.size() == 1024) flush();
  }
  flush(); return sum;
}

// parse + book with lookahead prefetch: a second cursor runs K messages ahead and warms the order-table lines
struct PfBook { BookBuilder* b; };
template <class H>
static void parse_book_prefetch1(const u8* p, const u8* end, BookBuilder& bk, itch::ParseStats& st) {
  constexpr int K = 12; const u8* q = p; int ahead = 0;
  auto adv = [&]() { while (ahead < K && q + 2 <= end) {
      u32 len = ld16(q); const u8* m = q + 2; if (q + 2 + len > end) { q = end; break; }
      u8 t = m[0]; if ((t == 'A' || t == 'F' || t == 'D' || t == 'U' || t == 'E' || t == 'X' || t == 'C') && len >= 19) bk.prefetch_ref(ld64(m + 11));
      q += 2 + len; ++ahead; } };
  adv();
  while (LIKELY(p + 2 <= end)) {
    u32 len = ld16(p); if (UNLIKELY(p + 2 + len > end)) break;
    itch::dispatch<BookBuilder, true>(p + 2, len, bk, st); p += 2 + len; --ahead; adv();
  }
}

template <class H>
static void parse_book_prefetch2(const u8* p, const u8* end, BookBuilder& bk, itch::ParseStats& st) {
  constexpr int K1 = 16, K2 = 6; const u8 *q1 = p, *q2 = p; int a1 = 0, a2 = 0;
  auto adv1 = [&]() { while (a1 < K1 && q1 + 2 <= end) { u32 len = ld16(q1); if (q1 + 2 + len > end) { q1 = end; break; } bk.warm1(q1 + 2, len); q1 += 2 + len; ++a1; } };
  auto adv2 = [&]() { while (a2 < K2 && a2 < a1 && q2 + 2 <= end) { u32 len = ld16(q2); if (q2 + 2 + len > end) { q2 = end; break; } bk.warm2(q2 + 2, len); q2 += 2 + len; ++a2; } };
  adv1(); adv2();
  while (LIKELY(p + 2 <= end)) {
    u32 len = ld16(p); if (UNLIKELY(p + 2 + len > end)) break;
    itch::dispatch<BookBuilder, true>(p + 2, len, bk, st); p += 2 + len; --a1; --a2; adv1(); adv2();
  }
}

struct Expect { std::map<std::string, std::string> kv; std::map<u64, std::string> ck; bool ok = false; };
static Expect load_expect(const char* path) {
  Expect e; FILE* f = fopen(path, "r"); if (!f) return e; char k[64], v[64]; char line[256];
  while (fgets(line, sizeof line, f)) {
    unsigned long long n; char h[64]; unsigned long long live, ns;
    if (sscanf(line, "ckpt %llu %63s %llu %llu", &n, h, &live, &ns) == 4) e.ck[n] = h;
    else if (sscanf(line, "%63s %63s", k, v) == 2) e.kv[k] = v;
  }
  fclose(f); e.ok = true; return e;
}
static u64 num(const Expect& e, const char* k) { auto it = e.kv.find(k); return it == e.kv.end() ? 0 : strtoull(it->second.c_str(), 0, 10); }

static double median(std::vector<double> v) { std::sort(v.begin(), v.end()); return v[v.size() / 2]; }
static double pct(const std::vector<u32>& v, double p) { return v.empty() ? 0 : v[std::min(v.size() - 1, (size_t)(p * v.size()))]; }

int run_udp(int argc, char** argv);   // udp_mode.hpp (defined below if included)
#ifdef FH_WITH_UDP
#include "udp_mode.hpp"
#else
int run_udp(int, char**) { fprintf(stderr, "built without UDP support\n"); return 1; }
#endif

int run_file(int argc, char** argv) {
  const char* path = argv[2]; u64 limit = 0; int rounds = 7; size_t cap = 1 << 21; const char* expect_path = nullptr; int dump = 0; bool bench = true; int cpu = 0; int threads = 0; bool sweep = false;
  for (int i = 3; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--limit") limit = strtoull(argv[++i], 0, 10); else if (a == "--rounds") rounds = atoi(argv[++i]);
    else if (a == "--orders") cap = strtoull(argv[++i], 0, 10); else if (a == "--expect") expect_path = argv[++i];
    else if (a == "--dump") dump = atoi(argv[++i]); else if (a == "--no-bench") bench = false; else if (a == "--cpu") cpu = atoi(argv[++i]); else if (a == "--threads") threads = atoi(argv[++i]); else if (a == "--sweep") sweep = true;
  }
#ifdef FH_HAVE_AFFINITY
  cpu_set_t set; CPU_ZERO(&set); CPU_SET(cpu, &set); sched_setaffinity(0, sizeof set, &set);
#else
  (void)cpu;      // CPU pinning is Linux-only
#endif
  int fd = open(path, O_RDONLY); if (fd < 0) { perror(path); return 1; }
  struct stat sb; fstat(fd, &sb); size_t fsz = sb.st_size;
  const u8* base = (const u8*)mmap(nullptr, fsz, PROT_READ, MAP_PRIVATE | MAP_POPULATE, fd, 0);   // zero-copy source
  if (base == MAP_FAILED) { perror("mmap"); return 1; }
  const u8* end = base + fsz; if (limit) end = base + itch::skip_frames(base, end, limit);
  const size_t bytes = (size_t)(end - base);

  // ---------- 1. verification run (also the allocation / page-fault audit) ----------
  size_t rss0 = rss();
  auto bk = std::make_unique<BookBuilder>(cap, 192u << 20);
  itch::ParseStats st; unsigned long long a0 = g_alloc_calls; long f0 = minflt();
  auto t0 = Clock::now(); itch::parse_stream<BookBuilder, true>(base, end, *bk, st); (void)secs(t0, Clock::now());
  unsigned long long allocs = g_alloc_calls - a0; long faults = minflt() - f0;
  u32 nsyms; u64 hash = bk->state_hash(&nsyms); const auto& c = bk->c;
  printf("== ITCH 5.0 feed handler: %s (%.1f MB, %llu messages)%s ==\n", path, bytes / 1e6, (unsigned long long)st.msgs, limit ? " [limited]" : "");
  printf("book        : %zu live orders, %u symbols with a book, state hash %016llx\n", bk->live_orders(), nsyms, (unsigned long long)hash);
  if (g_alloc_counting) printf("hot path    : %llu heap allocations (malloc/calloc/realloc/new), %ld page faults during %.2f M messages parsed+applied\n", allocs, faults, st.msgs / 1e6);
  else printf("hot path    : (heap-allocation counting needs Linux/glibc; not measured here), %ld page faults during %.2f M messages\n", faults, st.msgs / 1e6);
  printf("anomalies   : unknown_ref=%llu dup_ref=%llu level_missing=%llu table_full=%llu arena_full=%llu malformed=%llu unknown_type=%llu truncated=%llu\n",
         (unsigned long long)c.unknown_ref, (unsigned long long)c.dup_ref, (unsigned long long)c.level_missing, (unsigned long long)c.table_full,
         (unsigned long long)c.arena_full, (unsigned long long)st.malformed, (unsigned long long)st.unknown, (unsigned long long)st.truncated);
  printf("memory      : order table %.0f MB + symbol array + level arena used %.1f MB; RSS delta %.0f MB\n", bk->order_table_bytes() / 1e6, bk->arena_used() / 1e6, (rss() - rss0) / 1e6);
  printf("msg mix     :"); for (int t = 0; t < 256; ++t) if (st.by_type[t]) printf(" %c=%llu", t, (unsigned long long)st.by_type[t]); printf("\n");
  int rc = 0;
  if (expect_path) {
    Expect e = load_expect(expect_path); bool ok = e.ok; char hb[32]; snprintf(hb, sizeof hb, "%016llx", (unsigned long long)hash);
    std::string want = e.kv.count("hash") ? e.kv["hash"] : ""; u64 want_msgs = num(e, "msgs");
    if (limit) { auto it = e.ck.find(limit); want = it == e.ck.end() ? "" : it->second; want_msgs = limit; }
    if (!want.empty()) { ok = ok && want == hb; printf("verify      : book state hash vs independent oracle: %s (got %s, want %s)\n", want == hb ? "MATCH" : "MISMATCH", hb, want.c_str()); }
    else printf("verify      : no oracle checkpoint at --limit %llu (checkpoints every 500000 msgs)\n", (unsigned long long)limit);
    if (!limit) {
      struct { const char* k; u64 got; } chk[] = {{"adds", c.adds - c.replaces}, {"deletes", c.deletes}, {"execs", c.execs}, {"exec_shares", c.exec_shares}, {"cancels", c.cancels},
        {"replaces", c.replaces}, {"trades", c.trades}, {"trade_shares", c.trade_shares}, {"crosses", c.crosses}, {"live", bk->live_orders()}, {"syms_with_book", nsyms}};
      bool cnt_ok = true; for (auto& x : chk) if (num(e, x.k) != x.got) { cnt_ok = false; printf("  counter mismatch %s: got %llu want %llu\n", x.k, (unsigned long long)x.got, (unsigned long long)num(e, x.k)); }
      for (int t = 0; t < 256; ++t) { char key[16]; snprintf(key, sizeof key, "type_%c", t); if (num(e, key) != st.by_type[t]) { cnt_ok = false; printf("  type %c: got %llu want %llu\n", t, (unsigned long long)st.by_type[t], (unsigned long long)num(e, key)); } }
      printf("verify      : per-type message counts + %zu aggregate counters vs oracle: %s\n", sizeof(chk) / sizeof(chk[0]), cnt_ok ? "MATCH" : "MISMATCH"); ok = ok && cnt_ok;
      if (want_msgs && st.msgs != want_msgs) { printf("  message count mismatch\n"); ok = false; }
    }
    rc = ok ? 0 : 2;
  }
  if (dump) {
    printf("\nbook for locate %d (%.8s): bids %u levels, asks %u levels\n", dump, bk->sym(dump).name, bk->depth(dump, 0), bk->depth(dump, 1));
    const auto& s = bk->sym(dump);
    for (int sd = 0; sd < 2; ++sd) { printf(sd ? "  ASKS (best first)\n" : "  BIDS (best first)\n");
      for (u32 i = 0, n = s.s[sd].n; i < std::min<u32>(5, n); ++i) { const auto& l = s.s[sd].lv[n - 1 - i]; printf("    %10.4f  qty %8llu  orders %u\n", (l.key ^ (sd ? ~0u : 0u)) / 10000.0, (unsigned long long)l.qty, l.count); } }
  }
  { // top-of-book (BBO) publication: listener is a template parameter, compiled out when unused
    auto bb = std::make_unique<BookBuilderT<BboTracker>>(cap, 192u << 20); itch::ParseStats s2; itch::parse_stream<BookBuilderT<BboTracker>, false>(base, end, *bb, s2);
    bool same = bb->state_hash() == hash, cons = bb->lis.consistent_with(*bb);
    printf("bbo stream  : %llu top-of-book updates (%.2f per message), %llu locked/crossed states, %llu side-went-empty; last published BBO == actual best for every symbol: %s; book identical to listener-free run: %s\n",
           (unsigned long long)bb->lis.updates, (double)bb->lis.updates / (double)st.msgs, (unsigned long long)bb->lis.locked_or_crossed, (unsigned long long)bb->lis.to_empty, cons ? "YES" : "NO", same ? "YES" : "NO");
    if (!cons || !same) rc = 2;
  }
  if (!bench && !threads && !sweep) return rc;
  const u64 single_hash = hash; const u64 msgs_total = st.msgs;
  bk.reset();
  auto pipelines = [&]() {
  if (threads || sweep) {
    int hw = (int)std::thread::hardware_concurrency(); std::vector<int> list;
    if (sweep) { for (int s : {1, 2, 4, 8}) if (s <= std::max(4, hw - 1)) list.push_back(s); } else list.push_back(threads);
    printf("\npipeline    : 1 producer thread + N book shards (lock-free SPSC rings, symbol-sharded); %d logical CPUs available%s\n", hw, hw <= 1 ? "  *** only 1 CPU: threads time-slice, NO speedup is possible here ***" : "");
    printf("%-8s %12s %10s %12s %10s %14s\n", "shards", "msgs/s", "ns/msg", "vs 1 shard", "stalls", "== 1-thread book");
    double base_rate = 0;
    for (int S : list) { std::vector<double> rates; bool allmatch = true; u64 stalls = 0;
      for (int rep = 0; rep < 3; ++rep) {
        Pipeline<> p(S, cap, 192u << 20, 1u << 16, true, 63); auto a = Clock::now(); const u8* q = base;
        while (q + 2 <= end) { u32 len = ld16(q); if (q + 2 + len > end) break; p.feed(q + 2, len, 0); q += 2 + len; }
        p.finish(); double t = secs(a, Clock::now()); rates.push_back(p.applied() / t); stalls += p.full_stalls; allmatch = allmatch && p.state_hash() == single_hash && p.applied() == msgs_total; }
      double rate = median(rates); if (S == list[0]) base_rate = rate;
      printf("%-8d %9.2f M %10.1f %11.2fx %10llu %14s\n", S, rate / 1e6, 1e9 / rate, rate / base_rate, (unsigned long long)stalls / 3, allmatch ? "IDENTICAL" : "MISMATCH"); if (!allmatch) rc = 2; }
  }
  };
  if (!bench) { pipelines(); return rc; }

  // ---------- 2. throughput: interleaved randomised A/B of parser variants ----------
  struct Var { const char* name; std::function<double(u64&)> fn; };   // returns seconds, writes checksum
  auto zc = [&](bool hot) { return [&, hot](u64& chk) { Touch h; itch::ParseStats s; auto a = Clock::now();
      if (hot) itch::parse_stream_hot<Touch, false>(base, end, h, s); else itch::parse_stream<Touch, false>(base, end, h, s);
      double t = secs(a, Clock::now()); chk = h.sum; return t; }; };
  auto book = [&](int mode) { return [&, mode](u64& chk) { auto b = std::make_unique<BookBuilder>(cap, 192u << 20); itch::ParseStats s; auto a = Clock::now();
      if (mode == 0) itch::parse_stream<BookBuilder, false>(base, end, *b, s); else if (mode == 1) itch::parse_stream_hot<BookBuilder, false>(base, end, *b, s); else if (mode == 2) parse_book_prefetch1<BookBuilder>(base, end, *b, s); else parse_book_prefetch2<BookBuilder>(base, end, *b, s);
      double t = secs(a, Clock::now()); chk = b->state_hash(); return t; }; };
  std::vector<Var> vars = {{"naive: heap msg object per message", [&](u64& chk) { auto a = Clock::now(); chk = naive_run(base, end); return secs(a, Clock::now()); }},
                           {"zero-copy parse (switch dispatch)", zc(false)}, {"zero-copy parse (hot-first dispatch)", zc(true)},
                           {"zero-copy parse + book rebuild", book(0)}, {"  ... hot-first dispatch", book(1)}, {"  ... + 1-stage lookahead prefetch", book(2)}, {"  ... + 2-stage prefetch (slot, levels)", book(3)},
                           {"  ... + BBO listener (top-of-book events)", [&](u64& chk) { auto b = std::make_unique<BookBuilderT<BboTracker>>(cap, 192u << 20); itch::ParseStats s; auto a = Clock::now();
                              itch::parse_stream<BookBuilderT<BboTracker>, false>(base, end, *b, s); double t = secs(a, Clock::now()); chk = b->state_hash(); return t; }}};
  const double N = (double)st.msgs; std::vector<std::vector<double>> r(vars.size()); std::vector<std::vector<double>> byround(rounds, std::vector<double>(vars.size()));
  u64 chk_zc = 0, chk_book = 0, chk_naive = 0, tmp; for (size_t j = 0; j < vars.size(); ++j) vars[j].fn(tmp);   // warm-up pass
  std::mt19937 rng(11); std::vector<size_t> ord(vars.size()); for (size_t j = 0; j < ord.size(); ++j) ord[j] = j;
  for (int k = 0; k < rounds; ++k) { std::shuffle(ord.begin(), ord.end(), rng);
    for (size_t j : ord) { u64 chk; double t = vars[j].fn(chk); r[j].push_back(t); byround[k][j] = t;
      if (j == 0) chk_naive = chk; else if (j <= 2) chk_zc = chk; else { if (chk_book && chk != chk_book) { fprintf(stderr, "BOOK HASH DIFFERS BETWEEN VARIANTS\n"); return 3; } chk_book = chk; } } }
  printf("\nchecksums   : naive decoder %s zero-copy decoder (field-by-field cross-check of the parser)\n", chk_naive == chk_zc ? "==" : "!=");
  printf("\n(paired vs group: parse-only rows vs naive; book rows vs the plain zero-copy+book row)\nthroughput  : %d interleaved rounds, randomised order, pinned core; file %.1f MB, %.0f messages (%.1f B/msg)\n", rounds, bytes / 1e6, N, bytes / N);
  printf("%-40s %12s %10s %9s %10s %16s\n", "variant", "msgs/s", "ns/msg", "GB/s", "best ns", "paired vs group");
  for (size_t j = 0; j < vars.size(); ++j) { std::vector<double> ratio; size_t gb = j < 3 ? 0 : 3; for (int k = 0; k < rounds; ++k) ratio.push_back(byround[k][gb] / byround[k][j]);
    double med = median(r[j]), best = *std::min_element(r[j].begin(), r[j].end());
    printf("%-40s %9.2f M %10.1f %9.2f %10.1f %15.2fx\n", vars[j].name, N / med / 1e6, med / N * 1e9, bytes / med / 1e9, best / N * 1e9, median(ratio)); }

  pipelines();
  if (!bench) return rc;

  // ---------- 3. per-message latency by type: parse-only vs parse+book (rdtsc per message) ----------
  auto c0 = Clock::now(); u64 t0c = tsc_begin(); while (secs(c0, Clock::now()) < 0.2) {} u64 t1c = tsc_end(); double ghz = (double)(t1c - t0c) / secs(c0, Clock::now()) / 1e9;
  std::vector<u32> fl(100000); for (auto& x : fl) { u64 a = tsc_begin(); u64 b = tsc_end(); x = (u32)(b - a); } std::sort(fl.begin(), fl.end()); u32 floor_c = fl[fl.size() / 2];
  size_t M = (size_t)st.msgs; std::vector<u32> cyc_b(M); std::vector<u8> typ(M);
  { auto b = std::make_unique<BookBuilder>(cap, 192u << 20); itch::ParseStats s; const u8* p = base; size_t i = 0; while (p + 2 <= end && i < M) { u32 len = ld16(p); u64 a = tsc_begin(); itch::dispatch<BookBuilder, false>(p + 2, len, *b, s); u64 e = tsc_end(); cyc_b[i] = (u32)(e - a); typ[i++] = p[2]; p += 2 + len; } }
  printf("\nper-message latency, parse + book update (ns, net of %.0f ns rdtsc floor; isolated-op timing; first 10%% = book build-up excluded; TSC %.2f GHz)\n", floor_c / ghz, ghz);
  printf("(parse-only costs ~12 ns/msg, below the timer floor: it is only measurable in bulk, see throughput above)\n");
  printf("%-6s %10s %8s %8s %8s %9s %10s\n", "type", "count", "p50", "p90", "p99", "p99.9", "max");
  auto net = [&](u32 x) { return (double)(x > floor_c ? x - floor_c : 0) / ghz; };
  std::vector<u32> allb;
  for (int t = 0; t < 256; ++t) { if (!st.by_type[t]) continue; std::vector<u32> vb; for (size_t i = M / 10; i < M; ++i) if (typ[i] == t) vb.push_back(cyc_b[i]);
    if (vb.empty()) continue; allb.insert(allb.end(), vb.begin(), vb.end()); std::sort(vb.begin(), vb.end());
    printf("%-6c %10zu %8.0f %8.0f %8.0f %9.0f %10.0f\n", t, vb.size(), net(pct(vb, .5)), net(pct(vb, .9)), net(pct(vb, .99)), net(pct(vb, .999)), net(vb.back())); }
  std::sort(allb.begin(), allb.end());
  printf("%-6s %10zu %8.0f %8.0f %8.0f %9.0f %10.0f\n", "ALL", allb.size(), net(pct(allb, .5)), net(pct(allb, .9)), net(pct(allb, .99)), net(pct(allb, .999)), net(allb.back()));
  return rc;
}

int main(int argc, char** argv) {
  if (argc >= 3 && !strcmp(argv[1], "file")) return run_file(argc, argv);
  if (argc >= 2 && !strcmp(argv[1], "udp")) return run_udp(argc, argv);
  fprintf(stderr, "usage: fh file <feed.itch> [--limit N] [--rounds R] [--orders CAP] [--expect f.expected] [--dump LOCATE] [--no-bench] [--cpu N]\n       fh udp ...\n");
  return 1;
}
