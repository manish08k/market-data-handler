// udp_mode.hpp - `fh udp`: MoldUDP64 multicast receive (lines A and B + unicast retransmit channel) -> Sequencer -> ITCH -> book.
#pragma once
#include "mold.hpp"
#include "pipeline.hpp"
#include "hist.hpp"
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

namespace fhnet {
using namespace fh;
static inline u64 now_ns() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return (u64)t.tv_sec * 1000000000ull + t.tv_nsec; }
static inline bool parse_addr(const char* s, sockaddr_in& sa) {
  char ip[64]; int port; if (sscanf(s, "%63[^:]:%d", ip, &port) != 2) return false;
  memset(&sa, 0, sizeof sa); sa.sin_family = AF_INET; sa.sin_port = htons((u16)port); return inet_pton(AF_INET, ip, &sa.sin_addr) == 1;
}
static inline void big_rcvbuf(int fd, int bytes) {
#ifdef SO_RCVBUFFORCE
  if (!setsockopt(fd, SOL_SOCKET, SO_RCVBUFFORCE, &bytes, sizeof bytes)) return;
#endif
  setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bytes, sizeof bytes);       // capped by net.core.rmem_max without CAP_NET_ADMIN
}
static int open_rx(const char* spec, const char* iface, int rcvbuf) {
  sockaddr_in sa; if (!parse_addr(spec, sa)) { fprintf(stderr, "bad address %s\n", spec); return -1; }
  int fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0); int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one); setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof one);
  big_rcvbuf(fd, rcvbuf);
#ifdef SO_TIMESTAMPNS
  setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPNS, &one, sizeof one);      // kernel receive timestamp per packet (CLOCK_REALTIME)
#endif
  if (bind(fd, (sockaddr*)&sa, sizeof sa)) { perror("bind"); return -1; }
  if ((ntohl(sa.sin_addr.s_addr) >> 28) == 0xE) {                       // 224.0.0.0/4 -> join the group
    ip_mreq mr; mr.imr_multiaddr = sa.sin_addr; inet_pton(AF_INET, iface, &mr.imr_interface);
    if (setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mr, sizeof mr)) { perror("IP_ADD_MEMBERSHIP"); return -1; }
  }
  return fd;
}
// batch receive: preallocated buffers + control-message space for the kernel timestamp, one syscall per up-to-32 packets
struct BatchRx {
  static constexpr int B = 32; static constexpr int SZ = 2048;
  alignas(64) u8 buf[B][SZ]; alignas(8) u8 ctrl[B][128]; mmsghdr mm[B]; iovec iov[B];
  BatchRx() { for (int i = 0; i < B; ++i) { iov[i] = {buf[i], SZ}; memset(&mm[i], 0, sizeof mm[i]); mm[i].msg_hdr.msg_iov = &iov[i]; mm[i].msg_hdr.msg_iovlen = 1; } }
  int recv(int fd) { for (int i = 0; i < B; ++i) { mm[i].msg_hdr.msg_control = ctrl[i]; mm[i].msg_hdr.msg_controllen = sizeof ctrl[i]; } return recvmmsg(fd, mm, B, MSG_DONTWAIT, nullptr); }
  u64 kernel_ts(int i) {
#ifdef SCM_TIMESTAMPNS
    for (cmsghdr* c = CMSG_FIRSTHDR(&mm[i].msg_hdr); c; c = CMSG_NXTHDR(&mm[i].msg_hdr, c))
      if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_TIMESTAMPNS) { timespec ts; memcpy(&ts, CMSG_DATA(c), sizeof ts); return (u64)ts.tv_sec * 1000000000ull + ts.tv_nsec; }
#endif
    (void)i; return 0;
  }
};
// single-threaded sink: sequencer -> parse -> book on the receive thread
struct BookSink {
  BookBuilder* b; itch::ParseStats st; u64 lost_ranges = 0, lost_msgs = 0, late_msgs = 0, rx_ns = 0; LatHist hist; u32 cnt = 0, mask = 7;
  FH_INLINE void deliver(const u8* m, u32 len, bool late) {
    itch::dispatch<BookBuilder, true>(m, len, *b, st);
    if (late) ++late_msgs; else if (rx_ns && ((++cnt) & mask) == 0) hist.add(real_ns() - rx_ns);        // kernel rx -> book applied
  }
  void on_lost(u64, u64 n) { ++lost_ranges; lost_msgs += n; }
};
// multi-threaded sink: sequencer -> SPSC rings -> sharded book threads (latency is recorded by the shard that applies it)
struct PipeSink {
  Pipeline<>* p; u64 lost_ranges = 0, lost_msgs = 0, late_msgs = 0, rx_ns = 0;
  FH_INLINE void deliver(const u8* m, u32 len, bool late) { if (late) ++late_msgs; p->feed(m, len, late ? 0 : rx_ns); }
  void on_lost(u64, u64 n) { ++lost_ranges; lost_msgs += n; }
};
struct UdpRequester {
  int fd = -1; sockaddr_in srv{}; bool enabled = false; char session[10] = {0};
  void request(u64 seq, u16 count) {
    if (!enabled) return; mold::Hdr h; memcpy(h.session, session, 10); st64(h.seq.b, seq); st16(h.count.b, count);
    sendto(fd, &h, sizeof h, 0, (sockaddr*)&srv, sizeof srv);
  }
};
struct Cfg { const char *A = nullptr, *B = nullptr, *RT = nullptr, *iface = "127.0.0.1", *expect = nullptr; u64 limit = 0; size_t cap = 1 << 21;
  u64 gap_us = 1500, retry_us = 4000; int max_retries = 10, timeout_s = 60, cpu = 0, rcvbuf = 128 << 20, threads = 0, lat_log2 = 3; bool busy = false; };
struct Outcome { mold::SeqStats st; bool complete = false; double el = 0; unsigned long long allocs = 0; };

template <class Sink, class Flush>
static Outcome drive(const Cfg& c, Sink& sink, Flush flush) {
  int fds[3] = {-1, -1, -1}; fds[0] = open_rx(c.A, c.iface, c.rcvbuf); if (c.B) fds[1] = open_rx(c.B, c.iface, c.rcvbuf); if (fds[0] < 0 || (c.B && fds[1] < 0)) exit(1);
  UdpRequester rq; if (c.RT) { if (!parse_addr(c.RT, rq.srv)) exit(1); rq.fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0); big_rcvbuf(rq.fd, c.rcvbuf); rq.enabled = true; fds[2] = rq.fd;
    sockaddr_in me{}; me.sin_family = AF_INET; inet_pton(AF_INET, c.iface, &me.sin_addr); if (bind(rq.fd, (sockaddr*)&me, sizeof me)) perror("bind retrans"); }
  auto seq = std::make_unique<mold::Sequencer<Sink, UdpRequester>>(sink, rq, c.gap_us * 1000, c.retry_us * 1000, c.max_retries);
  static BatchRx rx; pollfd pf[3]; int nf = 0, lineof[3]; for (int i = 0; i < 3; ++i) if (fds[i] >= 0) { pf[nf] = {fds[i], POLLIN, 0}; lineof[nf++] = i; }
  u64 t_first = 0, t_last_rx = now_ns(); bool got_session = false; Outcome o; unsigned long long a0 = fh::g_alloc_calls;
  while (!seq->complete()) {
    int rc = poll(pf, nf, c.busy ? 0 : 1); u64 now = now_ns();
    if (rc > 0) { for (int k = 0; k < nf; ++k) if (pf[k].revents & POLLIN) {
      for (int rounds = 0; rounds < 64; ++rounds) {
        int n = rx.recv(pf[k].fd); if (n <= 0) break; now = now_ns(); t_last_rx = now; if (!t_first) t_first = now;
        for (int j = 0; j < n; ++j) { const u8* p = rx.buf[j]; size_t len = rx.mm[j].msg_len;
          if (UNLIKELY(!got_session) && len >= sizeof(mold::Hdr)) { memcpy(rq.session, p, 10); got_session = true; }
          sink.rx_ns = rx.kernel_ts(j); seq->on_packet(p, len, lineof[k] > 2 ? 3 : lineof[k], now); }
        flush();
      } } }
    else flush();
    seq->poll(now);
    if ((now - t_last_rx) / 1000000000ull > (u64)c.timeout_s) { fprintf(stderr, "TIMEOUT: no packets for %d s (expected seq %llu, server next %llu)\n", c.timeout_s, (unsigned long long)seq->expected(), (unsigned long long)seq->server_next()); break; }
  }
  u64 t_end = now_ns(); o.allocs = fh::g_alloc_calls - a0; o.complete = seq->complete(); o.st = seq->st; o.el = t_first ? (t_end - t_first) / 1e9 : 0;
  if (rq.enabled && got_session) { mold::Hdr h; memcpy(h.session, rq.session, 10); st64(h.seq.b, 0); st16(h.count.b, mold::END_OF_SESSION); sendto(rq.fd, &h, sizeof h, 0, (sockaddr*)&rq.srv, sizeof rq.srv); }
  return o;
}
} // namespace fhnet

static void print_lat(const char* label, const fh::LatHist& h, unsigned long long late) {
  if (!h.n) { printf("latency     : no kernel timestamps available (%s)\n", label); return; }
  printf("latency     : %s  kernel-rx -> book-applied, %llu sampled in-order messages: p50 %.1f us  p90 %.1f us  p99 %.1f us  p99.9 %.1f us  max %.1f us   (+%llu gap-delayed msgs not included)\n",
         label, (unsigned long long)h.n, h.q(.5) / 1e3, h.q(.9) / 1e3, h.q(.99) / 1e3, h.q(.999) / 1e3, h.mx / 1e3, late);
}

int run_udp(int argc, char** argv) {
  using namespace fhnet; Cfg c;
  for (int i = 2; i < argc; ++i) { std::string a = argv[i];
    if (a == "--a") c.A = argv[++i]; else if (a == "--b") c.B = argv[++i]; else if (a == "--retrans") c.RT = argv[++i]; else if (a == "--iface") c.iface = argv[++i];
    else if (a == "--expect") c.expect = argv[++i]; else if (a == "--limit") c.limit = strtoull(argv[++i], 0, 10); else if (a == "--orders") c.cap = strtoull(argv[++i], 0, 10);
    else if (a == "--gap-us") c.gap_us = strtoull(argv[++i], 0, 10); else if (a == "--retry-us") c.retry_us = strtoull(argv[++i], 0, 10);
    else if (a == "--max-retries") c.max_retries = atoi(argv[++i]); else if (a == "--timeout") c.timeout_s = atoi(argv[++i]); else if (a == "--cpu") c.cpu = atoi(argv[++i]);
    else if (a == "--rcvbuf-mb") c.rcvbuf = atoi(argv[++i]) << 20; else if (a == "--threads") c.threads = atoi(argv[++i]); else if (a == "--busy") c.busy = true;
    else if (a == "--lat-sample-log2") c.lat_log2 = atoi(argv[++i]); }
  if (!c.A) { fprintf(stderr, "usage: fh udp --a GROUP:PORT [--b GROUP:PORT] [--retrans IP:PORT] [--iface IP] [--expect f.expected] [--limit N]\n"
                              "              [--threads N] [--busy] [--gap-us U] [--retry-us U] [--max-retries N] [--timeout S] [--lat-sample-log2 K]\n"); return 1; }
#ifdef FH_HAVE_AFFINITY
  if (!c.threads) { cpu_set_t set; CPU_ZERO(&set); CPU_SET(c.cpu, &set); sched_setaffinity(0, sizeof set, &set); }
#endif
  printf("fh udp: line A %s%s%s  retransmit %s  gap grace %llu us, retry %llu us x%d  %s\n", c.A, c.B ? "  line B " : "", c.B ? c.B : "", c.RT ? c.RT : "(none)", (unsigned long long)c.gap_us, (unsigned long long)c.retry_us, c.max_retries,
         c.threads ? "[receive thread -> sharded book threads]" : "[single thread]");
  Outcome o; u64 hash = 0; u32 nsyms = 0; size_t live = 0; u64 lost_ranges = 0, lost_msgs = 0, late = 0, unknown_ref = 0, dup_ref = 0, malformed = 0; LatHist lat;
  if (c.threads) {
    Pipeline<> pipe(c.threads, c.cap, 192u << 20, 1u << 16, true, (1u << c.lat_log2) - 1); PipeSink sink{&pipe};
    o = drive(c, sink, [&] { pipe.flush(); }); pipe.finish();
    hash = pipe.state_hash(&nsyms); live = pipe.live_orders(); lost_ranges = sink.lost_ranges; lost_msgs = sink.lost_msgs; late = sink.late_msgs; lat = pipe.latency();
    unknown_ref = pipe.counters().unknown_ref; dup_ref = pipe.counters().dup_ref; malformed = pipe.parse_stats().malformed;
    if (pipe.full_stalls) printf("pipeline    : %llu producer stalls (ring full)\n", (unsigned long long)pipe.full_stalls);
  } else {
    auto bk = std::make_unique<BookBuilder>(c.cap, 192u << 20); BookSink sink{bk.get(), {}, 0, 0, 0, 0, {}, 0, (1u << c.lat_log2) - 1};
    o = drive(c, sink, [] {});
    hash = bk->state_hash(&nsyms); live = bk->live_orders(); lost_ranges = sink.lost_ranges; lost_msgs = sink.lost_msgs; late = sink.late_msgs; lat = sink.hist;
    unknown_ref = bk->c.unknown_ref; dup_ref = bk->c.dup_ref; malformed = sink.st.malformed;
  }
  const auto& s = o.st;
  printf("session     : %s, delivered %llu messages in %.3f s -> %.2f M msgs/s end-to-end (socket -> sequencer -> parse -> book)\n", o.complete ? "complete" : "INCOMPLETE", (unsigned long long)s.delivered, o.el, o.el > 0 ? s.delivered / o.el / 1e6 : 0.0);
  printf("packets     : line A %llu, line B %llu, retransmit %llu (%.1f MB)\n", (unsigned long long)s.pkts[0], (unsigned long long)s.pkts[1], (unsigned long long)s.pkts[2], s.bytes / 1e6);
  printf("arbitration : first-arrival wins A=%llu B=%llu retrans=%llu | duplicate packets dropped %llu, duplicate msgs %llu\n", (unsigned long long)s.delivered_direct[0], (unsigned long long)s.delivered_direct[1], (unsigned long long)s.delivered_direct[2], (unsigned long long)s.dup_pkts, (unsigned long long)s.dup_msgs);
  printf("gaps        : %llu detected | healed by the other line %llu | healed by retransmit %llu | unrecoverable ranges %llu (%llu msgs)\n", (unsigned long long)s.gaps, (unsigned long long)s.gaps_healed_by_other_line, (unsigned long long)s.gaps_healed_by_retrans, (unsigned long long)s.lost_ranges, (unsigned long long)s.lost_msgs);
  printf("recovery    : %llu retransmit requests (%llu msgs asked), %llu msgs delivered via reorder ring, max ring depth %llu, beyond-window %llu, heartbeats %llu\n", (unsigned long long)s.retrans_requests, (unsigned long long)s.retrans_msgs_requested, (unsigned long long)s.delivered_from_ring, (unsigned long long)s.max_buffered, (unsigned long long)s.beyond_window, (unsigned long long)s.heartbeats);
  if (fh::g_alloc_counting) printf("hot path    : %llu heap allocations while receiving%s\n", o.allocs, c.threads ? " (incl. thread start-up)" : "");
  print_lat(c.threads ? "multi-thread" : "single-thread", lat, late);
  printf("book        : %zu live orders, %u symbols, state hash %016llx, anomalies unknown_ref=%llu dup_ref=%llu malformed=%llu\n", live, nsyms, (unsigned long long)hash, (unsigned long long)unknown_ref, (unsigned long long)dup_ref, (unsigned long long)malformed);
  int rc = o.complete && !lost_ranges ? 0 : 2; (void)lost_msgs;
  if (c.expect) {
    FILE* f = fopen(c.expect, "r"); std::string want; char line[256];
    while (f && fgets(line, sizeof line, f)) { unsigned long long n; char h[64]; unsigned long long l, y;
      if (c.limit) { if (sscanf(line, "ckpt %llu %63s %llu %llu", &n, h, &l, &y) == 4 && n == c.limit) want = h; } else if (sscanf(line, "hash %63s", h) == 1) want = h; }
    if (f) fclose(f); char hb[32]; snprintf(hb, sizeof hb, "%016llx", (unsigned long long)hash);
    if (want.empty()) printf("verify      : UNVERIFIED - no oracle checkpoint at --limit %llu (checkpoints exist every 500000 messages)\n", (unsigned long long)c.limit);
    else { bool ok = want == hb; printf("verify      : book vs independent oracle (%s): %s\n", c.limit ? "checkpoint" : "end of day", ok ? "MATCH" : "MISMATCH"); if (!ok) rc = 2; }
  }
  printf("RESULT      : %s\n", rc == 0 ? "PASS" : "FAIL"); return rc;
}
