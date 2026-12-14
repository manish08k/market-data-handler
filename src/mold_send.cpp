// mold_send.cpp - replays an ITCH file as MoldUDP64 on two multicast lines (A/B) with fault injection, and runs
// the unicast retransmit server. Faults are independent per line.
// usage: mold_send feed.itch --a G:P --b G:P [--iface IP] [--retrans-port P] [--limit N] [--loss-a p] [--loss-b p]
//        [--burst-a START,LEN] [--blackout START,LEN] [--reorder p] [--dup p] [--loss-rt p] [--rate pps] [--seed N] [--mtu 1200]
#include "mold.hpp"
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sched.h>
#include <string>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <vector>
using namespace fh;
static u64 now_ns() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return (u64)t.tv_sec * 1000000000ull + t.tv_nsec; }
struct Rng { u64 s; u64 next() { u64 z = (s += 0x9E3779B97F4A7C15ull); z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull; z = (z ^ (z >> 27)) * 0x94D049BB133111EBull; return z ^ (z >> 31); } double u() { return (next() >> 11) * (1.0 / 9007199254740992.0); } };
static bool parse_addr(const char* s, sockaddr_in& sa) { char ip[64]; int port; if (sscanf(s, "%63[^:]:%d", ip, &port) != 2) return false; memset(&sa, 0, sizeof sa); sa.sin_family = AF_INET; sa.sin_port = htons((u16)port); return inet_pton(AF_INET, ip, &sa.sin_addr) == 1; }
static const u8* base; static std::vector<u32> off; static char session[10] = {'F','H','T','E','S','T','0','0','0','1'}; static size_t MTU = 1200;
// pack messages starting at index i0 (0-based) into buf; returns message count
static u32 build(u64 i0, u64 total, u32 maxmsgs, u8* buf, size_t& n) {
  mold::Hdr* h = reinterpret_cast<mold::Hdr*>(buf); memcpy(h->session, session, 10); st64(h->seq.b, i0 + 1); n = sizeof(mold::Hdr); u32 c = 0;
  while (i0 + c < total && c < maxmsgs) { u32 len = ld16(base + off[i0 + c]); if (c && n + 2 + len > MTU) break; memcpy(buf + n, base + off[i0 + c], 2 + len); n += 2 + len; ++c; }
  st16(h->count.b, (u16)c); return c;
}
int main(int argc, char** argv) {
  if (argc < 3) { fprintf(stderr, "usage: mold_send feed.itch --a G:P --b G:P ...\n"); return 1; }
  const char *Aa = nullptr, *Ba = nullptr, *iface = "127.0.0.1"; u64 limit = 0; double loss[2] = {0, 0}, reorder = 0, dupp = 0, loss_rt = 0; u64 burst_s = 0, burst_l = 0, bo_s = 0, bo_l = 0, seed = 1; int rport = 0; double rate = 0;
  for (int i = 2; i < argc; ++i) { std::string a = argv[i];
    if (a == "--a") Aa = argv[++i]; else if (a == "--b") Ba = argv[++i]; else if (a == "--iface") iface = argv[++i]; else if (a == "--limit") limit = strtoull(argv[++i], 0, 10);
    else if (a == "--loss-a") loss[0] = atof(argv[++i]); else if (a == "--loss-b") loss[1] = atof(argv[++i]); else if (a == "--reorder") reorder = atof(argv[++i]);
    else if (a == "--dup") dupp = atof(argv[++i]); else if (a == "--loss-rt") loss_rt = atof(argv[++i]); else if (a == "--seed") seed = strtoull(argv[++i], 0, 10);
    else if (a == "--retrans-port") rport = atoi(argv[++i]); else if (a == "--rate") rate = atof(argv[++i]); else if (a == "--mtu") MTU = atoi(argv[++i]);
    else if (a == "--burst-a") sscanf(argv[++i], "%llu,%llu", (unsigned long long*)&burst_s, (unsigned long long*)&burst_l);
    else if (a == "--blackout") sscanf(argv[++i], "%llu,%llu", (unsigned long long*)&bo_s, (unsigned long long*)&bo_l); }
  int fd = open(argv[1], O_RDONLY); struct stat sb; fstat(fd, &sb); base = (const u8*)mmap(nullptr, sb.st_size, PROT_READ, MAP_PRIVATE | MAP_POPULATE, fd, 0);
  { const u8* p = base; const u8* end = base + sb.st_size; while (p + 2 <= end && (!limit || off.size() < limit)) { u32 len = ld16(p); if (p + 2 + len > end) break; off.push_back((u32)(p - base)); p += 2 + len; } }
  const u64 total = off.size(); sockaddr_in da, db; if (!Aa || !parse_addr(Aa, da)) return 1; if (Ba && !parse_addr(Ba, db)) return 1;
  int tx[2]; for (int l = 0; l < 2; ++l) { tx[l] = socket(AF_INET, SOCK_DGRAM, 0); in_addr ia; inet_pton(AF_INET, iface, &ia); setsockopt(tx[l], IPPROTO_IP, IP_MULTICAST_IF, &ia, sizeof ia); int one = 1, ttl = 1; setsockopt(tx[l], IPPROTO_IP, IP_MULTICAST_LOOP, &one, sizeof one); setsockopt(tx[l], IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof ttl); int sb2 = 32 << 20; setsockopt(tx[l], SOL_SOCKET, SO_SNDBUFFORCE, &sb2, sizeof sb2); }
  int rs = -1; if (rport) { rs = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0); sockaddr_in me{}; me.sin_family = AF_INET; me.sin_port = htons((u16)rport); inet_pton(AF_INET, iface, &me.sin_addr); int rb = 16 << 20; setsockopt(rs, SOL_SOCKET, SO_RCVBUFFORCE, &rb, sizeof rb); if (bind(rs, (sockaddr*)&me, sizeof me)) { perror("bind retrans"); return 1; } }
  Rng R[2] = {{seed * 2 + 1}, {seed * 2 + 2}}, RR{seed * 7 + 5}; static u8 buf[2048]; bool done = false;
  u64 sent[2] = {0}, dropped[2] = {0}, dups = 0, reordered = 0, rt_reqs = 0, rt_pkts = 0, rt_msgs = 0, rt_dropped = 0;
  struct Held { u64 release; int line; std::vector<u8> d; }; std::vector<Held> held;
  auto send_line = [&](int l, const u8* d, size_t n) { sendto(tx[l], d, n, 0, (sockaddr*)(l ? &db : &da), sizeof da); ++sent[l]; };
  auto serve = [&]() {
    if (rs < 0) return; u8 rb[256]; sockaddr_in from; socklen_t fl;
    for (;;) { fl = sizeof from; ssize_t n = recvfrom(rs, rb, sizeof rb, 0, (sockaddr*)&from, &fl); if (n < (ssize_t)sizeof(mold::Hdr)) break;
      const mold::Hdr* h = reinterpret_cast<const mold::Hdr*>(rb); u64 sq = h->seq.get(); u16 c = h->count.get();
      if (c == mold::END_OF_SESSION) { done = true; continue; } ++rt_reqs;
      u64 i = sq - 1, e = std::min<u64>(total, i + c);
      while (i < e) { size_t n2; u32 k = build(i, e, 1000, buf, n2); i += k; if (RR.u() < loss_rt) { ++rt_dropped; continue; } sendto(rs, buf, n2, 0, (sockaddr*)&from, fl); ++rt_pkts; rt_msgs += k; } }
  };
  cpu_set_t set; CPU_ZERO(&set); CPU_SET(0, &set); sched_setaffinity(0, sizeof set, &set);
  u64 t0 = now_ns(), pkt = 0, i = 0; size_t n;
  fprintf(stderr, "mold_send: %llu messages from %s, MTU %zu%s\n", (unsigned long long)total, argv[1], MTU, Ba ? ", lines A+B" : ", line A only");
  while (i < total) {
    u32 c = build(i, total, 1000, buf, n); u64 idx = pkt++;
    for (int l = 0; l < (Ba ? 2 : 1); ++l) {
      bool blackout = bo_l && idx >= bo_s && idx < bo_s + bo_l, burst = l == 0 && burst_l && idx >= burst_s && idx < burst_s + burst_l;
      if (blackout || burst || R[l].u() < loss[l]) { ++dropped[l]; continue; }
      if (R[l].u() < reorder) { held.push_back({idx + 1 + R[l].next() % 6, l, std::vector<u8>(buf, buf + n)}); ++reordered; continue; }
      send_line(l, buf, n); if (R[l].u() < dupp) { send_line(l, buf, n); ++dups; }
    }
    for (size_t k = 0; k < held.size();) { if (held[k].release <= idx) { send_line(held[k].line, held[k].d.data(), held[k].d.size()); held[k] = std::move(held.back()); held.pop_back(); } else ++k; }
    i += c;
    if (rate > 0) sched_yield();                                  // paced mode: hand the CPU to the receiver after every packet (one-at-a-time delivery)
    if ((idx & 31) == 31) { serve(); sched_yield(); if (rate > 0) { double due = (double)idx / rate; double el = (now_ns() - t0) / 1e9; if (due > el) { timespec ts{0, (long)((due - el) * 1e9)}; nanosleep(&ts, nullptr); } } }
    if ((idx & 1023) == 1023) { mold::Hdr hb; memcpy(hb.session, session, 10); st64(hb.seq.b, i + 1); st16(hb.count.b, 0); for (int l = 0; l < (Ba ? 2 : 1); ++l) send_line(l, (u8*)&hb, sizeof hb); }   // heartbeat
  }
  for (auto& h : held) send_line(h.line, h.d.data(), h.d.size()); held.clear();
  // end of session + heartbeats while the receiver may still be recovering; exit when it says DONE (or after idle timeout)
  u64 t_end = now_ns();
  while (!done && (now_ns() - t_end) < 20ull * 1000000000ull) {
    mold::Hdr hb; memcpy(hb.session, session, 10); st64(hb.seq.b, total + 1); st16(hb.count.b, mold::END_OF_SESSION);
    for (int l = 0; l < (Ba ? 2 : 1); ++l) send_line(l, (u8*)&hb, sizeof hb);
    serve(); timespec ts{0, 2000000}; nanosleep(&ts, nullptr);
  }
  double el = (now_ns() - t0) / 1e9;
  fprintf(stderr, "mold_send: %llu packets; sent A=%llu B=%llu dropped A=%llu B=%llu reordered=%llu duplicated=%llu | retransmit: %llu requests, %llu packets (%llu msgs), %llu dropped | %.2f s%s\n",
          (unsigned long long)pkt, (unsigned long long)sent[0], (unsigned long long)sent[1], (unsigned long long)dropped[0], (unsigned long long)dropped[1], (unsigned long long)reordered, (unsigned long long)dups,
          (unsigned long long)rt_reqs, (unsigned long long)rt_pkts, (unsigned long long)rt_msgs, (unsigned long long)rt_dropped, el, done ? "" : " (receiver never said DONE)");
}
