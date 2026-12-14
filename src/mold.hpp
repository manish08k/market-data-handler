// mold.hpp - MoldUDP64 framing + Sequencer: A/B line arbitration, duplicate suppression, bounded reorder
// window, gap detection, retransmit requests with retry, unrecoverable-gap declaration.
//
// MoldUDP64 downstream packet: session[10] | sequence u64 (seq of first message) | count u16 | count x (len u16 | msg)
//   count == 0       heartbeat (sequence = next sequence the server will send)
//   count == 0xFFFF  end of session (sequence = next sequence after the last message)
// Request packet (client -> retransmit server, unicast): session | first wanted sequence | count wanted.
//   (count == 0xFFFF in a request is a NON-standard "client done" notice used by the test sender.)
//
// The Sequencer is a pure state machine: time is injected (now_ns), I/O is done through the Sink / Requester
// template parameters, so it is deterministic and fuzzable. In-order messages are delivered ZERO-COPY straight
// from the receive buffer; only out-of-order messages are copied (into a preallocated ring). No allocation after
// construction.
#pragma once
#include "itch50.hpp"
namespace fh { namespace mold {
struct __attribute__((packed)) Hdr { char session[10]; itch::U64 seq; itch::U16 count; };
static_assert(sizeof(Hdr) == 20);
constexpr u16 END_OF_SESSION = 0xFFFF;

struct SeqStats {
  u64 pkts[4] = {0}, bytes = 0;                 // per line (0=A, 1=B, 2=retransmit, 3=other)
  u64 delivered = 0, delivered_direct[4] = {0}, delivered_from_ring = 0;
  u64 dup_pkts = 0, dup_msgs = 0, buffered = 0, beyond_window = 0, oversize = 0, malformed = 0, bad_session = 0;
  u64 heartbeats = 0, gaps = 0, gaps_healed_by_other_line = 0, gaps_healed_by_retrans = 0;
  u64 retrans_requests = 0, retrans_msgs_requested = 0, lost_ranges = 0, lost_msgs = 0, max_buffered = 0;
};

template <class Sink, class Requester>
class Sequencer {
public:
  static constexpr u32 R = 1u << 18, MAXMSG = 60;          // reorder window in messages / max buffered message size
  struct Slot { u64 seq; u32 len; u8 data[MAXMSG]; };       // seq==0 -> empty (MoldUDP64 sequences start at 1)
  Sequencer(Sink& s, Requester& r, u64 gap_timeout_ns, u64 retry_ns, int max_retries, u16 max_req = 500)
      : sink_(s), req_(r), gap_to_(gap_timeout_ns), retry_(retry_ns), max_retries_(max_retries), max_req_(max_req) {
    ring_ = (Slot*)alloc_prefault(sizeof(Slot) * R);
  }
  ~Sequencer() { free_region(ring_, sizeof(Slot) * R); }
  Sequencer(const Sequencer&) = delete; Sequencer& operator=(const Sequencer&) = delete;

  SeqStats st;
  u64 expected() const { return expected_; }
  bool complete() const { return ended_ && expected_ >= server_next_; }
  bool gap_open() const { return expected_ < server_next_; }
  u64 server_next() const { return server_next_; }

  void on_packet(const u8* p, size_t n, int line, u64 now) {
    st.pkts[line]++; st.bytes += n;
    if (UNLIKELY(n < sizeof(Hdr))) { ++st.malformed; return; }
    const Hdr* h = reinterpret_cast<const Hdr*>(p);
    if (UNLIKELY(!have_session_)) { memcpy(session_, h->session, 10); have_session_ = true; }
    else if (UNLIKELY(memcmp(session_, h->session, 10))) { ++st.bad_session; return; }
    const u64 seq = h->seq.get(); const u16 count = h->count.get();
    if (UNLIKELY(count == 0)) { ++st.heartbeats; note_next(seq); after(now); return; }
    if (UNLIKELY(count == END_OF_SESSION)) { ended_ = true; note_next(seq); after(now); return; }
    note_next(seq + count);
    if (seq + count <= expected_) { ++st.dup_pkts; st.dup_msgs += count; return; }          // whole packet already delivered (other line won)
    const u8* q = p + sizeof(Hdr); const u8* end = p + n;
    for (u32 i = 0; i < count; ++i) {
      if (UNLIKELY(q + 2 > end)) { ++st.malformed; break; }
      u32 len = ld16(q); const u8* m = q + 2; if (UNLIKELY(m + len > end)) { ++st.malformed; break; } q = m + len;
      const u64 cur = seq + i;
      if (LIKELY(cur == expected_)) {
        if (UNLIKELY(buffered_)) { Slot& sl = ring_[cur & (R - 1)]; if (sl.seq == cur) { sl.seq = 0; --buffered_; } }
        sink_.deliver(m, len, false); ++expected_; ++st.delivered; ++st.delivered_direct[line];
      } else if (cur < expected_) { ++st.dup_msgs; }
      else {
        if (UNLIKELY(cur >= expected_ + R)) { ++st.beyond_window; continue; }
        if (UNLIKELY(len > MAXMSG)) { ++st.oversize; continue; }
        Slot& sl = ring_[cur & (R - 1)];
        if (sl.seq == cur) { ++st.dup_msgs; continue; }
        sl.seq = cur; sl.len = len; memcpy(sl.data, m, len); ++buffered_; ++st.buffered; if (buffered_ > st.max_buffered) st.max_buffered = buffered_;
      }
    }
    if (UNLIKELY(buffered_)) drain();
    after(now);
  }
  // call regularly (timer). After the arbitration grace period, requests retransmission of EVERY hole in the
  // reorder window (pipelined, chunked), each chunk with its own exponential back-off. Only the hole at the front
  // (blocking delivery) can be declared unrecoverable, after max_retries back-off attempts.
  void poll(u64 now) {
    if (!gap_open()) return;
    if (!gap_since_) { gap_since_ = now; ++st.gaps; }
    if (now - gap_since_ < gap_to_) return;
    if (now - last_scan_ < scan_every_) return; last_scan_ = now;
    const u64 hi = std::min<u64>(server_next_, expected_ + R);
    u64 s = expected_; int issued = 0, considered = 0;           // 'considered' bounds the in-flight window to fewer chunks than the retry table holds
    while (s < hi && issued < 48 && considered < 96) {
      if (ring_[s & (R - 1)].seq == s) { ++s; continue; }
      const u64 a = s; while (s < hi && ring_[s & (R - 1)].seq != s) ++s;        // missing run [a, s)
      for (u64 c = a; c < s && issued < 48 && considered < 96; c += max_req_) {
        ++considered; Req* e = find_req(c); const u64 wait = retry_ << std::min<u32>(e->tries, 6);
        if (e->sent && now - e->sent < wait) continue;
        if (c == expected_ && e->tries >= (u32)max_retries_) {                   // front hole: give up on this run
          u64 missing = s - a; ++st.lost_ranges; st.lost_msgs += missing; sink_.on_lost(a, missing);
          expected_ = s; e->start = 0; drain(); after(now); return;
        }
        u16 cnt = (u16)std::min<u64>(max_req_, s - c);
        req_.request(c, cnt); e->sent = now; ++e->tries; requested_ = true; ++issued; ++st.retrans_requests; st.retrans_msgs_requested += cnt;
      }
    }
  }
private:
  void note_next(u64 n) { if (n > server_next_) server_next_ = n; }
  void drain() {
    for (;;) { Slot& sl = ring_[expected_ & (R - 1)]; if (sl.seq != expected_) break;
      sink_.deliver(sl.data, sl.len, true); sl.seq = 0; --buffered_; ++expected_; ++st.delivered; ++st.delivered_from_ring; }
  }
  struct Req { u64 start = 0, sent = 0; u32 tries = 0; };
  Req* find_req(u64 c) {                  // per-chunk retry state (tiny table; dead entries are recycled)
    Req* free_e = nullptr; Req* oldest = &reqs_[0];
    for (auto& e : reqs_) { if (e.start == c) return &e; if (!free_e && (e.start < expected_ || e.start == 0)) free_e = &e; if (e.sent < oldest->sent) oldest = &e; }
    Req* e = free_e ? free_e : oldest; *e = Req{}; e->start = c; return e;
  }
  void after(u64 now) {                  // track gap lifecycle
    if (gap_open()) { if (!gap_since_) { gap_since_ = now; ++st.gaps; requested_ = false; } }
    else if (gap_since_) { if (requested_) ++st.gaps_healed_by_retrans; else ++st.gaps_healed_by_other_line; gap_since_ = 0; requested_ = false; }
  }
  Sink& sink_; Requester& req_; u64 gap_to_, retry_; int max_retries_; u16 max_req_;
  Slot* ring_; u64 expected_ = 1, server_next_ = 1, gap_since_ = 0, last_scan_ = 0, buffered_ = 0, scan_every_ = 250000; Req reqs_[128];
  bool have_session_ = false, ended_ = false, requested_ = false; char session_[10] = {0};
};
}} // namespace fh::mold
