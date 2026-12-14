# ITCH 5.0 market-data feed handler: zero-copy parsing, book reconstruction, MoldUDP64 multicast with gap recovery

C++20, single-threaded, Linux/x86-64. Three layers, each independently tested:

```
 UDP multicast A ─┐                                        ┌──────────────┐
 UDP multicast B ─┼─► recvmmsg ─► Sequencer ─► ITCH 5.0 ─► │ BookBuilder  │ ─► per-symbol price levels, BBO
 retransmit (uni) ┘   (batch)   (arbitrate,    zero-copy   │ (reconstruct)│
                                 dedupe, reorder, parser   └──────────────┘
                                 detect gaps, re-request)
```

## Quick start

**Docker (recommended on a Mac, runs everything incl. UDP multicast; native arm64 on Apple Silicon, no emulation):**
```
unzip feedhandler.zip && cd fh
docker/run.sh                    # build image + full demo: tests, replay, thread sweep, UDP loss scenarios, late join
CPUS=8 N=8000000 docker/run.sh   # more cores / bigger synthetic day (needs ~2 GB RAM in Docker Desktop)
docker/run.sh bash               # shell inside the container, then e.g.  ./fh file /tmp/day.itch --threads 4
```
**Natively on macOS** (file replay, BBO, thread sweep; no UDP): `make && ./gen_itch /tmp/day.itch 2000000 3000 300000 1 && ./fh file /tmp/day.itch --expect /tmp/day.itch.expected --sweep`
**Natively on Linux:** `make && tools/demo.sh`

| file | what it is |
|---|---|
| `src/itch50.hpp` | **Zero-copy ITCH 5.0 parser.** All 22 message types as packed structs of byte arrays (alignment 1): a pointer into the receive buffer / mmap *is* the message. Big-endian decode only for fields actually read (one `mov`+`bswap`). Static dispatch (handler is a template parameter): no virtuals, no `std::function`, no allocation. Length-validated per type; unknown types skipped by frame length. |
| `src/book.hpp` | **Multi-symbol book reconstruction** (ITCH is exchange *output*: no matching, executions reduce orders). Flat blocked-hash order table (16 B slots, prefaulted, never grows), per-symbol sorted level arrays with the best level last, level memory from a prefaulted size-class arena. |
| `src/mold.hpp` | **MoldUDP64 Sequencer.** A/B line arbitration, duplicate suppression, 262 144-message reorder ring, gap detection with arbitration grace period, **pipelined** retransmit requests for every hole with per-chunk exponential back-off, explicit unrecoverable-range reporting. Pure state machine with injected clock. |
| `src/pipeline.hpp` | **Multi-threaded pipeline**: 1 producer -> N book shards through lock-free SPSC rings (64-byte slots, batched release stores), sharded by stock locate. |
| `src/bbo.hpp` | Top-of-book listener (`BookBuilderT<Listener>`: zero cost when unused) + consistency checker. |
| `src/hist.hpp` | Allocation-free log-linear latency histogram. |
| `Dockerfile`, `docker/run.sh`, `tools/docker_demo.sh` | Container build and demo. |
| `src/udp_mode.hpp` | Multicast join, `recvmmsg` batching into preallocated buffers, poll loop, report. |
| `src/mold_send.cpp` | Test sender: replays a file as MoldUDP64 on two multicast lines with per-line loss, bursts, blackouts, reordering, duplication, plus a retransmit server with its own loss. |
| `src/gen_itch.cpp` | Synthetic multi-symbol ITCH 5.0 trading day (3 000 Zipf-weighted symbols, all 22 message types) **with an independent oracle** (own byte-offset encoder, `std::map` books) that writes checkpoint hashes. |
| `src/test.cpp` | Parser / book / sequencer tests (run under ASan + UBSan). |

## Run it

```
make                                  # gen_itch, fh, mold_send, test
./test                                # 119 checks incl. 88 randomized network simulations
./gen_itch /tmp/day.itch 8000000 3000 600000 1
./fh file /tmp/day.itch --expect /tmp/day.itch.expected --rounds 9 --dump 1     # verify + benchmark
tools/udp_test.sh heavy_loss "--loss-a 0.2 --loss-b 0.2 --reorder 0.1 --dup 0.05" ""   # multicast with faults
tools/demo.sh                         # everything
```
**Real Nasdaq data:** the public sample files (`emi.nasdaq.com/ITCH/Nasdaq ITCH/`, e.g. `01302019.NASDAQ_ITCH50.gz`) are gzip'd BinaryFILE streams; `gunzip` and run `./fh file <file> --orders 8000000`.
I could not download them (no network from my sandbox), so **everything below was measured on the synthetic day**; the parser follows the 5.0 spec layouts, but real-data
behaviour (message mix, order-id patterns, message type `O`, depth of hot symbols) is untested.

## Correctness evidence

* **Book reconstruction == independent oracle.** The generator encodes with explicit spec offsets and maintains its own `std::map` books; the handler's state hash (every symbol, both sides, every level: price, order count, quantity) matches at the end of the day and at the 2,000,000-message checkpoint (the generator records a checkpoint every 500,000 messages; only these two were exercised), along with all 22 per-type message counts and 11 aggregate counters.
* **Two independent decoders agree** (the naive byte-shifting decoder and the zero-copy views produce identical field checksums over all 8 M messages).
* **Sequencer under 88 randomized network simulations** (11 scenarios x 8 seeds: reorder, duplication, 10-30 % independent loss, blackouts, 40 % retransmit loss, dead retransmit server): delivered stream is exactly `1..N`, in order, payload and length intact, exactly once; with a dead retransmit server loss is *reported* and exactly accounted (`delivered + lost == N`).
* **Mutation-checked**: re-delivering duplicates, never requesting retransmits, and truncating buffered messages each make the suite fail. (The third mutant initially *survived* because my test sink didn't check delivered length: fixed.)
* **Hot path audit:** `malloc`/`calloc`/`realloc`/`memalign` are interposed in the binary and counted: **0 heap allocations and 2-3 page faults** across 8 M messages parsed+applied, and 0 allocations while receiving over UDP.

## Results (1 vCPU 2.1 GHz Xeon VM, pinned core, 8 M messages, 251 MB, 3 000 symbols, ~494 k live orders at end)

Throughput = 11 interleaved rounds in randomized order inside one process, paired ratios (absolute numbers drift ~±5 % between invocations on this VM; ratios are stable).

| variant | msgs/s | ns/msg | GB/s | paired |
|---|---:|---:|---:|---:|
| naive: byte-wise decode, heap-allocated message object | 22.9 M | 43.6 | 0.72 | 1.00x |
| **zero-copy parse (switch dispatch)** | **78.3 M** | **12.8** | 2.46 | **3.38x** |
| zero-copy parse (hot-first if-chain dispatch) | 71.7 M | 14.0 | 2.25 | 3.12x |
| **zero-copy parse + book reconstruction** | **9.5 M** | **104.9** | 0.30 | 1.00x |
| ... + 1-stage lookahead prefetch (order-table line) | 12.3 M | 81.4 | 0.39 | **1.29x** |
| ... + 2-stage prefetch (also level arrays) | 10.6 M | 94.3 | 0.33 | 1.19x |
| ... hot-first dispatch | 9.2 M | 109.0 | 0.29 | 1.01x |

Per-message latency, parse + book update (ns, net of the 30 ns rdtsc floor, isolated-op timing, first 10 % excluded):

| type | count | p50 | p90 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|
| A add | 2.80 M | 70 | 144 | 332 | 451 |
| D delete | 2.74 M | 146 | 268 | 462 | 610 |
| U replace | 0.58 M | 200 | 346 | 533 | 761 |
| E execute | 0.36 M | 138 | 256 | 450 | 610 |
| X cancel | 0.33 M | 111 | 211 | 407 | 541 |
| P trade (no book effect) | 0.12 M | 11 | 28 | 36 | 95 |
| all | 7.2 M | 109 | 241 | 438 | 596 |

(Parse alone costs ~13 ns/msg: below the timer floor, so it is only measurable in bulk, above. Max values of 20 µs-1.4 ms are hypervisor jitter.)

**UDP multicast** (loopback, sender + receiver sharing the one core, so these are correctness runs, not NIC-rate numbers):

| scenario (2 M messages unless noted) | gaps | healed by other line | healed by retransmit | unrecoverable | book vs oracle |
|---|---:|---:|---:|---:|---|
| clean A+B | 0 | - | - | 0 | MATCH |
| 5 % loss/line + 5 % reorder + 2 % dup | 1 379 | 1 305 | 74 | 0 | MATCH |
| 20 % loss/line + 10 % reorder + 5 % dup | 190 | 65 | 125 | 0 | MATCH (0.59 s) |
| 3 000-packet burst loss on A only | 0 | invisible | - | 0 | MATCH |
| blackout on both lines (400 packets, 15 k msgs) | 1 | 0 | 1 | 0 | MATCH |
| blackout + 30 % retransmit loss | 1 | 0 | 1 | 0 | MATCH |
| blackout + dead retransmit server | 1 | 0 | 0 | **1 (14 977 msgs)** | MISMATCH, `FAIL`, `unknown_ref` anomalies flagged |
| **full day, 8 M msgs, 2 % loss/line, reorder, dup** | 6 158 | 6 074 | 84 | 0 | MATCH (2.6 s) |

## Version 2 additions

**1. Top-of-book (BBO) stream.** `BookBuilderT<Listener>` fires `on_bbo(symbol, side, best price, qty, other side's best)` whenever the best level of a symbol can have changed. With the default `NullListener` the code is compiled out. Verified by test: after every checkpoint of 4 randomized runs the last *published* BBO equals the book's real best for every symbol, and on the synthetic day the listener run produces an identical book (0.25-0.27 BBO updates per message, 0 locked/crossed states). **Cost when enabled: 3-14 % throughput** (two runs on a noisy VM; 8.1-8.7 M vs 8.9-9.4 M msgs/s).

**2. Multi-threaded pipeline** (`--threads N`, `--sweep`, also `fh udp --threads N`). One thread parses/sequences; N shard threads own disjoint sets of symbols, each with its own order table and levels. Every order message carries the symbol (stock locate) in its header, so routing is one table lookup, no locks, no shared state, and per-symbol ordering is preserved. *Correctness*: the final book is **bit-identical** to the single-threaded book for 1, 2, 3, 4 and 7 shards, with tiny rings (forced back-pressure) and with `locate = 0` messages; ThreadSanitizer is clean, and weakening a release store to relaxed makes TSan report the race (so the check has teeth).
**Speed-up is NOT measured**: my test machine has 1 CPU, where threads merely time-slice (7.4-8.4 M msgs/s, i.e. slightly *below* single-thread, with identical books). On a multi-core machine run `./fh file /tmp/day.itch --sweep` (or `docker/run.sh` with `CPUS=8`); the producer-side cost is ~14 ns parse + ~one 64-byte copy per message, so the producer ceiling is roughly 50-70 M msgs/s and shards each handle ~9-13 M/s, but treat that as a prediction, not a result.

**3. Wire-to-book latency** (`fh udp`): kernel receive timestamps (`SO_TIMESTAMPNS`) -> time the message is applied to the book, sampled 1-in-8, log-linear histogram, in-order messages only (messages delayed behind a gap are counted separately: in-order sequencing means everything behind a hole waits, which is inherent). Measured with the sender pacing one packet at a time on the shared single core: **p50 11.8 us, p90 17.9 us, p99 43 us, p99.9 131 us** (each packet carries up to ~37 messages, so later messages in a packet include the processing of earlier ones). Spin-polling (`--busy`) was *worse* here (p50 33.8 us) because the spinner competes with the sender for the one core: it only makes sense on a dedicated core. Unpaced, the sender floods the core and the numbers (p50 120-500 us) measure the scheduler, not the handler.

**4. Late join / catch-up.** Receiver started when the sender was ~40 % through the session: it requested the missed history from the retransmit server while live data kept arriving, recovered ~760-840 k missed messages, and converged to the exact oracle book. First version over-requested 4x (3.1 M messages asked for 760 k needed) because the retry-state table (128 chunks) was smaller than a long gap, so evicted chunks were re-requested every scan; fixed by bounding the in-flight window (96 chunks): now ~2.1x (1.67 M asked), remaining waste is the 4 ms retry timer firing before the paced server answers. Still no *snapshot* recovery (see limits).

**5. Verification hardening.** 133 checks (was 119) under ASan+UBSan; the UDP regression matrix re-run after each change to the recovery core.

## What I found along the way (honest notes)

* **Zero-copy parsing is ~3.4-3.7x faster than the heap-allocating decoder** and, at 13 ns/msg, is not the bottleneck: **book maintenance is** (~8x the parse cost), dominated by cache misses on the 67 MB order table and per-symbol level arrays.
* **Lookahead prefetch gives +27-29 %** by running a second cursor ~12 messages ahead. A second prefetch stage (symbol levels) did *not* beat the single stage, and an if-chain "hot-first" dispatch was *slower* than the compiler's jump table. Both kept as measured experiments.
* **The sequencer was wrong twice before it was right**, found by the fault matrix: (1) one outstanding retransmit request at a time meant lossy streams recovered at one round-trip per hole (4.8 s, 1.57 M messages re-requested, 2.6 M dropped beyond the window); (2) a fixed retry interval wrongly declared data lost when the retransmit server was slow. Fixed by pipelining requests across all holes and per-chunk exponential back-off: same scenario now 0.59 s, 84 k messages re-requested (about the true loss), and the retransmit-loss case passes.
* Two of my first test failures were bugs in the *tests* (a capture handler missing an overload, a hand-miscounted expectation); I verified by recounting before changing them.

## Limits / not done

* Synthetic data only (see above). Late join works by replaying history from sequence 1 via the retransmit server (not by snapshot); there is no snapshot/glimpse recovery, and on an unrecoverable gap the handler reports and continues, it does not rebuild the affected books.
* Retransmit request/response follows MoldUDP64's request packet; the "client done" datagram (`count = 0xFFFF` in a request) is a non-standard test convenience.
* SoupBinTCP / glimpse, hardware NIC timestamps, kernel bypass (DPDK/ef_vi), NUMA placement, and order-table growth are not implemented. Multi-core scaling is implemented and verified for correctness but not measured (1-CPU test machine).
* Latency numbers use `lfence`-serialised `rdtsc` (isolated-op latency); saturated throughput overlaps cache misses and is the better predictor of sustained rate. A 1-vCPU VM adds jitter at every percentile above ~p99.
