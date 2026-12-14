#!/bin/bash
# Runs inside the container: tests, a synthetic trading day, file replay (+ BBO + thread sweep), then UDP multicast scenarios.
cd "$(dirname "$0")/.."
N=${N:-2000000}; echo "CPUs visible: $(nproc)   (feed size: $N messages; override with -e N=8000000)"
echo; echo "##### 1. tests (ASan+UBSan: parser, book, BBO, sharded pipeline, sequencer simulations)"; ./test | tail -3
echo; echo "##### 2. synthetic ITCH 5.0 trading day + independent oracle"; ./gen_itch /tmp/day.itch $N 3000 $((N/6)) 1 2>&1 | head -1
echo; echo "##### 3. file replay: verify vs oracle, throughput, BBO stream, symbol-sharded multi-thread sweep"
./fh file /tmp/day.itch --expect /tmp/day.itch.expected --rounds 5 --sweep --dump 1 | grep -vE "^(msg mix|memory)"
echo; echo "##### 4. UDP multicast (loopback) - is multicast available here?"
if python3 - <<'PY'
import socket
try:
    r=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); r.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1); r.bind(('',34567))
    r.setsockopt(socket.IPPROTO_IP,socket.IP_ADD_MEMBERSHIP,socket.inet_aton('239.1.1.1')+socket.inet_aton('127.0.0.1'))
    s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.setsockopt(socket.IPPROTO_IP,socket.IP_MULTICAST_IF,socket.inet_aton('127.0.0.1')); s.sendto(b'x',('239.1.1.1',34567)); r.settimeout(1); r.recv(10)
except Exception as e: raise SystemExit(1)
PY
then echo "multicast OK"; else echo "multicast NOT available in this container: using unicast on 127.0.0.1"; export GA=127.0.0.1:30001 GB=127.0.0.1:30002; fi
L=$(( (N-1)/500000*500000 ))        # last oracle checkpoint below the file size (checkpoints every 500000 messages)
for t in "clean||" "loss_5pct|--loss-a 0.05 --loss-b 0.05 --reorder 0.05 --dup 0.02|" "heavy_loss_4_threads|--loss-a 0.2 --loss-b 0.2 --reorder 0.1 --dup 0.05|--threads 4" "blackout_retransmit|--blackout 20000,400 --loss-rt 0.3|"; do
  IFS='|' read -r n s r <<< "$t"; tools/udp_test.sh "$n" "$s" "$r" $L /tmp/day.itch 2>&1 | grep -E "^===|session|gaps|latency|verify|RESULT"; done
echo; echo "##### 5. late join (receiver starts mid-session, catches up from the retransmit server)"
tools/udp_latejoin.sh 0.8 $L 2>&1 | grep -E "^===|arbitration|recovery|verify|RESULT"
