#!/bin/bash
# Late join: the sender is already mid-session when the receiver starts. The receiver must catch up the missed history
# from the retransmit server while live data keeps arriving, then converge to the exact oracle book.
# usage: tools/udp_latejoin.sh [delay_s=0.8] [limit=2000000] [receiver args...]
DELAY=${1:-0.8}; LIMIT=${2:-2000000}; shift 2; RARGS="$@"; FEED=/tmp/day.itch
cd "$(dirname "$0")/.."
GA=${GA:-239.10.0.1:30001}; GB=${GB:-239.10.0.2:30002}
./mold_send $FEED --a $GA --b $GB --retrans-port 30003 --limit $LIMIT --rate 30000 > /tmp/tx_latejoin.txt 2>&1 &
TX=$!; sleep $DELAY
./fh udp --a $GA --b $GB --retrans 127.0.0.1:30003 --expect $FEED.expected --limit $LIMIT --timeout 25 $RARGS > /tmp/rx_latejoin.txt 2>&1; RC=$?
wait $TX; echo "=== late join after ${DELAY}s -> exit $RC"; sed 's/^/  /' /tmp/rx_latejoin.txt; sed 's/^/  tx: /' /tmp/tx_latejoin.txt
