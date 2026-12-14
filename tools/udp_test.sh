#!/bin/bash
# usage: tools/udp_test.sh NAME "sender args" "receiver args" [limit] [feed]
# Starts the feed handler (multicast lines A+B + retransmit channel), then the fault-injecting sender, and
# verifies the reconstructed book against the independent oracle checkpoint.
NAME=$1; SARGS=$2; RARGS=$3; LIMIT=${4:-2000000}; FEED=${5:-/tmp/day.itch}
cd "$(dirname "$0")/.."
GA=${GA:-239.10.0.1:30001}; GB=${GB:-239.10.0.2:30002}   # override with 127.0.0.1:PORT to use unicast if multicast is unavailable
./fh udp --a $GA --b $GB --retrans 127.0.0.1:30003 --expect $FEED.expected --limit $LIMIT --timeout 25 $RARGS > /tmp/rx_$NAME.txt 2>&1 &
RX=$!; sleep 0.7
./mold_send $FEED --a $GA --b $GB --retrans-port 30003 --limit $LIMIT $SARGS > /tmp/tx_$NAME.txt 2>&1
wait $RX; RC=$?
echo "=== $NAME  [sender: $SARGS] [receiver: $RARGS]  -> exit $RC"; cat /tmp/rx_$NAME.txt | sed 's/^/  /'; cat /tmp/tx_$NAME.txt | sed 's/^/  tx: /'
