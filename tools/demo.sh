#!/bin/bash
# End-to-end demo: build, test, generate a trading day, replay it from file (verify + benchmark), then run the
# multicast fault-injection matrix. Needs Linux/x86-64, g++ >= 11, loopback multicast (works in most containers).
set -e; cd "$(dirname "$0")/.."
make -j2
./test                                                         # parser / book / sequencer tests under ASan+UBSan
./gen_itch /tmp/day.itch 8000000 3000 600000 1                 # synthetic ITCH 5.0 day + independent oracle (.expected)
./fh file /tmp/day.itch --expect /tmp/day.itch.expected --rounds 9 --dump 1
L=2000000
tools/udp_test.sh clean         ""                                                       "" $L
tools/udp_test.sh indep_loss    "--loss-a 0.05 --loss-b 0.05 --reorder 0.05 --dup 0.02"  "" $L
tools/udp_test.sh heavy_loss    "--loss-a 0.20 --loss-b 0.20 --reorder 0.10 --dup 0.05"  "" $L
tools/udp_test.sh burst_A_only  "--burst-a 5000,3000"                                    "" $L
tools/udp_test.sh blackout_both "--blackout 20000,400"                                   "" $L
tools/udp_test.sh rt_loss30     "--blackout 20000,400 --loss-rt 0.3"                     "" $L
tools/udp_test.sh dead_retrans  "--blackout 20000,400 --loss-rt 1.0" "--retry-us 500 --max-retries 6" $L || echo "(expected FAIL: unrecoverable gap detected and reported)"
tools/udp_test.sh fullday       "--loss-a 0.02 --loss-b 0.02 --reorder 0.03 --dup 0.01"  "" 0
