#!/bin/bash
# ours.sh COPIES "WORKERS.." FILES CONNECTIONS: metadata servers of 3fsrs in a
# fresh directory under $WORK, which stays there.
set -u
T=$(cd "$(dirname "$0")/../../target/release" && pwd); W=$(mktemp -d "$WORK/ours.XXXX"); P=()
trap 'kill ${P[@]} 2>/dev/null; wait 2>/dev/null' EXIT
M=127.0.0.1:7101
$T/threefs mgmtd format $W/m 77 1 1=$M >/dev/null; $T/threefs mgmtd run $W/m $M >$W/m.log 2>&1 & P+=($!)
sleep 3
send(){ echo "$1" | $T/threefs mgmtd send $M >/dev/null || echo "send failed $1"; }
TG=""; for i in 1 2 3 4; do $T/threefs storage format $W/t$i 77 $i --gib 1 >/dev/null; TG+=" $i=$W/t$i"; done
$T/threefs storage run $M 77 9 $TG --scrub-mib 0 >$W/storage.log 2>&1 & P+=($!)
sleep 3; L=""; for i in 1 2 3 4; do send "{\"SetChain\":{\"id\":$i,\"targets\":[$i]}}"; L+="$i,"; done
send "{\"SetTable\":{\"id\":1,\"chains\":[${L%,}]}}"
S=""; for i in $(seq 1 $1); do S+="$i=127.0.0.1:720$i,"; done; S=${S%,}
$T/threefs meta format $M 1=127.0.0.1:7201
for i in $(seq 1 $1); do $T/threefs meta run $i $W/s$i $S $M 1 >$W/s$i.log 2>&1 & P+=($!); done
sleep 5; $T/threefs meta show $M
n=0; for w in $2; do n=$((n+1)); $T/examples/meta_net_load $M /run$n $w $3 $4 || tail -n 3 $W/*.log; done
