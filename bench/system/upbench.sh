#!/bin/bash
# upbench.sh DIR NAME WORKERS FILES : phases of the upstream meta-bench, unmodified.
# Create and Remove print no rate. Theirs is taken from the whole run, less that of a run with one file per worker.
W=$1; X=$(cat $W/cli); cd $W/cfg; export LD_PRELOAD=$UPSTREAM/shim/libnoverbs.so; T=4
go(){ local s=$(date +%s%N); $X meta-bench --path /$1 --op $2 --threads $T --coroutines $3 --dirs 1 --files $4 >/tmp/up.out 2>&1 || echo "FAILED $2"; echo $(( ($(date +%s%N)-s)/1000 )); }
timed(){ $X meta-bench --path /$1 --op $2 --threads $T --coroutines $3 --dirs 1 --files $4 --duration 5 --warmup 2 --length 4096 2>&1 | tail -1 | awk -v n=$2 -v w=$3 '{printf "%s,%s,%s,%.0f,%.0f,%.0f\n",n,w,$1,$3,$5,$7}'; }
r=$(go $2x Create $3 1); u=$(go $2 Create $3 $4); echo "Create,$3,$(($3*$4)),$(( $3*$4*1000000/(u-r) ))"
timed $2 Stat $3 $4
r=$(go $2x List $3 1); : > /tmp/l; s=0; for i in 1 2 3; do u=$(go $2 List $3 $4); s=$((s+u-r)); done; echo "List,$3,$((3*$3)),$(( 3*$3*1000000/s ))"
timed $2s CreateSyncClose $3 1000
r=$(go $2x Remove $3 1); u=$(go $2 Remove $3 $4); echo "Remove,$3,$(($3*$4)),$(( $3*$4*1000000/(u-r) ))"
