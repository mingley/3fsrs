#!/bin/bash
# rounds.sh ROUNDS FILES "WORKERS..": alternate both systems, with fresh data in
# new directories under $WORK, which stay there.
set -u
D=$(cd "$(dirname "$0")" && pwd)
upstream() { # FDB_PROCESSES ROUND FILES WORKERS
  local w=$(mktemp -d "$WORK/upstream.XXXX") n=0
  "$D/upstream.sh" up "$w" $1 >"$w/up.log" 2>&1
  for c in $4; do n=$((n+1)); "$D/upbench.sh" "$w" r$n $c $3 | sed "s/^/$2,upstream-$1,/"; done
  "$D/upstream.sh" down "$w"; sleep 2
}
ours() { # COPIES ROUND FILES WORKERS
  "$D/ours.sh" $1 "$4" $3 4 2>&1 | grep -E "^(Create|Stat|List|Remove|CreateSyncClose)," | sed "s/^/$2,ours-$1,/"
}
for r in $(seq 1 $1); do
  upstream 1 $r $2 "$3"; ours 1 $r $2 "$3"; upstream 4 $r $2 "$3"; ours 3 $r $2 "$3"
done
