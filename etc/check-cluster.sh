#!/usr/bin/env bash

# Part III-A: do N nodes, configured from etcd, serve one replicated log?
#   etc/check-cluster.sh       (after etc/cluster.sh up N, Docker or --local)
#   etc/check-cluster.sh 3     only checks 1-3 (Part III-C without the recovery bonus)
# The log is ordered by the ordering service (cmd/sequencer), which stands in
# for consensus and never crashes; any node may crash. Checks 2-4 use the
# example's REST API (/v1/keys): change them to your own service's operations.
# 1. every node claimed a slot, is alive and ready in etcd, and answers GET /status;
#    the ordering service published its address (not with --rlog=paxos: there is none),
# 2. each node answers a read of the sample data,
# 3. a write on n1 and on nN is read back on every node,
# 4. (N > 1) crash n1: etcd sees it gone, a write on n2 is read on the others;
#    restart n1: it is ready again and has caught up with that write.
set -uo pipefail
cd "$(dirname "$0")/.."
N=$(cut -d' ' -f2 deploy/state 2>/dev/null) || { echo "no cluster: etc/cluster.sh up N"; exit 1; }
LAST=${1:-4}; case $LAST in 3|4) ;; *) echo "usage: etc/check-cluster.sh [3]"; exit 2 ;; esac
FAIL=0
ok()   { printf '  ok   %s\n' "$*"; }
bad()  { printf '  FAIL %s\n' "$*"; FAIL=1; }
code() { curl -s -m 2 -o /dev/null -w '%{http_code}' "$@"; }
rest() { echo "localhost:$((8080 + ${1#n}))"; }
# field <id> <col>: column of smrctl status for server <id> (3 ADDR, 4 ALIVE, 5 READY)
field() { etc/cluster.sh smrctl status 2>/dev/null | awk -v id="$1" -v c="$2" '$2 == id { print $c }'; }
# until <seconds> <cmd...>: retry until the command succeeds
until_ok() { local s=$1; shift; for _ in $(seq 1 $((s * 5))); do "$@" && return 0; sleep 0.2; done; return 1; }
is()      { [ "$(field "$1" "$2")" = "$3" ]; }
reads()   { [ "$(code "$(rest "$1")/v1/keys/$2")" = 200 ]; }
write()   { code -X POST "$(rest "$1")/v1/keys/$2/value" -H 'Content-Type: application/json' -d '{"set":"1"}'; }
seen_on() { # seen_on <key> <node>...: the key is read back on every node
  local k=$1 i; shift
  for i in "$@"; do until_ok 3 reads "$i" "$k" && ok "$i GET $k" || bad "$i GET $k"; done
}
all() { seq 1 "$N" | sed 's/^/n/'; }

printf '\n== 1/4 nodes in etcd and /status\n'
seq_addr=$(etc/cluster.sh smrctl status | sed -n '1s/.*sequencer //p')
alg=$(etc/cluster.sh smrctl status | sed -n '1s/.*consensus \([^ ]*\) .*/\1/p')
if [ "$alg" = paxos ]; then ok "the log: your consensus, in every node (no ordering service)"
else [ -n "$seq_addr" ] && [ "$seq_addr" != - ] && ok "ordering service at $seq_addr" || bad "ordering service: no address in etcd"; fi
for i in $(all); do
  is "$i" 4 yes && is "$i" 5 yes && ok "$i alive and ready at $(field "$i" 3)" || bad "$i not alive+ready in etcd"
  [ "$(code "$(rest "$i")/status")" = 200 ] && ok "$i GET /status" || bad "$i GET /status"
done

printf '\n== 2/4 sample data on every node\n'
for i in $(all); do
  reads "$i" key_fruit%2Fapple && ok "$i GET fruit/apple" || bad "$i GET fruit/apple"
done

printf '\n== 3/4 write on one node, read on every node\n'
writers=n1; [ "$N" -gt 1 ] && writers="n1 n$N"   # one node: write once
for w in $writers; do
  k="key_check-$$-$w"
  c=$(write "$w" "$k"); [ "$c" = 201 ] && ok "$w POST $k: 201" || bad "$w POST $k: $c"
  seen_on "$k" $(all)
done

printf '\n== 4/4 crash and restart n1\n'
if [ "$LAST" = 3 ]; then
  echo "  (skipped: checks 1-3 only)"
elif [ "$N" -lt 2 ]; then
  echo "  (skipped: needs N > 1)"
else
  others=$(all | grep -vx n1)
  etc/cluster.sh kill n1 >/dev/null
  start=$(date +%s)
  until_ok 15 is n1 4 no && ok "etcd: n1 not alive after ~$(($(date +%s) - start)) s" || bad "etcd: n1 still alive"
  k="key_check-$$-down"
  c=$(write n2 "$k"); [ "$c" = 201 ] && ok "n2 POST $k while n1 is down: 201" || bad "n2 POST $k: $c"
  seen_on "$k" $others
  etc/cluster.sh restart n1 >/dev/null
  until_ok 20 is n1 5 yes && ok "n1 ready again" || bad "n1 not ready after restart"
  seen_on "$k" n1
fi

done_msg='all checks passed'; [ "$LAST" = 3 ] && done_msg='checks 1-3 passed'
[ $FAIL = 0 ] && printf '\n%s\n' "$done_msg" || { printf '\nsome checks FAILED\n'; exit 1; }
