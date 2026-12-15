#!/usr/bin/env bash
# Comprehensive node removal integration test.
#
# Runs three independent removal cycles, each starting from a fresh 3-voter
# cluster. Rendezvous hashing places a different designated leader per shard
# (data-1 → shard 1, data-2 → shard 2, data-3 → shard 3), so each cycle
# exercises removal of that partition's designated leader.
#
# NOTE: "add back" currently re-registers the node as a coordinator peer but
# does not wire it back into partition Raft groups. That is Phase 2 (reconcile
# loop). Once Phase 2 is in place, all three cycles can run sequentially within
# a single cluster (3-voter quorum is maintained throughout via voter swap).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

pass() { echo "  PASS: $*"; }
fail() { echo "  FAIL: $*"; exit 1; }

stop_all() {
  pkill -f "kv conf/meta-" 2>/dev/null || true
  pkill -f "kv conf/data-" 2>/dev/null || true
  sleep 1
  rm -rf tmp
}

cleanup() {
  echo "--- cleanup ---"
  stop_all
}
trap cleanup EXIT

# ---- helpers -----------------------------------------------------------------

start_cluster() {
  stop_all
  rm -rf tmp && mkdir -p tmp
  ./kv conf/meta-1.conf >tmp/meta-1.log 2>&1 &
  sleep 0.5
  ./kv conf/meta-2.conf >tmp/meta-2.log 2>&1 &
  ./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
  sleep 2
  ./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
  ./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
  ./kv conf/data-3.conf >tmp/data-3.log 2>&1 &
}

find_leader() {
  META_LEADER=""
  for i in $(seq 1 30); do
    for port in 8080 8081 8082; do
      LEADER_RAFT=$(curl -sf "http://127.0.0.1:$port/status" 2>/dev/null \
        | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('leader',{}).get('address',''))" 2>/dev/null || true)
      if [ -n "$LEADER_RAFT" ]; then
        case "$LEADER_RAFT" in
          *:12000) META_LEADER="http://127.0.0.1:8080" ;;
          *:12001) META_LEADER="http://127.0.0.1:8081" ;;
          *:12002) META_LEADER="http://127.0.0.1:8082" ;;
        esac
        [ -n "$META_LEADER" ] && return 0
      fi
    done
    sleep 0.5
  done
  fail "coordinator leader not elected"
}

wait_nodes() {
  local want="$1"
  for i in $(seq 1 30); do
    COUNT=$(curl -sf "$META_LEADER/nodes" 2>/dev/null \
      | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo 0)
    [ "$COUNT" -ge "$want" ] 2>/dev/null && return 0
    sleep 0.5
  done
  fail "only $COUNT data nodes registered, want $want"
}

# Wait for a node to disappear from gossip. observer_port is the HTTP port of a
# sibling node that stays alive during the wait; full cluster = 6 members.
wait_gossip_drop() {
  local observer_port="$1"
  for i in $(seq 1 30); do
    COUNT=$(curl -s "http://127.0.0.1:$observer_port/status" 2>/dev/null \
      | python3 -c "import sys,json; print(json.load(sys.stdin).get('members',99))" 2>/dev/null || echo 99)
    [ "$COUNT" -lt 6 ] 2>/dev/null && return 0
    sleep 0.5
  done
  echo "  WARN: gossip did not converge within 15s, proceeding"
}

put_key() {
  local key="$1" val="$2"
  # Use || echo "000" so a network error becomes a readable failure, not a
  # silent set -e exit from inside the command substitution.
  CODE=$(curl -sL -X PUT "$META_LEADER/spaces/kv/keys/$key" \
    -d "$val" -o /dev/null -w "%{http_code}" 2>/dev/null || echo "000")
  echo "$CODE"
}

get_key() {
  curl -sL "$META_LEADER/spaces/kv/keys/$1" 2>/dev/null || true
}

write_baseline() {
  for key in alpha beta gamma delta epsilon zeta; do
    CODE=$(put_key "$key" "value-$key")
    [ "$CODE" = "204" ] || fail "PUT $key returned $CODE"
  done
}

verify_reads() {
  local label="$1"
  for key in alpha beta gamma delta epsilon zeta; do
    VAL=""
    for attempt in $(seq 1 20); do
      VAL=$(get_key "$key")
      [ "$VAL" = "value-$key" ] && break
      sleep 0.5
    done
    [ "$VAL" = "value-$key" ] || fail "$label: read $key: got '$VAL'"
  done
  pass "$label: all keys readable"
}

verify_writes() {
  local label="$1"
  for key in w-one w-two w-three; do
    CODE=$(put_key "$key" "value-$key")
    [ "$CODE" = "204" ] || fail "$label: PUT $key returned $CODE"
  done
  for key in w-one w-two w-three; do
    VAL=""
    for attempt in $(seq 1 20); do
      VAL=$(get_key "$key")
      [ "$VAL" = "value-$key" ] && break
      sleep 0.5
    done
    [ "$VAL" = "value-$key" ] || fail "$label: read $key: got '$VAL'"
  done
  pass "$label: writes OK"
}

run_cycle() {
  local target="$1"      # data-1 | data-2 | data-3
  local conf="$2"        # conf file, e.g. conf/data-1.conf
  local observer="$3"    # HTTP port of a sibling alive during wait

  echo ""
  echo "===== CYCLE: remove $target ====="

  start_cluster
  find_leader
  echo "  coordinator leader: $META_LEADER"
  wait_nodes 3
  pass "cluster ready (3 data nodes)"

  CODE=$(curl -s -X POST "$META_LEADER/spaces" \
    -H "Content-Type: application/json" \
    -d '{"name":"kv","shards":3}' \
    -o /dev/null -w "%{http_code}")
  [ "$CODE" != "201" ] && fail "create space returned $CODE"

  # Print which node is designated leader per shard.
  curl -sf "$META_LEADER/spaces" | python3 -c "
import json,sys
spaces=json.load(sys.stdin)
kv=next(s for s in spaces if s['name']=='kv')
for p in sorted(kv['placement'], key=int):
    print(f'  shard {p}: designated leader = {kv[\"placement\"][p][\"leader\"]}')
"

  echo "  waiting for bootstrap (15s)..."
  sleep 15

  write_baseline
  verify_reads "pre-removal"

  echo "  killing $target..."
  pkill -f "kv $conf" 2>/dev/null || true
  wait_gossip_drop "$observer"

  CODE=$(curl -s -X DELETE "$META_LEADER/nodes/$target" -o /dev/null -w "%{http_code}")
  [ "$CODE" != "204" ] && fail "DELETE $target returned $CODE"
  pass "$target removed (2-voter quorum remains)"

  sleep 2
  verify_reads "after $target removal"
  verify_writes "after $target removal"

  echo "  restarting $target (re-registers with coordinator; Phase 2 restores partition Raft)..."
  ./kv "$conf" >>"tmp/$target.log" 2>&1 &
  wait_nodes 3
  pass "$target re-registered"
  verify_reads "after $target re-join"

  pass "cycle $target complete"
}

echo "=== Node removal cycle integration test ==="
echo "  Each cycle uses a fresh 3-voter cluster so removal is always from a"
echo "  healthy quorum. Covers designated leader removal for each partition."
echo ""

# data-1 is the designated leader for shard 1 (rendezvous hash).
run_cycle "data-1" "conf/data-1.conf" "9081"

# data-2 is the designated leader for shard 2.
run_cycle "data-2" "conf/data-2.conf" "9082"

# data-3 is the designated leader for shard 3.
run_cycle "data-3" "conf/data-3.conf" "9081"

echo ""
echo "=== ALL CYCLES PASSED ==="
echo ""
echo "Phase 2 TODO: run all three cycles sequentially in one cluster,"
echo "verifying that add-back restores the node to partition Raft groups."
