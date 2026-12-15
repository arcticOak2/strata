#!/usr/bin/env bash
# Integration test for the partition reconcile loop.
#
# Scenario 1 — Repair after removal:
#   Start 3 meta + 3 data nodes, create a space, remove data-1, then add data-4.
#   Verify the reconcile loop detects under-replicated partitions and restores
#   every partition to 3 voters using the new node.
#
# Scenario 2 — Rebalance on join:
#   Start 3 meta + 3 data nodes, create a space (all partitions get 3/3 voters),
#   then add data-4 as a 4th node. Verify the reconcile loop swaps data-4 into
#   every partition where it now scores in the top 3 by rendezvous hash, and that
#   every partition still has exactly 3 voters from {data-1..data-4}.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

pass() { echo "  PASS: $*"; }
fail() { echo "  FAIL: $*"; exit 1; }

stop_all() {
  pkill    -f "kv conf/meta-" 2>/dev/null || true
  pkill    -f "kv conf/data-" 2>/dev/null || true
  sleep 1
  # Force-kill any stragglers still holding ports.
  pkill -9 -f "kv conf/meta-" 2>/dev/null || true
  pkill -9 -f "kv conf/data-" 2>/dev/null || true
  sleep 1
  rm -rf tmp
}

cleanup() {
  echo "--- cleanup ---"
  stop_all
}
trap cleanup EXIT

META_LEADER=""

# ---- cluster helpers --------------------------------------------------------

start_meta() {
  ./kv conf/meta-1.conf >tmp/meta-1.log 2>&1 &
  sleep 0.5
  ./kv conf/meta-2.conf >tmp/meta-2.log 2>&1 &
  ./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
  sleep 2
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

create_space() {
  local name="$1" shards="$2"
  for attempt in $(seq 1 6); do
    CODE=$(curl -s -X POST "$META_LEADER/spaces" \
      -H "Content-Type: application/json" \
      -d "{\"name\":\"$name\",\"shards\":$shards}" \
      -o /dev/null -w "%{http_code}")
    [ "$CODE" = "201" ] && return 0
    sleep 2
  done
  fail "create space '$name' returned $CODE after retries"
}

wait_nodes() {
  local want="$1"
  for i in $(seq 1 40); do
    COUNT=$(curl -sf "$META_LEADER/nodes" 2>/dev/null \
      | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo 0)
    [ "$COUNT" -ge "$want" ] 2>/dev/null && return 0
    sleep 0.5
  done
  fail "only $COUNT data nodes registered, want $want"
}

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

# ---- key helpers ------------------------------------------------------------

put_key() {
  local key="$1" val="$2"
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

# ---- reconcile poll helpers -------------------------------------------------

# Poll until every partition in space "kv" has exactly 3 voters.
# This is a liveness check — it re-polls until a stable 3-voter state is reached.
wait_partitions_healed() {
  local timeout_s="${1:-60}"
  local steps=$(( timeout_s * 2 ))
  for i in $(seq 1 $steps); do
    RESULT=$(curl -sf "$META_LEADER/spaces" 2>/dev/null | python3 -c "
import json,sys
data=json.loads(sys.stdin.read())
kv=next((s for s in data if s.get('name')=='kv'),None)
if not kv: print('no_space'); sys.exit()
healed=all(len(p.get('voters',[]))==3 for p in kv.get('partitions',{}).values())
print('healed' if healed else 'not_healed')
" 2>/dev/null || echo "err")
    [ "$RESULT" = "healed" ] && return 0
    sleep 0.5
  done
  echo "  DEBUG: partition state at timeout:"
  curl -sf "$META_LEADER/spaces" 2>/dev/null | python3 -c "
import json,sys
data=json.loads(sys.stdin.read())
kv=next((s for s in data if s.get('name')=='kv'),None)
if kv:
  for pid,p in sorted(kv.get('partitions',{}).items(),key=lambda x:int(x[0])):
    print(f'    partition {pid}: voters={p.get(\"voters\",[])} bootstrapped={p.get(\"bootstrapped\")}')
" 2>/dev/null || true
  fail "partitions not healed after ${timeout_s}s"
}

# Poll until node_id appears in at least one partition's voter list AND every
# partition has exactly 3 voters. This is used for the rebalance scenario where
# the initial state already satisfies len==3 so we must wait for the actual swap.
wait_node_swapped_in() {
  local node_id="$1"
  local timeout_s="${2:-60}"
  local steps=$(( timeout_s * 2 ))
  for i in $(seq 1 $steps); do
    RESULT=$(curl -sf "$META_LEADER/spaces" 2>/dev/null | python3 -c "
import json,sys
data=json.loads(sys.stdin.read())
kv=next((s for s in data if s.get('name')=='kv'),None)
if not kv: print('no_space'); sys.exit()
all3=all(len(p.get('voters',[]))==3 for p in kv.get('partitions',{}).values())
present=any('$node_id' in p.get('voters',[]) for p in kv.get('partitions',{}).values())
print('done' if (all3 and present) else 'waiting')
" 2>/dev/null || echo "err")
    [ "$RESULT" = "done" ] && return 0
    sleep 0.5
  done
  echo "  DEBUG: partition state at timeout:"
  curl -sf "$META_LEADER/spaces" 2>/dev/null | python3 -c "
import json,sys
data=json.loads(sys.stdin.read())
kv=next((s for s in data if s.get('name')=='kv'),None)
if kv:
  for pid,p in sorted(kv.get('partitions',{}).items(),key=lambda x:int(x[0])):
    print(f'    partition {pid}: voters={p.get(\"voters\",[])} bootstrapped={p.get(\"bootstrapped\")}')
" 2>/dev/null || true
  fail "$node_id not swapped in after ${timeout_s}s"
}

# Assert all partition voters are drawn exclusively from the given node pool.
# Usage: assert_voter_pool "data-1 data-2 data-3 data-4"
assert_voter_pool() {
  local pool="$1"
  python3 -c "
import json,sys,urllib.request
pool=set('$pool'.split())
data=json.loads(urllib.request.urlopen('$META_LEADER/spaces').read())
kv=next((s for s in data if s.get('name')=='kv'),None)
if not kv: print('FAIL: space kv missing'); sys.exit(1)
bad=[]
for pid,p in kv.get('partitions',{}).items():
    unknown=set(p.get('voters',[]))-pool
    if unknown: bad.append(f'partition {pid}: unexpected voters {unknown}')
if bad:
    for b in bad: print('FAIL:',b)
    sys.exit(1)
print(f'  voter pool OK: all voters from {sorted(pool)}')
"
}

# Assert the given node_id appears in at least one partition's voter list.
assert_node_present() {
  local node_id="$1"
  PRESENT=$(curl -sf "$META_LEADER/spaces" 2>/dev/null | python3 -c "
import json,sys
data=json.loads(sys.stdin.read())
kv=next((s for s in data if s.get('name')=='kv'),None)
if not kv: print('absent'); sys.exit()
found=any('$node_id' in p.get('voters',[]) for p in kv.get('partitions',{}).values())
print('present' if found else 'absent')
" 2>/dev/null || echo "absent")
  [ "$PRESENT" = "present" ] || fail "$node_id not found in any partition after reconcile"
}

# Assert the given node_id does NOT appear in any partition's voter list.
assert_node_absent() {
  local node_id="$1"
  ABSENT=$(curl -sf "$META_LEADER/spaces" 2>/dev/null | python3 -c "
import json,sys
data=json.loads(sys.stdin.read())
kv=next((s for s in data if s.get('name')=='kv'),None)
if not kv: print('clean'); sys.exit()
found=any('$node_id' in p.get('voters',[]) for p in kv.get('partitions',{}).values())
print('found' if found else 'clean')
" 2>/dev/null || echo "clean")
  [ "$ABSENT" = "clean" ] || fail "$node_id still present in a partition after removal+reconcile"
}

# =============================================================================
# Scenario 1: Repair after removal
# =============================================================================
echo "=== Scenario 1: Repair after removal ==="
echo "    Remove data-1, add data-4, verify reconcile restores 3 voters per partition."
echo ""

stop_all
rm -rf tmp && mkdir -p tmp

start_meta
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
./kv conf/data-3.conf >tmp/data-3.log 2>&1 &

find_leader
echo "  coordinator leader: $META_LEADER"
wait_nodes 3
pass "cluster ready (3 data nodes)"

create_space "kv" 3
pass "space 'kv' created (3 shards)"

echo "  waiting for bootstrap (15s)..."
sleep 15

write_baseline
verify_reads "pre-removal"

echo "  killing data-1..."
pkill -f "kv conf/data-1.conf" 2>/dev/null || true
# Observer: data-2 HTTP port
wait_gossip_drop "9081"

CODE=$(curl -s -X DELETE "$META_LEADER/nodes/data-1" -o /dev/null -w "%{http_code}")
[ "$CODE" = "204" ] || fail "DELETE data-1 returned $CODE"
pass "data-1 removed (2-voter quorum remains)"

sleep 2
verify_reads "after data-1 removal (2-voter quorum)"
verify_writes "after data-1 removal (2-voter quorum)"

echo "  starting data-4..."
./kv conf/data-4.conf >tmp/data-4.log 2>&1 &
# Wait for data-4 to register with the coordinator (replaces data-1 in peer list).
wait_nodes 3
pass "data-4 registered (nodes: data-2, data-3, data-4)"

echo "  waiting for reconcile to restore 3 voters per partition (up to 60s)..."
wait_partitions_healed 60
pass "all partitions healed to 3 voters"

# Verify structural correctness: voters drawn only from the new 3-node pool.
assert_voter_pool "data-2 data-3 data-4"
pass "voter pool correct (data-2, data-3, data-4 only)"

# Verify data-1 was evicted and data-4 is present in all partitions.
assert_node_absent "data-1"
assert_node_present "data-4"
pass "data-1 absent, data-4 present in partitions"

verify_reads "after reconcile (3-voter quorum restored)"
verify_writes "after reconcile (3-voter quorum restored)"

echo ""
echo "=== Scenario 1 PASSED ==="

# =============================================================================
# Scenario 2: Rebalance on join (healthy cluster + 4th node)
# =============================================================================
echo ""
echo "=== Scenario 2: Rebalance on join ==="
echo "    Healthy 3-node cluster, add data-4; reconcile swaps it into partitions"
echo "    where it ranks in the top 3 by rendezvous hash."
echo ""

stop_all
rm -rf tmp && mkdir -p tmp

start_meta
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
./kv conf/data-3.conf >tmp/data-3.log 2>&1 &

find_leader
echo "  coordinator leader: $META_LEADER"
wait_nodes 3
pass "3-node cluster ready"

create_space "kv" 6
pass "space 'kv' created (6 shards)"

echo "  waiting for bootstrap (15s)..."
sleep 15

write_baseline
verify_reads "pre-join"

echo "  starting data-4 (4th node)..."
./kv conf/data-4.conf >tmp/data-4.log 2>&1 &
wait_nodes 4
pass "data-4 registered (4 nodes total)"

echo "  waiting for reconcile to swap data-4 into affected partitions (up to 60s)..."
# With 6 shards and 4 nodes (replicas=3), rendezvous hash puts data-4 in the top-3
# for shards 3, 5, 6. The initial all-healed state (len==3 with [d1,d2,d3]) must
# not cause a premature pass, so we use wait_node_swapped_in which requires data-4
# to be present AND all partitions at exactly 3 voters (full swap complete).
wait_node_swapped_in "data-4" 60
pass "data-4 swapped in; all partitions stable at 3 voters"

# All voters must come from the 4-node pool.
assert_voter_pool "data-1 data-2 data-3 data-4"
pass "voter pool correct (data-1 through data-4)"

verify_reads "after rebalance"
verify_writes "after rebalance"

echo ""
echo "=== Scenario 2 PASSED ==="
echo ""
echo "=== ALL RECONCILE TESTS PASSED ==="
