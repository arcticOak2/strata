#!/usr/bin/env bash
# End-to-end test for RemoveNode: data correctness during and after node removal.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

META_URL="http://127.0.0.1:8080"
# Data nodes HTTP ports: 9080 (data-1), 9081 (data-2), 9082 (data-3)

pass() { echo "  PASS: $*"; }
fail() { echo "  FAIL: $*"; exit 1; }

cleanup() {
  echo "--- cleanup ---"
  pkill -f "kv conf/meta-"   2>/dev/null || true
  pkill -f "kv conf/data-"   2>/dev/null || true
  sleep 1
  rm -rf tmp
}
trap cleanup EXIT

echo "=== Remove Node end-to-end test ==="

# ---- 0. fresh start ----------------------------------------------------------
cleanup
rm -rf tmp
mkdir -p tmp

echo "--- starting cluster ---"
./kv conf/meta-1.conf >tmp/meta-1.log 2>&1 &
sleep 0.5
./kv conf/meta-2.conf >tmp/meta-2.log 2>&1 &
./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
sleep 2
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
./kv conf/data-3.conf >tmp/data-3.log 2>&1 &

echo "--- waiting for coordinator to elect leader (10s) ---"
for i in $(seq 1 20); do
  if curl -sf "$META_URL/status" >/dev/null 2>&1; then break; fi
  sleep 0.5
done

META_LEADER=""
for i in $(seq 1 20); do
  for port in 8080 8081 8082; do
    LEADER_RAFT=$(curl -sf "http://127.0.0.1:$port/status" 2>/dev/null \
      | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('leader',{}).get('address',''))" 2>/dev/null || true)
    if [ -n "$LEADER_RAFT" ]; then
      case "$LEADER_RAFT" in
        *:12000) META_LEADER="http://127.0.0.1:8080" ;;
        *:12001) META_LEADER="http://127.0.0.1:8081" ;;
        *:12002) META_LEADER="http://127.0.0.1:8082" ;;
      esac
      [ -n "$META_LEADER" ] && break 2
    fi
  done
  sleep 0.5
done
[ -z "$META_LEADER" ] && fail "coordinator leader not elected"
pass "coordinator leader at $META_LEADER"

# ---- 1. create space ---------------------------------------------------------
echo "--- creating space 'kv' (3 shards, 3 voters) ---"
RESP=$(curl -sf -X POST "$META_LEADER/spaces" \
  -H "Content-Type: application/json" \
  -d '{"name":"kv","shards":3,"replication_factor":3}' \
  -w "\n%{http_code}" 2>&1)
CODE=$(echo "$RESP" | tail -1)
[ "$CODE" != "201" ] && fail "create space returned $CODE: $RESP"
pass "space created"

echo "--- waiting for data nodes to bootstrap partitions (15s) ---"
sleep 15

# ---- 2. write baseline data --------------------------------------------------
echo "--- writing baseline keys ---"
for key in alpha beta gamma delta epsilon zeta; do
  CODE=$(curl -sL -X PUT "$META_LEADER/spaces/kv/keys/$key" \
    -d "value-$key" -o /dev/null -w "%{http_code}" 2>&1)
  [ "$CODE" != "204" ] && fail "PUT $key returned $CODE"
done
pass "baseline keys written"

# ---- 3. verify reads before remove ------------------------------------------
echo "--- verifying reads before remove ---"
for key in alpha beta gamma delta epsilon zeta; do
  VAL=$(curl -sL "$META_LEADER/spaces/kv/keys/$key" 2>&1)
  [ "$VAL" != "value-$key" ] && fail "pre-remove read $key: got '$VAL'"
done
pass "all keys readable pre-remove"

# ---- 4. remove data-3 --------------------------------------------------------
echo "--- stopping data-3 ---"
pkill -f "kv conf/data-3.conf" 2>/dev/null || true

echo "--- waiting for gossip to detect data-3 departure (~10s) ---"
for i in $(seq 1 30); do
  ALIVE=$(curl -sf "$META_LEADER/status" 2>/dev/null \
    | python3 -c "
import sys,json
d=json.load(sys.stdin)
members=d.get('members',[])
print('yes' if any(m.get('name')=='data-3' for m in members) else 'no')
" 2>/dev/null || echo "yes")
  [ "$ALIVE" = "no" ] && break
  sleep 0.5
done

echo "--- calling DELETE /nodes/data-3 ---"
CODE=$(curl -sf -X DELETE "$META_LEADER/nodes/data-3" -o /dev/null -w "%{http_code}" 2>&1)
[ "$CODE" != "204" ] && fail "DELETE /nodes/data-3 returned $CODE"
pass "RemoveNode returned 204"

# Give Raft time to commit the removal across partition groups
sleep 3

# ---- 5. verify coordinator state updated ------------------------------------
echo "--- checking coordinator state after remove ---"
SPACES=$(curl -sf "$META_LEADER/spaces" 2>&1)
if echo "$SPACES" | python3 -c "
import sys, json
spaces = json.load(sys.stdin)
# spaces is a list of space objects
kv = next((s for s in spaces if s.get('name') == 'kv'), None)
if not kv:
    print('FAIL: space kv not found')
    sys.exit(1)
ok = True
for pid, part in kv.get('partitions', {}).items():
    voters = part.get('voters', [])
    if 'data-3' in voters:
        print(f'FAIL: partition {pid} still has data-3 in voters: {voters}')
        ok = False
    if len(voters) != 2:
        print(f'WARN: partition {pid} has {len(voters)} voters (expected 2): {voters}')
if ok:
    print('coordinator state OK: data-3 removed from all partitions')
else:
    sys.exit(1)
" 2>&1; then
  pass "coordinator state verified"
else
  fail "coordinator state check failed"
fi

# ---- 6. reads still work after remove ----------------------------------------
echo "--- verifying reads after remove (2-voter quorum) ---"
for key in alpha beta gamma delta epsilon zeta; do
  VAL=$(curl -sL "$META_LEADER/spaces/kv/keys/$key" 2>&1)
  [ "$VAL" != "value-$key" ] && fail "post-remove read $key: got '$VAL'"
done
pass "all keys readable after remove"

# ---- 7. writes still work after remove ----------------------------------------
echo "--- verifying writes after remove ---"
for key in new-1 new-2 new-3; do
  CODE=$(curl -sL -X PUT "$META_LEADER/spaces/kv/keys/$key" \
    -d "value-$key" -o /dev/null -w "%{http_code}" 2>&1)
  [ "$CODE" != "204" ] && fail "post-remove PUT $key returned $CODE"
done
pass "writes work after remove (2-voter quorum)"

# Give Raft followers time to replicate the committed entries before reading
sleep 1

# ---- 8. read back newly written keys ----------------------------------------
for key in new-1 new-2 new-3; do
  VAL=$(curl -sL "$META_LEADER/spaces/kv/keys/$key" 2>&1)
  [ "$VAL" != "value-$key" ] && fail "new key $key: got '$VAL'"
done
pass "new keys readable after remove"

echo ""
echo "=== ALL TESTS PASSED ==="
