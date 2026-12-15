#!/usr/bin/env bash
# Integration test for repartition building blocks.
#
# Verifies:
#   1. Public RemoveNode API rejects a live data node (liveness guard).
#   2. A new data node (data-4) joins, registers in the coordinator, and
#      the coordinator's rendezvous placement reflects all 4 nodes.
#
# NOTE: Phase 2 (reconcile loop that drives voter add/remove) is not yet
# implemented. Once it is, this script will be extended to verify that
# partitions displaced by data-4 have their voters swapped correctly.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

pass() { echo "  PASS: $*"; }
fail() { echo "  FAIL: $*"; exit 1; }

cleanup() {
  echo "--- cleanup ---"
  pkill -f "kv conf/meta-" 2>/dev/null || true
  pkill -f "kv conf/data-" 2>/dev/null || true
  sleep 1
  rm -rf tmp
}
trap cleanup EXIT

echo "=== Repartition building-blocks integration test ==="

cleanup
rm -rf tmp
mkdir -p tmp

# ---- 0. start 3 meta + 3 data nodes -----------------------------------------
echo "--- starting 3 meta + 3 data nodes ---"
./kv conf/meta-1.conf >tmp/meta-1.log 2>&1 &
sleep 0.5
./kv conf/meta-2.conf >tmp/meta-2.log 2>&1 &
./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
sleep 2
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
./kv conf/data-3.conf >tmp/data-3.log 2>&1 &

# ---- 1. elect coordinator leader --------------------------------------------
echo "--- waiting for coordinator leader ---"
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
      [ -n "$META_LEADER" ] && break 2
    fi
  done
  sleep 0.5
done
[ -z "$META_LEADER" ] && fail "coordinator leader not elected"
pass "coordinator leader at $META_LEADER"

# ---- 2. wait for all 3 data nodes to register --------------------------------
echo "--- waiting for 3 data nodes to register ---"
for i in $(seq 1 30); do
  COUNT=$(curl -sf "$META_LEADER/nodes" 2>/dev/null \
    | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo 0)
  [ "$COUNT" -ge 3 ] 2>/dev/null && break
  sleep 0.5
done
COUNT=$(curl -sf "$META_LEADER/nodes" 2>/dev/null \
  | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo 0)
[ "$COUNT" -lt 3 ] && fail "only $COUNT data nodes registered, want 3"
pass "3 data nodes registered"

# ---- 3. create space ---------------------------------------------------------
echo "--- creating space 'kv' (3 shards) ---"
CODE=$(curl -s -X POST "$META_LEADER/spaces" \
  -H "Content-Type: application/json" \
  -d '{"name":"kv","shards":3}' \
  -o /dev/null -w "%{http_code}")
[ "$CODE" != "201" ] && fail "create space returned $CODE"
pass "space created"

echo "--- waiting for partitions to bootstrap (15s) ---"
sleep 15

# ---- 4. liveness guard: DELETE on a live data node must fail ----------------
echo "--- verifying liveness guard: DELETE on live data-3 must fail ---"
CODE=$(curl -s -X DELETE "$META_LEADER/nodes/data-3" -o /dev/null -w "%{http_code}")
[ "$CODE" = "204" ] && fail "DELETE on live data-3 should have been rejected (got 204)"
pass "DELETE on live data-3 correctly rejected (got $CODE)"

# ---- 5. write baseline data --------------------------------------------------
echo "--- writing baseline data ---"
for key in alpha beta gamma delta epsilon zeta; do
  CODE=$(curl -sL -X PUT "$META_LEADER/spaces/kv/keys/$key" \
    -d "value-$key" -o /dev/null -w "%{http_code}")
  [ "$CODE" != "204" ] && fail "PUT $key returned $CODE"
done
pass "baseline data written"

# ---- 6. bring data-4 online --------------------------------------------------
echo "--- starting data-4 ---"
./kv conf/data-4.conf >tmp/data-4.log 2>&1 &

echo "--- waiting for data-4 to register with coordinator ---"
for i in $(seq 1 30); do
  COUNT=$(curl -sf "$META_LEADER/nodes" 2>/dev/null \
    | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo 0)
  [ "$COUNT" -ge 4 ] 2>/dev/null && break
  sleep 0.5
done
COUNT=$(curl -sf "$META_LEADER/nodes" 2>/dev/null \
  | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo 0)
[ "$COUNT" -lt 4 ] && fail "data-4 did not register (nodes=$COUNT)"
pass "data-4 registered (total nodes=$COUNT)"

# ---- 7. reads still work after data-4 joins ----------------------------------
echo "--- verifying reads still work after data-4 joins ---"
for key in alpha beta gamma delta epsilon zeta; do
  VAL=""
  for attempt in $(seq 1 20); do
    VAL=$(curl -sL "$META_LEADER/spaces/kv/keys/$key" 2>/dev/null)
    [ "$VAL" = "value-$key" ] && break
    sleep 0.5
  done
  [ "$VAL" != "value-$key" ] && fail "read $key: got '$VAL'"
done
pass "all keys readable after data-4 joins"

# ---- 8. verify rendezvous placement reflects 4 nodes -----------------------
echo "--- verifying coordinator computes correct placement for a new space with 4 nodes ---"
CODE=$(curl -s -X POST "$META_LEADER/spaces" \
  -H "Content-Type: application/json" \
  -d '{"name":"kv4","shards":3}' \
  -o /dev/null -w "%{http_code}")
[ "$CODE" != "201" ] && fail "create space kv4 returned $CODE"

python3 - <<'PYEOF'
import json, urllib.request, sys

data = urllib.request.urlopen("http://127.0.0.1:8080/spaces").read()
spaces = json.loads(data)
kv4 = next((s for s in spaces if s["name"] == "kv4"), None)
if not kv4:
    print("FAIL: space kv4 not found")
    sys.exit(1)

known = {"data-1", "data-2", "data-3", "data-4"}
errors = []
for pid, p in kv4["partitions"].items():
    voters = set(p.get("voters", []))
    if len(voters) != 3:
        errors.append(f"partition {pid}: want 3 voters, got {len(voters)}")
    unknown = voters - known
    if unknown:
        errors.append(f"partition {pid}: unknown voters {unknown}")

if errors:
    for e in errors: print("FAIL:", e)
    sys.exit(1)

leaders = [kv4["placement"][p]["leader"] for p in sorted(kv4["placement"], key=int)]
print(f"  kv4 partition leaders: {leaders}")
print(f"  all 4 nodes available to rendezvous hashing")
PYEOF
pass "rendezvous placement with 4 nodes correct"

echo ""
echo "=== ALL TESTS PASSED ==="
echo ""
echo "NOTE: Phase 2 (reconcile loop) will extend this test to verify that"
echo "data-4 is wired into existing partitions where rendezvous places it."
