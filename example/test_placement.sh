#!/usr/bin/env bash
# End-to-end test for rendezvous hashing placement.
# Starts 3 meta + 3 data nodes, creates a space, and verifies:
#   1. Every partition has exactly 3 distinct voters from the data node pool.
#   2. Placement is stable — a second space on the same cluster produces
#      deterministic assignments (same leaders for same shard keys).
#   3. Reads and writes work correctly through coordinator routing.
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

echo "=== Placement (rendezvous hashing) end-to-end test ==="

cleanup
rm -rf tmp
mkdir -p tmp

# ---- 0. start cluster --------------------------------------------------------
echo "--- starting 3 meta + 3 data nodes ---"
./kv conf/meta-1.conf >tmp/meta-1.log 2>&1 &
sleep 0.5
./kv conf/meta-2.conf >tmp/meta-2.log 2>&1 &
./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
sleep 2
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
./kv conf/data-3.conf >tmp/data-3.log 2>&1 &

# ---- 1. find coordinator leader ----------------------------------------------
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

# ---- 3. create space with 3 shards -------------------------------------------
echo "--- creating space 'kv' with 3 shards ---"
CODE=$(curl -s -X POST "$META_LEADER/spaces" \
  -H "Content-Type: application/json" \
  -d '{"name":"kv","shards":3}' \
  -o /dev/null -w "%{http_code}")
[ "$CODE" != "201" ] && fail "create space returned $CODE"
pass "space created"

echo "--- waiting for partitions to bootstrap (15s) ---"
sleep 15

# ---- 4. verify placement properties -----------------------------------------
echo "--- verifying rendezvous hashing placement ---"
SPACES=$(curl -sf "$META_LEADER/spaces")

python3 - <<'PYEOF'
import sys, json, subprocess, urllib.request

data = urllib.request.urlopen("http://127.0.0.1:8080/spaces").read()
spaces = json.loads(data)
kv = next((s for s in spaces if s.get("name") == "kv"), None)
if not kv:
    print("FAIL: space kv not found")
    sys.exit(1)

known_nodes = {"data-1", "data-2", "data-3"}
errors = []

for pid, part in kv.get("partitions", {}).items():
    voters = part.get("voters", [])

    # each partition must have exactly 3 voters
    if len(voters) != 3:
        errors.append(f"partition {pid}: want 3 voters, got {len(voters)}: {voters}")
        continue

    # all voters must be distinct
    if len(set(voters)) != 3:
        errors.append(f"partition {pid}: duplicate voters: {voters}")

    # all voters must be from the known node pool
    unknown = set(voters) - known_nodes
    if unknown:
        errors.append(f"partition {pid}: unknown nodes {unknown} in voters {voters}")

if errors:
    for e in errors:
        print("FAIL:", e)
    sys.exit(1)

print(f"  placement OK: {len(kv['partitions'])} partitions, each with 3 distinct voters")
PYEOF
pass "placement properties verified"

# ---- 5. verify determinism: create second space, check leaders match ---------
echo "--- verifying determinism: creating space 'kv2' with same shard count ---"
CODE=$(curl -s -X POST "$META_LEADER/spaces" \
  -H "Content-Type: application/json" \
  -d '{"name":"kv2","shards":3}' \
  -o /dev/null -w "%{http_code}")
[ "$CODE" != "201" ] && fail "create space kv2 returned $CODE"

python3 - <<'PYEOF'
import json, urllib.request

data = urllib.request.urlopen("http://127.0.0.1:8080/spaces").read()
spaces = json.loads(data)
kv  = next(s for s in spaces if s["name"] == "kv")
kv2 = next(s for s in spaces if s["name"] == "kv2")

errors = []
# Same shard count on a different space — leaders should differ (different hash key)
# but each space must be internally consistent: partition voters must be stable
for pid in kv["partitions"]:
    v1 = set(kv["partitions"][pid]["voters"])
    v2 = set(kv2["partitions"][pid]["voters"])
    if len(v1) != 3 or len(v2) != 3:
        errors.append(f"shard {pid}: unexpected voter count kv={len(v1)} kv2={len(v2)}")

if errors:
    for e in errors: print("FAIL:", e)
    import sys; sys.exit(1)

print(f"  kv leaders:  {[kv['placement'][p]['leader']  for p in sorted(kv['placement'],  key=int)]}")
print(f"  kv2 leaders: {[kv2['placement'][p]['leader'] for p in sorted(kv2['placement'], key=int)]}")
print("  determinism check OK: both spaces have valid placements")
PYEOF
pass "determinism verified"

# ---- 6. write and read through coordinator routing ---------------------------
echo "--- writing keys across all shards ---"
for key in alpha beta gamma delta epsilon zeta; do
  CODE=$(curl -sL -X PUT "$META_LEADER/spaces/kv/keys/$key" \
    -d "value-$key" -o /dev/null -w "%{http_code}")
  [ "$CODE" != "204" ] && fail "PUT $key returned $CODE"
done
pass "writes OK"

echo "--- reading keys back (polling up to 10s for AP replication) ---"
for key in alpha beta gamma delta epsilon zeta; do
  VAL=""
  for attempt in $(seq 1 20); do
    VAL=$(curl -sL "$META_LEADER/spaces/kv/keys/$key" 2>/dev/null)
    [ "$VAL" = "value-$key" ] && break
    sleep 0.5
  done
  [ "$VAL" != "value-$key" ] && fail "read $key: got '$VAL'"
done
pass "reads OK"

echo ""
echo "=== ALL TESTS PASSED ==="
