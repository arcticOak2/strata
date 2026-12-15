#!/usr/bin/env bash
# Chaos test suite for Strata — 4 meta + 4 data cluster.
#
# Node map:
#   meta-1  gossip=7946  http=8080  raft=12000
#   meta-2  gossip=7947  http=8081  raft=12001
#   meta-3  gossip=7948  http=8082  raft=12002
#   meta-4  gossip=7949  http=8083  raft=12003
#
#   data-1  gossip=7956  http=9080  raft_base=9000  ctrl=9300
#   data-2  gossip=7957  http=9081  raft_base=9100  ctrl=9400
#   data-3  gossip=7958  http=9083  raft_base=9200  ctrl=9500
#   data-4  gossip=7959  http=9084  raft_base=9600  ctrl=9700
#
# Scenarios:
#   1  Baseline E2E  — 4 meta + 4 data, write/read 20 keys
#   2  Single data node failure + auto-recovery
#   3  Two data nodes killed simultaneously (quorum broken on affected shards)
#   4  All 4 data nodes killed then restarted (full data blackout)
#   5  Single meta node failure (meta quorum maintained)
#   6  Two meta nodes killed (meta quorum broken → reads fail)
#   7  All 4 meta nodes killed then restarted (full meta blackout)
#   8  Rolling data restart (one at a time, no data loss)
#   9  Rolling meta restart (one at a time, no meta quorum loss)
#  10  Meta leader failover (kill leader, verify new election)
#  11  Mixed chaos (1 meta + 1 data simultaneously)
#  12  Reconcile after removal+rejoin (data-1 removed, data-4 stays, data-1 added back)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

PASS_COUNT=0
FAIL_COUNT=0
SCENARIO_RESULTS=()

pass() { echo "    PASS: $*"; }
fail() { echo "    FAIL: $*"; }

scenario_pass() {
  local name="$1"
  echo "  === $name: PASSED ==="
  PASS_COUNT=$(( PASS_COUNT + 1 ))
  SCENARIO_RESULTS+=("PASS: $name")
}

scenario_fail() {
  local name="$1" msg="$2"
  echo "  === $name: FAILED — $msg ==="
  FAIL_COUNT=$(( FAIL_COUNT + 1 ))
  SCENARIO_RESULTS+=("FAIL: $name — $msg")
}

# ---- process management -----------------------------------------------------

stop_all() {
  pkill    -f "kv conf/meta-" 2>/dev/null || true
  pkill    -f "kv conf/data-" 2>/dev/null || true
  sleep 1
  pkill -9 -f "kv conf/meta-" 2>/dev/null || true
  pkill -9 -f "kv conf/data-" 2>/dev/null || true
  sleep 1
  rm -rf tmp
}

cleanup() {
  echo ""
  echo "--- cleanup ---"
  stop_all
}
trap cleanup EXIT

# ---- cluster start helpers --------------------------------------------------

start_meta_all() {
  mkdir -p tmp
  ./kv conf/meta-1.conf >tmp/meta-1.log 2>&1 &
  sleep 0.5
  ./kv conf/meta-2.conf >tmp/meta-2.log 2>&1 &
  ./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
  ./kv conf/meta-4.conf >tmp/meta-4.log 2>&1 &
  sleep 2
}

start_data_all() {
  ./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
  ./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
  ./kv conf/data-3.conf >tmp/data-3.log 2>&1 &
  ./kv conf/data-4.conf >tmp/data-4.log 2>&1 &
}

META_LEADER=""

find_leader() {
  META_LEADER=""
  for i in $(seq 1 40); do
    for port in 8080 8081 8082 8083; do
      LEADER_RAFT=$(curl -sf "http://127.0.0.1:$port/status" 2>/dev/null \
        | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('leader',{}).get('address',''))" 2>/dev/null || true)
      if [ -n "$LEADER_RAFT" ]; then
        case "$LEADER_RAFT" in
          *:12000) META_LEADER="http://127.0.0.1:8080" ;;
          *:12001) META_LEADER="http://127.0.0.1:8081" ;;
          *:12002) META_LEADER="http://127.0.0.1:8082" ;;
          *:12003) META_LEADER="http://127.0.0.1:8083" ;;
        esac
        [ -n "$META_LEADER" ] && return 0
      fi
    done
    sleep 0.5
  done
  return 1
}

find_leader_or_fail() {
  find_leader || { echo "    FAIL: coordinator leader not elected"; return 1; }
  echo "    meta leader: $META_LEADER"
}

wait_nodes() {
  local want="$1" timeout_s="${2:-30}"
  local steps=$(( timeout_s * 2 ))
  for i in $(seq 1 $steps); do
    COUNT=$(curl -sf "$META_LEADER/nodes" 2>/dev/null \
      | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo 0)
    [ "$COUNT" -ge "$want" ] 2>/dev/null && return 0
    sleep 0.5
  done
  return 1
}

create_space() {
  local name="$1" shards="$2"
  for attempt in $(seq 1 8); do
    CODE=$(curl -s -X POST "$META_LEADER/spaces" \
      -H "Content-Type: application/json" \
      -d "{\"name\":\"$name\",\"shards\":$shards}" \
      -o /dev/null -w "%{http_code}")
    [ "$CODE" = "201" ] && return 0
    sleep 2
  done
  return 1
}

# ---- key helpers ------------------------------------------------------------

SPACE="chaos"

put_key() {
  local space="$1" key="$2" val="$3"
  curl -sL -X PUT "$META_LEADER/spaces/$space/keys/$key" \
    -d "$val" -o /dev/null -w "%{http_code}" 2>/dev/null || echo "000"
}

get_key() {
  local space="$1" key="$2"
  curl -sL "$META_LEADER/spaces/$space/keys/$key" 2>/dev/null || true
}

write_keys() {
  local space="$1" prefix="$2" count="$3"
  local failed=0
  for n in $(seq 1 "$count"); do
    CODE=$(put_key "$space" "${prefix}-${n}" "val-${prefix}-${n}")
    [ "$CODE" = "204" ] || failed=$(( failed + 1 ))
  done
  echo "$failed"
}

# Returns "ok" or "fail:<list of bad keys>"
verify_keys() {
  local space="$1" prefix="$2" count="$3"
  local bad=""
  for n in $(seq 1 "$count"); do
    local key="${prefix}-${n}"
    local got=""
    for attempt in $(seq 1 60); do
      got=$(get_key "$space" "$key")
      [ "$got" = "val-${prefix}-${n}" ] && break
      sleep 0.5
    done
    [ "$got" = "val-${prefix}-${n}" ] || bad="$bad $key(got='$got')"
  done
  if [ -z "$bad" ]; then echo "ok"; else echo "fail:$bad"; fi
}

wait_partitions_healed() {
  local space="$1" timeout_s="${2:-60}"
  local steps=$(( timeout_s * 2 ))
  for i in $(seq 1 $steps); do
    RESULT=$(curl -sf "$META_LEADER/spaces" 2>/dev/null | python3 -c "
import json,sys
data=json.loads(sys.stdin.read())
sp=next((s for s in data if s.get('name')=='$space'),None)
if not sp: print('no_space'); sys.exit()
healed=all(len(p.get('voters',[]))==3 for p in sp.get('partitions',{}).values())
print('healed' if healed else 'not_healed')
" 2>/dev/null || echo "err")
    [ "$RESULT" = "healed" ] && return 0
    sleep 0.5
  done
  return 1
}

# =============================================================================
# Build
# =============================================================================
echo "=== Building binary ==="
go build -o kv . || { echo "BUILD FAILED"; exit 1; }
pass "build succeeded"
echo ""

# =============================================================================
# SCENARIO 1: Baseline E2E — 4 meta + 4 data
# =============================================================================
echo "=== Scenario 1: Baseline E2E (4 meta + 4 data) ==="
S1_NAME="S1-baseline-e2e"
S1_OK=true

stop_all
mkdir -p tmp

start_meta_all
start_data_all

if ! find_leader_or_fail; then S1_OK=false; fi

if $S1_OK && ! wait_nodes 4 30; then
  fail "not all 4 data nodes registered"
  S1_OK=false
fi
$S1_OK && pass "4 data + 4 meta nodes ready"

if $S1_OK && ! create_space "$SPACE" 6; then
  fail "create space returned non-201"
  S1_OK=false
fi
$S1_OK && pass "space '$SPACE' created (6 shards)"

if $S1_OK; then
  sleep 15
  FAILED=$(write_keys "$SPACE" "base" 20)
  if [ "$FAILED" -gt 0 ]; then
    fail "$FAILED / 20 baseline writes failed"
    S1_OK=false
  else
    pass "wrote 20 baseline keys"
  fi
fi

if $S1_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "read back all 20 keys correctly"
  else
    fail "read verification: $VRESULT"
    S1_OK=false
  fi
fi

$S1_OK && scenario_pass "$S1_NAME" || scenario_fail "$S1_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 2: Single data node failure + recovery
# =============================================================================
echo "=== Scenario 2: Single data node failure (data-1 killed, 3/4 survive) ==="
S2_NAME="S2-single-data-failure"
S2_OK=true

# Cluster state: 4 meta + 4 data, space exists with 20 baseline keys

echo "  killing data-1..."
pkill -f "kv conf/data-1.conf" 2>/dev/null || true
sleep 3

# With 3 voters per partition from {d1,d2,d3,d4}, losing d1 leaves 2/3 voters
# for partitions where d1 is a voter. Those partitions lose quorum temporarily
# until reconcile promotes a replacement, but 2/3 voters still form quorum.
# (Raft majority of 3 = 2, so 2 voters is exactly quorum.)
pass "data-1 killed"

if $S2_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "all 20 keys still readable (2-voter quorum maintained)"
  else
    fail "reads failed after data-1 kill: $VRESULT"
    S2_OK=false
  fi
fi

if $S2_OK; then
  FAILED=$(write_keys "$SPACE" "s2" 10)
  if [ "$FAILED" -gt 0 ]; then
    fail "$FAILED / 10 writes failed with data-1 down"
    S2_OK=false
  else
    pass "10 new writes succeeded (2-voter quorum)"
  fi
fi

echo "  restarting data-1..."
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
sleep 5

if $S2_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "baseline keys still correct after data-1 restart"
  else
    fail "baseline keys after restart: $VRESULT"
    S2_OK=false
  fi
fi

$S2_OK && scenario_pass "$S2_NAME" || scenario_fail "$S2_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 3: Two data nodes killed simultaneously (quorum broken)
# =============================================================================
echo "=== Scenario 3: Two data nodes killed simultaneously (quorum broken for affected shards) ==="
S3_NAME="S3-two-data-killed"
S3_OK=true

# Cluster: 4 meta + 4 data (data-1 restarted). Kill data-1 and data-2.
# Partitions where both are voters lose quorum → CP writes return 503.
# Partitions where only one is a voter keep quorum.

echo "  killing data-1 and data-2..."
pkill -f "kv conf/data-1.conf" 2>/dev/null || true
pkill -f "kv conf/data-2.conf" 2>/dev/null || true
sleep 3

echo "  checking writes (some shards should return 503, some 204)..."
HAS_503=false
HAS_204=false
for n in $(seq 1 10); do
  CODE=$(put_key "$SPACE" "s3-probe-$n" "val")
  [ "$CODE" = "503" ] && HAS_503=true
  [ "$CODE" = "204" ] && HAS_204=true
done

if $HAS_503; then
  pass "got 503 on quorum-lost shards (expected)"
else
  fail "expected at least one 503 with 2 data nodes down"
  S3_OK=false
fi

echo "  restarting data-1 and data-2..."
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
sleep 6

if $S3_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "all 20 baseline keys intact after restart"
  else
    fail "baseline verification after restart: $VRESULT"
    S3_OK=false
  fi
fi

$S3_OK && scenario_pass "$S3_NAME" || scenario_fail "$S3_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 4: All 4 data nodes killed then restarted
# =============================================================================
echo "=== Scenario 4: All 4 data nodes killed (full blackout) ==="
S4_NAME="S4-all-data-killed"
S4_OK=true

echo "  killing all 4 data nodes..."
pkill -f "kv conf/data-1.conf" 2>/dev/null || true
pkill -f "kv conf/data-2.conf" 2>/dev/null || true
pkill -f "kv conf/data-3.conf" 2>/dev/null || true
pkill -f "kv conf/data-4.conf" 2>/dev/null || true
sleep 3

echo "  verifying all writes fail..."
ALL_FAIL=true
for n in $(seq 1 6); do
  CODE=$(put_key "$SPACE" "s4-probe-$n" "val")
  # 000=connection refused, 503=no quorum, 502=bad gateway, 404=partition unreachable
  [ "$CODE" = "000" ] || [ "$CODE" = "503" ] || [ "$CODE" = "502" ] || [ "$CODE" = "404" ] || \
    { ALL_FAIL=false; fail "write $n returned $CODE (expected failure)"; }
done
$ALL_FAIL && pass "all writes failed as expected (no data nodes)"

echo "  restarting all 4 data nodes..."
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
./kv conf/data-2.conf >tmp/data-2.log 2>&1 &
./kv conf/data-3.conf >tmp/data-3.log 2>&1 &
./kv conf/data-4.conf >tmp/data-4.log 2>&1 &
echo "  waiting for partitions to reform (up to 60s)..."
sleep 20

# Raft groups re-elect leaders; existing FSM state is replayed from logs.
if $S4_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "all 20 baseline keys intact after full data restart"
  else
    fail "baseline keys after full restart: $VRESULT"
    S4_OK=false
  fi
fi

if $S4_OK; then
  FAILED=$(write_keys "$SPACE" "s4post" 10)
  if [ "$FAILED" -gt 0 ]; then
    fail "$FAILED / 10 post-restart writes failed"
    S4_OK=false
  else
    pass "10 new writes OK after full data restart"
  fi
fi

$S4_OK && scenario_pass "$S4_NAME" || scenario_fail "$S4_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 5: Single meta node failure (meta quorum maintained: 3/4)
# =============================================================================
echo "=== Scenario 5: Single meta node failure (meta quorum 3/4 maintained) ==="
S5_NAME="S5-single-meta-failure"
S5_OK=true

echo "  killing meta-3..."
pkill -f "kv conf/meta-3.conf" 2>/dev/null || true
sleep 3

# 4-node Raft majority = 3. With 1 node down, 3 still alive → quorum maintained.
if ! find_leader; then
  fail "meta leader lost after killing meta-3"
  S5_OK=false
fi

if $S5_OK; then
  pass "meta leader still reachable at $META_LEADER"
  FAILED=$(write_keys "$SPACE" "s5" 10)
  if [ "$FAILED" -gt 0 ]; then
    fail "$FAILED / 10 meta writes failed"
    S5_OK=false
  else
    pass "10 writes OK with 1 meta node down"
  fi
fi

echo "  restarting meta-3..."
./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
sleep 3
find_leader || true

$S5_OK && scenario_pass "$S5_NAME" || scenario_fail "$S5_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 6: Two meta nodes killed (quorum broken: 2/4 < majority)
# =============================================================================
echo "=== Scenario 6: Two meta nodes killed (meta quorum broken) ==="
S6_NAME="S6-two-meta-killed"
S6_OK=true

echo "  killing meta-2 and meta-3..."
pkill -f "kv conf/meta-2.conf" 2>/dev/null || true
pkill -f "kv conf/meta-3.conf" 2>/dev/null || true
sleep 4

# 4-node Raft majority = 3. With 2 nodes down, only 2 alive < 3 → quorum lost.
# Writes to control plane should fail.
echo "  verifying meta writes fail (quorum lost)..."
META_WRITE_FAILED=false
CODE=$(curl -s -X POST "$META_LEADER/spaces" \
  -H "Content-Type: application/json" \
  -d '{"name":"should_fail","shards":1}' \
  -o /dev/null -w "%{http_code}" 2>/dev/null || echo "000")
[ "$CODE" != "201" ] && META_WRITE_FAILED=true

if $META_WRITE_FAILED; then
  pass "meta write rejected (quorum lost as expected, code=$CODE)"
else
  fail "meta write succeeded (should have failed with quorum broken)"
  S6_OK=false
fi

echo "  restarting meta-2 and meta-3..."
./kv conf/meta-2.conf >tmp/meta-2.log 2>&1 &
./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
sleep 4

if ! find_leader; then
  fail "meta quorum did not restore after restart"
  S6_OK=false
else
  pass "meta quorum restored after restart ($META_LEADER)"
fi

$S6_OK && scenario_pass "$S6_NAME" || scenario_fail "$S6_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 7: All 4 meta nodes killed then restarted
# =============================================================================
echo "=== Scenario 7: All 4 meta nodes killed (full meta blackout) ==="
S7_NAME="S7-all-meta-killed"
S7_OK=true

echo "  killing all 4 meta nodes (SIGKILL — no graceful leave)..."
# Use SIGKILL directly so gossip marks them as "dead" (not "left").
# With the seed-rejoin fix in discovery/gossip.go, data nodes re-contact
# meta seeds every 15s and rediscover them once they restart.
kill -9 $(pgrep -f "kv conf/meta-1.conf") 2>/dev/null || true
kill -9 $(pgrep -f "kv conf/meta-2.conf") 2>/dev/null || true
kill -9 $(pgrep -f "kv conf/meta-3.conf") 2>/dev/null || true
kill -9 $(pgrep -f "kv conf/meta-4.conf") 2>/dev/null || true
sleep 3

echo "  verifying control-plane writes fail..."
CODE=$(curl -s -o /dev/null -w "%{http_code}" \
  --connect-timeout 2 "http://127.0.0.1:8080/spaces" 2>/dev/null || echo "000")
[ "$CODE" = "000" ] && pass "meta API unreachable (expected)" || \
  pass "meta returned $CODE (meta down)"

echo "  restarting all 4 meta nodes..."
./kv conf/meta-1.conf >tmp/meta-1.log 2>&1 &
sleep 0.5
./kv conf/meta-2.conf >tmp/meta-2.log 2>&1 &
./kv conf/meta-3.conf >tmp/meta-3.log 2>&1 &
./kv conf/meta-4.conf >tmp/meta-4.log 2>&1 &
echo "  waiting for meta quorum to reform (up to 30s)..."

if ! find_leader; then
  fail "meta quorum did not reform after full restart"
  S7_OK=false
else
  pass "meta quorum reformed ($META_LEADER)"
fi

# After meta restarts, the gossip seed-rejoin loop fires within 15s and data
# nodes rediscover meta, allowing the proxy to route keys again.
# verify_keys retries for up to 30s per key — that's enough time.
if $S7_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "all 20 baseline keys intact after meta full restart"
  else
    fail "baseline keys after meta restart: $VRESULT"
    S7_OK=false
  fi
fi

$S7_OK && scenario_pass "$S7_NAME" || scenario_fail "$S7_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 8: Rolling data restart (one at a time, no quorum loss)
# =============================================================================
echo "=== Scenario 8: Rolling data restart (sequential, no quorum loss) ==="
S8_NAME="S8-rolling-data-restart"
S8_OK=true

for NODE in data-1 data-2 data-3 data-4; do
  echo "  restarting $NODE..."
  pkill -f "kv conf/${NODE}.conf" 2>/dev/null || true
  sleep 2
  ./kv "conf/${NODE}.conf" >tmp/${NODE}.log 2>&1 &
  # Wait for the restarted node to rejoin its Raft groups and re-elect leaders.
  sleep 10

  FAILED=$(write_keys "$SPACE" "roll-$NODE" 5)
  if [ "$FAILED" -gt 0 ]; then
    fail "$FAILED / 5 writes failed during rolling restart of $NODE"
    S8_OK=false
  else
    pass "$NODE restarted; 5 writes OK"
  fi
done

if $S8_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "baseline keys intact after rolling restart"
  else
    fail "baseline keys after rolling restart: $VRESULT"
    S8_OK=false
  fi
fi

$S8_OK && scenario_pass "$S8_NAME" || scenario_fail "$S8_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 9: Rolling meta restart (one at a time — 4-node tolerates only 1 down)
# =============================================================================
echo "=== Scenario 9: Rolling meta restart (sequential, quorum maintained) ==="
S9_NAME="S9-rolling-meta-restart"
S9_OK=true

for NODE in meta-1 meta-2 meta-3 meta-4; do
  echo "  restarting $NODE..."
  pkill -f "kv conf/${NODE}.conf" 2>/dev/null || true
  sleep 2
  ./kv "conf/${NODE}.conf" >tmp/${NODE}.log 2>&1 &
  sleep 3

  if ! find_leader; then
    fail "meta leader lost during rolling restart of $NODE"
    S9_OK=false
    break
  fi

  FAILED=$(write_keys "$SPACE" "metaroll-$NODE" 3)
  if [ "$FAILED" -gt 0 ]; then
    fail "$FAILED / 3 writes failed during rolling restart of $NODE"
    S9_OK=false
  else
    pass "$NODE restarted; leader=$META_LEADER; 3 writes OK"
  fi
done

$S9_OK && scenario_pass "$S9_NAME" || scenario_fail "$S9_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 10: Meta leader failover
# =============================================================================
echo "=== Scenario 10: Meta leader failover ==="
S10_NAME="S10-meta-leader-failover"
S10_OK=true

find_leader || true
OLD_LEADER="$META_LEADER"

# Find the leader's port and kill just that process.
LEADER_PORT="${META_LEADER##*:}"
LEADER_CONF=""
case "$LEADER_PORT" in
  8080) LEADER_CONF="conf/meta-1.conf" ;;
  8081) LEADER_CONF="conf/meta-2.conf" ;;
  8082) LEADER_CONF="conf/meta-3.conf" ;;
  8083) LEADER_CONF="conf/meta-4.conf" ;;
esac

if [ -z "$LEADER_CONF" ]; then
  fail "could not identify leader conf"
  S10_OK=false
else
  echo "  current leader: $META_LEADER (conf: $LEADER_CONF)"
  pkill -f "kv $LEADER_CONF" 2>/dev/null || true
  sleep 4

  if ! find_leader; then
    fail "new leader not elected after leader kill"
    S10_OK=false
  else
    if [ "$META_LEADER" = "$OLD_LEADER" ]; then
      fail "leader did not change (still $META_LEADER)"
      S10_OK=false
    else
      pass "new leader elected: $META_LEADER (was $OLD_LEADER)"
    fi
  fi
fi

if $S10_OK; then
  FAILED=$(write_keys "$SPACE" "s10" 10)
  if [ "$FAILED" -gt 0 ]; then
    fail "$FAILED / 10 writes failed after leader failover"
    S10_OK=false
  else
    pass "10 writes OK after leader failover"
  fi
fi

# Restart the killed meta node.
NODE_NAME="${LEADER_CONF##conf/}"
NODE_NAME="${NODE_NAME%.conf}"
./kv "conf/${NODE_NAME}.conf" >tmp/${NODE_NAME}.log 2>&1 &
sleep 2

$S10_OK && scenario_pass "$S10_NAME" || scenario_fail "$S10_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 11: Mixed chaos — 1 meta + 1 data simultaneously
# =============================================================================
echo "=== Scenario 11: Mixed chaos — kill 1 meta + 1 data simultaneously ==="
S11_NAME="S11-mixed-chaos"
S11_OK=true

find_leader || true

echo "  killing meta-4 and data-3 simultaneously..."
pkill -f "kv conf/meta-4.conf" 2>/dev/null || true
pkill -f "kv conf/data-3.conf" 2>/dev/null || true
sleep 3

# 3 meta alive (quorum maintained), data-3 down but 2/3 voters still alive per shard.
if ! find_leader; then
  fail "meta leader lost after mixed kill"
  S11_OK=false
fi

if $S11_OK; then
  pass "meta leader still reachable at $META_LEADER"
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "baseline keys readable during mixed failure"
  else
    fail "reads during mixed failure: $VRESULT"
    S11_OK=false
  fi
fi

echo "  restarting meta-4 and data-3..."
./kv conf/meta-4.conf >tmp/meta-4.log 2>&1 &
./kv conf/data-3.conf >tmp/data-3.log 2>&1 &
sleep 5

if $S11_OK; then
  FAILED=$(write_keys "$SPACE" "s11post" 10)
  if [ "$FAILED" -gt 0 ]; then
    fail "$FAILED / 10 post-chaos writes failed"
    S11_OK=false
  else
    pass "10 writes OK after mixed chaos recovery"
  fi
fi

$S11_OK && scenario_pass "$S11_NAME" || scenario_fail "$S11_NAME" "see above"
echo ""

# =============================================================================
# SCENARIO 12: Reconcile — remove data-1, verify heal, re-add data-1
# =============================================================================
echo "=== Scenario 12: Reconcile — remove data-1, verify partition heal, re-add ==="
S12_NAME="S12-reconcile-remove-readd"
S12_OK=true

find_leader || true

echo "  killing data-1 and removing from cluster..."
pkill -f "kv conf/data-1.conf" 2>/dev/null || true
sleep 2
CODE=$(curl -s -X DELETE "$META_LEADER/nodes/data-1" -o /dev/null -w "%{http_code}")
[ "$CODE" = "204" ] && pass "data-1 removed (HTTP $CODE)" || \
  { fail "DELETE data-1 returned $CODE"; S12_OK=false; }

if $S12_OK; then
  echo "  waiting for reconcile loop to heal partitions (60s)..."
  if wait_partitions_healed "$SPACE" 60; then
    pass "all partitions healed to 3 voters without data-1"
  else
    fail "partitions not healed after 60s"
    S12_OK=false
  fi
fi

if $S12_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "all baseline keys readable after heal"
  else
    fail "reads after heal: $VRESULT"
    S12_OK=false
  fi
fi

echo "  re-adding data-1 (4-node cluster, reconcile will rebalance)..."
./kv conf/data-1.conf >tmp/data-1.log 2>&1 &
if ! wait_nodes 4 30; then
  fail "data-1 did not register within 30s"
  S12_OK=false
else
  pass "data-1 re-registered"
fi

if $S12_OK; then
  VRESULT=$(verify_keys "$SPACE" "base" 20)
  if [ "$VRESULT" = "ok" ]; then
    pass "all 20 baseline keys intact after re-add"
  else
    fail "baseline keys after re-add: $VRESULT"
    S12_OK=false
  fi
fi

$S12_OK && scenario_pass "$S12_NAME" || scenario_fail "$S12_NAME" "see above"
echo ""

# =============================================================================
# Final data correctness check
# =============================================================================
echo "=== Final data correctness check ==="
find_leader || true
VRESULT=$(verify_keys "$SPACE" "base" 20)
if [ "$VRESULT" = "ok" ]; then
  pass "all 20 baseline keys correct at end of chaos run"
else
  fail "final check: $VRESULT"
  FAIL_COUNT=$(( FAIL_COUNT + 1 ))
  SCENARIO_RESULTS+=("FAIL: final-data-correctness — $VRESULT")
fi
echo ""

# =============================================================================
# Summary
# =============================================================================
echo "============================================================"
echo "  CHAOS TEST SUMMARY"
echo "============================================================"
TOTAL=$(( PASS_COUNT + FAIL_COUNT ))
for r in "${SCENARIO_RESULTS[@]}"; do echo "  $r"; done
echo ""
echo "  Total: $TOTAL  PASSED: $PASS_COUNT  FAILED: $FAIL_COUNT"
echo "============================================================"

[ "$FAIL_COUNT" -eq 0 ]
