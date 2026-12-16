# strata — distributed key-value store

A minimal distributed KV store built on top of **strata**: a Go library for sharded, Raft-backed storage. This example shows the complete lifecycle of a strata cluster — cluster formation, reads and writes, node removal, automatic repartitioning, and chaos recovery.

---

## Table of contents

1. [What strata is](#what-strata-is)
2. [System architecture](#system-architecture)
3. [Control plane — meta nodes](#control-plane--meta-nodes)
4. [Data plane — data nodes](#data-plane--data-nodes)
5. [Gossip layer](#gossip-layer)
6. [Placement — rendezvous hashing](#placement--rendezvous-hashing)
7. [Write flow (CP)](#write-flow-cp)
8. [Read flow (AP)](#read-flow-ap)
9. [Bootstrap flow](#bootstrap-flow)
10. [Reconcile loop](#reconcile-loop)
11. [Node removal](#node-removal)
12. [New node join and repartitioning](#new-node-join-and-repartitioning)
13. [Fault tolerance guarantees](#fault-tolerance-guarantees)
14. [Sizing guide](#sizing-guide)
15. [Running locally](#running-locally)
16. [HTTP API](#http-api)
17. [Port map](#port-map)
18. [Chaos test results](#chaos-test-results)
19. [Implementing your own FSM](#implementing-your-own-fsm)

---

## What strata is

Strata is a Go library that handles the infrastructure layer of a sharded, replicated storage system. It gives you:

- **Cluster membership** via gossip (hashicorp/memberlist)
- **A coordinator Raft group** that owns placement metadata — which shards live on which nodes
- **Per-partition Raft groups** on data nodes — one independent Raft quorum per shard
- **Automatic placement** using rendezvous hashing, so placement is deterministic and needs no central coordinator state to recompute
- **A reconcile loop** that continuously monitors replication health and self-heals under-replicated partitions
- **Node lifecycle APIs** — add, remove, and replace nodes without downtime

You bring your own FSM. Strata boots your state machine on each partition, routes writes through Raft, and handles the entire cluster topology. This example uses a simple `map[string]string` as the FSM.

---

## System architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│  CLIENT                                                               │
│    PUT /spaces/store/keys/foo  →  "bar"                              │
└───────────────────────┬──────────────────────────────────────────────┘
                        │ HTTP (follows 307 redirects automatically)
                        ▼
┌──────────────────────────────────────────────────────────────────────┐
│  CONTROL PLANE  (meta-1 … meta-4)                                    │
│                                                                       │
│  One Raft group across all meta nodes.                                │
│  FSM stores: spaces, shards, partition→voter mapping, leader cache.  │
│                                                                       │
│  On request:                                                          │
│    1. hash key → shard index                                          │
│    2. look up partition voters in FSM                                 │
│    3. find partition leader's HTTP address via gossip                 │
│    4. 307 redirect to data node                                       │
└───────────────────────┬──────────────────────────────────────────────┘
                        │ HTTP 307 redirect
                        ▼
┌──────────────────────────────────────────────────────────────────────┐
│  DATA PLANE  (data-1 … data-N)                                       │
│                                                                       │
│  One Raft group per partition (shard × space).                       │
│  Each partition is independently replicated across 3 data nodes.     │
│                                                                       │
│  On write: Apply(cmd) through Raft → FSM                             │
│  On read:  return directly from local FSM (no quorum)                │
│  If not leader: 307 redirect to actual Raft leader                   │
└──────────────────────────────────────────────────────────────────────┘
```

Both planes share a **gossip mesh** for membership and service discovery. Neither plane depends on the other for liveness — data nodes can serve reads even when meta nodes are down (but new routing through meta is unavailable).

---

## Control plane — meta nodes

Meta nodes run a single Raft group that owns all cluster metadata. The FSM stores:

```
Spaces:
  store → { shards: 6 }
  
Partitions (globalID = spaceOffset + shardIndex):
  partition 1 → { space: store, shard: 1, voters: [data-1, data-2, data-3],
                  bootstrapped: true, leader_id: data-2 }
  partition 2 → { ... }
  ...

Peers:
  data-1 → { raft_addr: 127.0.0.1:9000, ctrl_addr: 127.0.0.1:9300,
             http_addr: 127.0.0.1:9080 }
  ...
```

The FSM is append-only via Raft log entries — all mutations go through the leader. Reads are served by any node (from local FSM snapshot), which means meta reads are AP but meta writes are CP.

**Meta quorum:** with N meta nodes, writes need ⌊N/2⌋ + 1 votes.

| Meta nodes | Write quorum | Tolerated failures |
|---|---|---|
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

> 4 meta nodes tolerate only 1 failure — same as 3. Use 5 if you need to tolerate 2 simultaneous meta failures.

---

## Data plane — data nodes

Data nodes run one independent Raft group per partition. With 6 shards in a space and replicas=3:

```
data-1  →  partition 1 (leader), partition 2 (follower), partition 4 (leader), ...
data-2  →  partition 1 (follower), partition 3 (leader), ...
data-3  →  partition 2 (leader), ...
```

**Per-partition Raft port:** `base_port + globalPartitionID`
- data-1 base = 9000, so partition 0 → 9000, partition 1 → 9001, etc.
- Base ports are spaced 100 apart across data nodes to avoid conflicts when multiple partitions land on the same host.

**Partition Raft is independent.** Partition 1 on data-1 and partition 2 on data-1 each have their own Raft log, their own leader election, and their own commit index. A leader election in partition 1 has zero effect on partition 2.

**Data quorum** (same math as meta):
| Replicas | Write quorum | Tolerated data-node failures |
|---|---|---|
| 3 | 2 | 1 |

---

## Gossip layer

All nodes — meta and data — form a single shared gossip mesh using hashicorp/memberlist. Each node advertises:

- `role`: `meta` or `data`
- `raft_port`: the base port used to compute partition Raft addresses
- `ctrl_port`: gRPC port for internal RPCs (Bootstrap, AddVoter, RemoveVoter)
- `http_addr`: HTTP address for client-facing requests

The gossip layer is used for:
1. **Service discovery** — meta nodes look up data nodes' HTTP addresses when routing requests
2. **Liveness detection** — the coordinator only routes to nodes visible in the gossip members list; dead nodes are bypassed automatically
3. **Peer info** — when a new partition is bootstrapped, the coordinator reads Raft and ctrl addresses from gossip

**Seed re-join:** the gossip layer runs a background goroutine that calls `memberlist.Join(seeds)` every 15 seconds. This heals split-brain scenarios — if all meta nodes crash and restart at the same addresses, data nodes rediscover them on the next seed-join cycle (within ~15s) without any manual intervention. Without this, hashicorp/memberlist v0.7 would never reconnect to nodes it had already marked as dead.

**Seed configuration:** each node lists all meta gossip addresses as seeds. Using multiple seeds ensures a node can find the mesh even if one seed is temporarily down.

```
cluster.seed_dns = 127.0.0.1:7946,127.0.0.1:7947,127.0.0.1:7948
```

---

## Placement — rendezvous hashing

Strata uses **Highest Random Weight (HRW / rendezvous) hashing** to assign partitions to data nodes. For a given (space, shard, node) triple, the score is:

```
score(space, shardIndex, nodeID) = fnv32a(spaceName + shardIndex[2 bytes big-endian] + nodeID)
```

The top-N nodes by score for each shard become that shard's voters. `N = min(replicasPerShard, len(allNodes))`.

**Why rendezvous hashing:**
- **Deterministic** — given the same set of nodes, every meta node independently computes the same placement. No central state needed to decide where a shard goes.
- **Minimal disruption on change** — when a node is added or removed, only the shards where that node was in the top-N are affected. All other shards stay put.
- **No separate placement service** — the reconcile loop just computes `desired = TopNPeers(allNodes)` and diffs against `actual = part.Voters`. The placement algorithm *is* the reconciliation strategy.

Shard indices are **1-based** (1 through N). The globalPartitionID is assigned sequentially as spaces are created.

---

## Write flow (CP)

```
1. Client:   PUT /spaces/store/keys/foo  →  "bar"
                │
2. Meta:     shardIndex = fnv32a("foo") % numShards + 1
             part = FSM.GetPartition(space, shardIndex)
             leaderHTTP = gossip.Members()[part.LeaderID].HTTPAddr
                │ 307 → http://data-2:9081/partitions/3/keys/foo
                │
3. Data:     st = StrataManager.Store(globalID=3)
             st.IsLeader()? Yes
             cmd = gob({Op:"set", Key:"foo", Value:"bar"})
             st.Apply(cmd)   ← blocked until Raft majority commits
                │
4. FSM:      kvmap["foo"] = "bar"
             return 204 No Content
```

If the data node at step 3 is not the leader:
```
3b. Data:    st.IsLeader()? No
             leaderRaftAddr = st.LeaderAddr()   → 127.0.0.1:9100
             match against gossip members by RaftAddr base port
             307 → http://data-1:9080/partitions/3/keys/foo
             (client follows, retries at step 3 on the actual leader)
```

The redirect chain is at most **two hops**: meta → first data node → actual leader. curl's `-L` follows both automatically.

**Linearisability guarantee:** a `PUT` only returns `204` after the entry is committed on a majority of that partition's voters. If quorum is lost (e.g., 2 of 3 voters dead), the write returns `503 Service Unavailable`. No data is silently lost.

---

## Read flow (AP)

```
1. Client:   GET /spaces/store/keys/foo
                │
2. Meta:     same shard lookup as writes
             307 → http://data-2:9081/partitions/3/keys/foo
                │
3. Data:     st = StrataManager.Store(globalID=3)
             return st.FSM.Get("foo")   ← directly from in-memory map
             200 OK  "bar"
```

Reads are served **directly from the local FSM** of whichever data node meta redirects to. There is no quorum read. This means:

- Reads are available as long as one voter is reachable, even with quorum lost.
- A follower slightly behind in log replication may return a stale value for a brief window (typically < 100ms on a local network).
- After a leader change, the new leader's FSM may lag by a few log entries until it applies them.
- A follower cut off from its leader can stay stale much longer. Set `data.max_stale_read` to make it return `503` instead.

This is an intentional **AP trade-off** for the read path. Writes remain strictly CP.

---

## Bootstrap flow

When a space is created, shards are assigned to data nodes via rendezvous hashing, but the actual per-partition Raft groups haven't started yet. The coordinator fans out **Bootstrap RPCs** to tell each data node to start its partitions:

```
Coordinator (after create_space):
  for each partition:
    voters = TopNPeers(space, shard, allNodes, 3)
    write partition to FSM (voters, bootstrapped=false)

Bootstrap watcher (runs every 2s on coordinator leader):
  for each partition where bootstrapped=false:
    pick any voter → send Bootstrap(globalID, voters) gRPC
    if voter responds alreadyBootstrapped=true or bootstrapped=true:
      update FSM: bootstrapped=true
```

On the data node, `Bootstrap(globalID, voters)` starts a new Raft group at `base_port + globalID`, opens a BoltDB log at `data.dir/partitions/globalID`, and adds the other voters via `raft.AddVoter`. The partition Raft then elects a leader independently.

**Idempotent:** re-sending Bootstrap to an already-bootstrapped partition is safe — the data node returns `alreadyBootstrapped=true` and the coordinator marks the FSM entry as bootstrapped without touching the running Raft group.

---

## Reconcile loop

A stateless ticker runs every 5 seconds on the coordinator leader. For every partition in every space:

```
desired = TopNPeers(space, shard, allNodes, min(3, len(allNodes)))
actual  = part.Voters

toAdd    = desired - actual   // nodes that should be voters but aren't
toRemove = actual - desired   // nodes that are voters but shouldn't be
```

**Add flow** (run first):
1. For each node in `toAdd`: compute its partition-specific Raft address (`base + globalID`), write it into the FSM via `AddPartitionVoter`, re-read the partition, send Bootstrap RPC to the new node, then call `AddVoter` on the partition leader to admit it into the Raft quorum.
2. Wait for `bootstrapped=true` (confirmed by the bootstrap watcher) before proceeding.

**Remove flow** (run after add, only once bootstrapped):
1. For each node in `toRemove`: call `RemoveVoter` gRPC on the partition leader. The leader removes it from the Raft configuration. Update the FSM.

**Why add before remove:** removing first would drop quorum temporarily. Adding first keeps the Raft group at full (or over) replication throughout the transition.

**Why stateless:** the reconcile loop doesn't track what it previously did. It recomputes `desired` from scratch on every tick. This means it naturally handles all cases — a node that crashed, a new node that joined, or any combination — without needing to know the history.

---

## Node removal

### Remove a data node

```bash
# Node can be running or already dead
curl -X DELETE http://localhost:8080/nodes/data-3
# → 204 No Content
```

What happens internally:
1. For every partition where `data-3` is a voter, the coordinator sends `RemoveVoter` gRPC to the partition's current Raft leader.
2. The coordinator FSM clears `data-3` from every partition's voter list, invalidates any cached `LeaderID` that pointed to `data-3`, and sets `Bootstrapped=false` on affected partitions.
3. The bootstrap watcher re-sends Bootstrap RPCs to remaining voters. They reply `alreadyBootstrapped=true` (BoltDB log intact), and the coordinator marks them bootstrapped again.
4. The reconcile loop detects voter counts < 3 and immediately starts the add flow to find a replacement via rendezvous hash.

After removal, the surviving 2-voter partitions continue to serve reads and writes (2/3 quorum is maintained).

### Remove a coordinator (meta) node

Meta nodes must be **shut down before removal**. The coordinator checks gossip liveness and rejects the call if the node is still alive.

```bash
# 1. Stop the node
kill $(pgrep -f 'kv conf/meta-2.conf')

# 2. Wait for gossip to drop it (~5–15s)

# 3. Remove from meta Raft quorum (nodeID = raft address)
curl -X DELETE http://localhost:8080/nodes/127.0.0.1:12001
# → 204 No Content
```

The liveness check is reliable because `RemoveNode` only runs on the coordinator leader, and the leader's gossip instance is in the same process — if it's up, its member list is current.

---

## New node join and repartitioning

When a new data node starts, it registers with the coordinator via gossip. The reconcile loop picks it up on the next tick:

```
Before:  3 nodes  → 6 partitions, each with voters {d1, d2, d3}
After:   4 nodes  → reconcile computes TopNPeers with {d1, d2, d3, d4}
                     For shards where d4 scores in the top-3:
                       toAdd = {d4}
                       toRemove = {dX}  (the node d4 displaces)
```

The reconcile loop adds `d4` first (bringing the partition to 4 voters briefly), waits for bootstrap, then removes the displaced node (back to 3 voters). Data is never below quorum during this transition.

**Rendezvous hash distributes naturally.** With 4 nodes and 6 shards (replicas=3), each shard's top-3 is recomputed. Some shards will keep their existing 3 nodes; others will swap in `d4`. The distribution depends on the hash scores, not round-robin assignment.

**No operator involvement.** The entire sequence — detect new node → recompute placement → add voter → bootstrap → remove old voter — runs automatically inside the reconcile loop.

---

## Fault tolerance guarantees

| Failure | Meta plane | Data plane | Recovery |
|---|---|---|---|
| 1 meta node down | Quorum maintained (3/4) | No impact | Automatic on restart |
| 2 meta nodes down | Quorum lost — no meta writes | Existing data readable | Automatic on restart |
| All meta nodes down (crash) | Unavailable | Data nodes serve existing reads | Auto after restart via seed rejoin (~15s) |
| 1 data node down | No impact | 2/3 quorum — reads and writes OK | Reconcile adds replacement if node is deleted |
| 2 data nodes down | No impact | Quorum lost — 503 on writes, reads from survivor | Automatic on restart |
| All data nodes down | No impact | Unavailable | Automatic on restart — Raft replays BoltDB logs |
| Meta leader crashes | New leader elected in ~3s | No impact | Automatic |
| Data partition leader crashes | No impact | New leader elected in ~1s | Automatic |

**Key property:** meta failures never affect data durability. The Raft log on each data node is fully self-contained on disk. Even if all meta nodes are wiped, data nodes restart and recover all their FSM state from BoltDB without any coordinator involvement.

---

## Sizing guide

### Partition count

Each partition is an independent Raft group. Each Raft group needs a background goroutine, a BoltDB file handle, and periodic heartbeats. On a modern server:

- **Recommended:** ≤ 200 partitions per data node
- **Supported with benchmarking:** up to ~500 partitions per node (CPU and file descriptor bound)

For a cluster with P partitions total and N data nodes, each node hosts approximately `P * replicasPerShard / N` partitions (since each partition is replicated to 3 nodes).

> Example: 1000-shard space, 3 replicas, 15 data nodes → each node holds ~200 partition Raft groups.

### Shard count per space

- Shard count determines the maximum parallelism for a space. More shards → more independent Raft groups → more throughput.
- Shard count is **fixed at creation** — there is no shard splitting.
- A good default for a medium-traffic space is 3–12 shards. Only go higher if you've measured the throughput limit on 12 shards.

### Replication factor

Currently fixed at 3 replicas. This tolerates 1 simultaneous data node failure per partition while maintaining write availability.

---

## Running locally

Build:

```bash
go build -o kv .
```

Start 4 meta nodes, then 4 data nodes:

```bash
./kv conf/meta-1.conf   # start first — bootstraps the meta Raft
./kv conf/meta-2.conf
./kv conf/meta-3.conf
./kv conf/meta-4.conf

./kv conf/data-1.conf
./kv conf/data-2.conf
./kv conf/data-3.conf
./kv conf/data-4.conf
```

Wait ~5s for leader election, then:

```bash
# Create a space
curl -X POST http://localhost:8080/spaces \
  -H 'Content-Type: application/json' \
  -d '{"name":"store","shards":6}'

# Wait ~10s for partition bootstrap
curl -L -X PUT http://localhost:8080/spaces/store/keys/hello -d "world"
curl -L http://localhost:8080/spaces/store/keys/hello
# → world
```

---

## HTTP API

| Method | Path | Node | Description |
|---|---|---|---|
| `GET` | `/status` | any | Coordinator: Raft state + leader. Worker: member count. |
| `GET` | `/nodes` | coordinator | List registered data nodes |
| `GET` | `/spaces` | coordinator | List spaces with full partition state |
| `POST` | `/spaces` | coordinator | Create space: `{"name":"…","shards":N}` |
| `GET` | `/spaces/{space}/keys/{key}` | coordinator | Route to data node (307) |
| `PUT` | `/spaces/{space}/keys/{key}` | coordinator | Route to data node (307), body = value |
| `GET` | `/partitions/{id}/keys/{key}` | worker | Read from local FSM |
| `PUT` | `/partitions/{id}/keys/{key}` | worker | Write via Raft (or 307 to actual leader) |
| `DELETE` | `/nodes/{nodeID}` | coordinator | Remove node. Data: `nodeID=data-1`. Meta: `nodeID=host:raftPort`. |

All coordinator key routes issue a `307 Temporary Redirect`. Pass `-L` to curl to follow the full chain.

---

## Port map

| Node | Gossip | Raft | gRPC ctrl | HTTP |
|---|---|---|---|---|
| meta-1 | 7946 | 12000 | — | 8080 |
| meta-2 | 7947 | 12001 | — | 8081 |
| meta-3 | 7948 | 12002 | — | 8082 |
| meta-4 | 7949 | 12003 | — | 8083 |
| data-1 | 7956 | base 9000 | 9300 | 9080 |
| data-2 | 7957 | base 9100 | 9400 | 9081 |
| data-3 | 7958 | base 9200 | 9500 | 9083 |
| data-4 | 7959 | base 9600 | 9700 | 9084 |

Each partition on a data node binds `base + globalPartitionID` for its Raft port. For data-1 with base 9000: partition 0 → 9000, partition 1 → 9001, … partition 5 → 9005.

---

## Chaos test results

Tested against a 4 meta + 4 data cluster with one `chaos` space of 6 shards and 20 baseline keys written before the run.

```bash
bash test_chaos.sh
```

| Scenario | What breaks | Outcome |
|---|---|---|
| S1 Baseline E2E | — | 20/20 keys ✓ |
| S2 Single data failure | 1 of 4 data nodes killed | Reads + writes continue (2/3 quorum) ✓ |
| S3 Two data killed | 2 of 4 data nodes killed | 503 on quorum-lost shards ✓; full recovery ✓ |
| S4 All 4 data killed | Total data blackout | All errors ✓; 20/20 keys intact after restart ✓ |
| S5 Single meta failure | 1 of 4 meta nodes killed | 3/4 quorum, no service disruption ✓ |
| S6 Two meta killed | Meta quorum broken | Writes rejected 503 ✓; auto-restore ✓ |
| S7 All 4 meta killed | Total meta blackout (SIGKILL) | Reads recover within ~15s after restart ✓ |
| S8 Rolling data restart | Each data node restarted in turn | Zero quorum loss throughout ✓ |
| S9 Rolling meta restart | Each meta node restarted in turn | Zero quorum loss throughout ✓ |
| S10 Meta leader failover | Active meta leader killed | New election, writes resume ✓ |
| S11 Mixed chaos | 1 meta + 1 data killed simultaneously | Degraded gracefully, full recovery ✓ |
| S12 Reconcile remove+rejoin | data-1 removed via API, re-added | Partitions healed, 20/20 keys ✓ |

**12/12 passed.** 300+ key assertions, 0 failures.

---

## Implementing your own FSM

Strata needs three things from you:

**1. An FSM** that implements `raft.FSM`:

```go
type MyFSM struct { /* your state */ }

func (f *MyFSM) Apply(l *raft.Log) interface{} { /* decode + mutate */ }
func (f *MyFSM) Snapshot() (raft.FSMSnapshot, error) { /* snapshot for log compaction */ }
func (f *MyFSM) Restore(rc io.ReadCloser) error { /* restore from snapshot */ }
```

**2. An FSMFactory** that wires a new FSM to each partition when it boots:

```go
type MyFactory struct{}

func (f *MyFactory) New(globalID int16) (raft.FSM, error) {
    return &MyFSM{}, nil
}
```

**3. A Node** wired with your factory:

```go
node, err := strata.NewNode(cfg, &MyFactory{})
if err != nil { ... }
defer node.Close()

// Partitions on this node are now accessible via node.Stores
st, ok := node.Stores.Store(globalPartitionID)
if ok && st.IsLeader() {
    st.Apply(yourCommand)
}
```

The routing layer, gossip membership, Raft bootstrap, reconcile loop, and node removal are all handled by strata. You own the state machine logic only.
