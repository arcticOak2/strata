# strata

strata is a Go library for building sharded, Raft-backed distributed databases. You bring the state machine; strata handles the cluster infrastructure around it — shard placement, partition formation, node discovery, and membership changes.

---

## Table of contents

1. [Architecture](#architecture)
2. [Control plane — coordinator nodes](#control-plane--coordinator-nodes)
3. [Data plane — worker nodes](#data-plane--worker-nodes)
4. [Discovery layer — gossip](#discovery-layer--gossip)
5. [Placement — rendezvous hashing](#placement--rendezvous-hashing)
6. [Write flow (CP)](#write-flow-cp)
7. [Read flow (AP)](#read-flow-ap)
8. [Bootstrap flow](#bootstrap-flow)
9. [Reconcile loop](#reconcile-loop)
10. [Node lifecycle](#node-lifecycle)
11. [Fault tolerance](#fault-tolerance)
12. [Getting started](#getting-started)
13. [Configuration](#configuration)
14. [API reference](#api-reference)
15. [Key types](#key-types)
16. [Node removal](#node-removal)
17. [Sizing](#sizing)
18. [Design decisions](#design-decisions)
19. [Dependencies](#dependencies)

---

## Architecture

A strata cluster has two planes and a shared discovery layer.

```
  CLIENT
    │
    ▼  HTTP (follows 307 redirects)
┌──────────────────────────────────────────────────────────┐
│  CONTROL PLANE  (coordinator nodes, e.g. 3–5)           │
│                                                          │
│  One Raft group across all coordinator nodes.            │
│  FSM stores: spaces, partitions, voter lists,            │
│  leader cache, bootstrapped flags.                       │
│                                                          │
│  Coordinator leader: accepts writes, performs            │
│  routing (key → shard → live voter HTTP addr),           │
│  runs reconcile loop.                                    │
│  Followers: serve reads from local FSM, redirect writes. │
└────────────────────┬─────────────────────────────────────┘
                     │  Bootstrap RPC (gRPC) + routing (HTTP 307)
         ┌───────────┼───────────┐
         ▼           ▼           ▼
  ┌──────────┐ ┌──────────┐ ┌──────────┐
  │ worker-1 │ │ worker-2 │ │ worker-3 │
  │ part 0,3 │ │ part 1,4 │ │ part 2,5 │
  │ part 1,4 │ │ part 2,5 │ │ part 0,3 │
  └──────────┘ └──────────┘ └──────────┘
     DATA PLANE — per-partition Raft groups (3-way replication)

  ◀──────────── Gossip mesh (all nodes) ───────────────▶
```

**Key properties:**

- The coordinator Raft group owns topology metadata only. It never stores application data.
- Each shard is an independent Raft group on the data plane. A leader election in shard 1 has no effect on shard 2.
- The gossip mesh carries service discovery metadata (addresses, roles, liveness) for both planes.
- Writes are linearisable (CP). Reads are served locally without quorum (AP).

---

## Control plane — coordinator nodes

Coordinator nodes run a single Raft group whose FSM stores the full cluster topology:

```
Spaces:
  my-dataset → { shards: 6 }

Partitions (globalID assigned sequentially at space creation):
  partition 1 → { space: my-dataset, shard: 1,
                  voters: [worker-1, worker-2, worker-3],
                  bootstrapped: true,
                  leader_id: worker-2,
                  raft_addrs: { worker-1: host:9001, ... },
                  ctrl_addrs: { worker-1: host:9301, ... } }
  ...

Peers:
  worker-1 → { raft_addr: host:9000, ctrl_addr: host:9300, http_addr: host:9080 }
  ...
```

The coordinator leader is the **only node that writes** to this FSM. Followers serve local reads and redirect write RPCs to the leader.

**Coordinator Raft quorum:**

| Nodes | Write quorum | Tolerated simultaneous failures |
|---|---|---|
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

> 4 coordinator nodes tolerate only 1 failure — same resilience as 3. Use 5 if you need to survive 2 simultaneous coordinator failures.

---

## Data plane — worker nodes

Worker nodes host the actual application data. Each worker runs one independent Raft group per partition (shard) it is assigned to.

**Partition Raft port:** `data.raft_port` (base) + `globalPartitionID`

```
worker-1  base port 9000
  partition 0 → Raft 9000, partition 1 → 9001, partition 5 → 9005, ...

worker-2  base port 9100
  partition 0 → 9100, partition 1 → 9101, ...
```

Each partition has its own:
- BoltDB log store (`data.dir/partitions/<globalID>/`)
- Snapshot store
- Raft transport (TCP listener at `base + globalID`)
- Application FSM (created via your `FSMFactory`)

**Data partition quorum:**

| Replicas | Write quorum | Tolerated data-node failures per shard |
|---|---|---|
| 3 | 2 | 1 |

---

## Discovery layer — gossip

All nodes — coordinator and worker — form a single gossip mesh using `hashicorp/memberlist`. Each node's gossip metadata contains:

| Field | Carried by |
|---|---|
| `role` (`meta`/`data`) | all nodes |
| `raft_port` | workers (base port for partition Raft address derivation) |
| `ctrl_port` | workers (gRPC control endpoint) |
| `http_addr` | all nodes (HTTP port for client-facing requests) |

The gossip layer is used for:
1. **Service discovery** — coordinators look up worker HTTP addresses when routing client requests.
2. **Liveness confirmation** — `RemoveNode` checks gossip liveness before modifying any Raft configuration.
3. **Join detection** — the coordinator's `OnJoin` callback fires when a new worker appears, allowing the reconcile loop to pick it up on the next tick.

**Seed re-join:** strata runs a background goroutine on every node that calls `memberlist.Join(seeds)` every 15 seconds. This heals split-brain after a full coordinator cluster crash — data nodes rediscover restarted coordinators within one tick (~15s) without operator intervention. `hashicorp/memberlist` v0.7 provides no built-in reconnect for nodes it has marked dead; this goroutine is the workaround.

**Seed configuration:** list all coordinator gossip addresses as seeds. Multiple seeds ensure a node finds the mesh even if one is temporarily down.

```
cluster.seed_dns = host-1:7946,host-2:7947,host-3:7948
```

---

## Placement — rendezvous hashing

Strata uses **Highest Random Weight (HRW / rendezvous) hashing** to assign partitions to workers. The score for a `(space, shardIndex, nodeID)` triple is:

```
score = fnv32a(spaceName || shardIndex[2 bytes big-endian] || nodeID)
```

The `replicasPerShard` nodes with the highest scores for a given shard become that shard's initial voters.

Shard indices are **1-based** (1 through `numShards`). `GlobalID` is assigned sequentially and is unique across all spaces.

**Why rendezvous hashing:**

- **Deterministic** — given the same node list, every coordinator independently produces the same placement. No separate placement state needed.
- **Minimal churn on topology change** — when a node is added or removed, only the shards where that node was in the top-N are affected. All other shards stay put.
- **Self-healing reconciliation** — the reconcile loop computes `desired = TopNPeers(allNodes)` fresh each tick. The placement algorithm *is* the reconciliation strategy; there is no separate "rebalance" operation.

---

## Write flow (CP)

```
1. Client:   PUT /spaces/my-dataset/keys/foo   body: "bar"
                │
2. Coordinator (leader):
             shardIndex = fnv32a("foo") % numShards + 1
             part = FSM.GetPartition(space, shardIndex)
             leaderHTTP = gossip.Members()[part.LeaderID].HTTPAddr
             → 307 http://worker-2:9081/partitions/3/keys/foo
                │
3. Worker-2 (partition leader):
             cmd = encode({Op:Set, Key:"foo", Value:"bar"})
             Apply(cmd)   ← blocked until Raft majority commits
             → 204 No Content
```

If the worker at step 3 is not the partition leader:

```
3b. Worker:  IsLeader() = false
             leaderRaftAddr = raft.Leader()
             → 307 http://worker-1:9080/partitions/3/keys/foo
             (client follows, retries on actual leader)
```

The redirect chain is at most **two hops** (coordinator → first worker → actual partition leader). `curl -L` follows both automatically.

A `PUT` only returns `204` after the entry is committed on a majority of that partition's voters. If quorum is lost (e.g., 2 of 3 voters down), the write returns `503 Service Unavailable`.

---

## Read flow (AP)

```
1. Client:   GET /spaces/my-dataset/keys/foo
                │
2. Coordinator: same shard lookup as writes
             → 307 http://worker-2:9081/partitions/3/keys/foo
                │
3. Worker-2: return FSM.Get("foo")   ← directly from in-memory state
             → 200 OK  "bar"
```

Reads are served from the **local FSM** without a quorum check. This means:

- Reads remain available when quorum is reduced (one of three voters down).
- A follower slightly behind in log replication may return a briefly stale value (~100ms window on a local network).

This is an intentional AP trade-off for the read path. Writes remain strictly CP.

A follower cut off from its leader can keep serving data that is minutes old. Set `data.max_stale_read` to make it refuse local reads after that long without a leader. Keep it above the election timeout.

---

## Bootstrap flow

When a space is created, the coordinator computes placement and writes all partition records (voters, `Bootstrapped=false`) to the FSM. The actual per-partition Raft groups on workers do not exist yet.

The **bootstrap watcher** runs every 2 seconds on the coordinator leader:

```
for each partition where Bootstrapped = false:
  pick a voter → send Bootstrap(globalID, voters, raftAddrs) gRPC
  if voter responds ok or alreadyBootstrapped:
    commit FSM: Bootstrapped = true
```

On the worker, `Bootstrap(globalID, voters)`:
1. Opens a BoltDB log at `data.dir/partitions/<globalID>/`
2. Starts a Raft instance at TCP `base + globalID`
3. Calls `raft.AddVoter` for each peer voter
4. Raft elects a leader; the partition is now live

**Idempotent:** re-sending Bootstrap to an already-running partition returns `alreadyBootstrapped=true`. The coordinator marks it bootstrapped without touching the running Raft group.

---

## Reconcile loop

The reconcile loop is the self-healing engine. It runs as a 5-second ticker on the coordinator leader. For every partition it computes a placement diff:

```
desired = TopNPeers(space, shard, nodes, min(replicasPerShard, len(nodes)))
actual  = part.Voters

toAdd    = desired − actual   // under-replicated: nodes that should be voters but aren't
toRemove = actual − desired   // over-replicated: nodes that shouldn't be voters anymore
```

**Add first, remove after:**

1. For each node in `toAdd`: compute its partition Raft address, write `AddPartitionVoter` to FSM, send Bootstrap RPC, call `AddVoter` gRPC on the partition Raft leader.
2. Wait until `Bootstrapped=true` (confirmed by the bootstrap watcher) before proceeding to removal.
3. For each node in `toRemove`: call `RemoveVoter` gRPC on the partition leader. Update FSM.

Adding before removing ensures the partition is never below quorum during the transition — it briefly has 4 voters (normal during rebalancing) but never drops to 2.

**Stateless by design:** the reconcile loop recomputes `desired` from scratch on every tick. It naturally handles new joins, manual removals, or combinations of these — without tracking prior iterations. There is no separate "rebalance" or "repair" command; it always runs. A crashed node stays in the registered peer list until `RemoveNode` explicitly evicts it; reconcile alone does not replace it.

---

## Node lifecycle

### New node joins

1. Worker starts, registers gossip metadata.
2. Coordinator `OnJoin` callback fires; worker is added to the peer list via `CreateNode`.
3. On the next reconcile tick, `TopNPeers` now includes the new worker. For shards where it ranks in the top-N, `toAdd` is non-empty.
4. Reconcile adds the new worker as a voter, waits for bootstrap, removes the displaced worker.
5. Placement stabilises within 2–3 reconcile ticks (~10–15s) with no data loss and no quorum loss at any point.

### Planned worker removal

```bash
kill <worker-pid>                               # stop the node first
# wait ~5-15s for gossip to detect departure
curl -X DELETE http://coordinator:8080/nodes/worker-1
```

The coordinator fans out `RemoveVoter` gRPC to all affected partition leaders, updates the FSM, and resets `Bootstrapped=false`. The reconcile loop detects the under-replicated partitions and heals them on the next tick.

### Worker failure (unplanned)

1. Gossip detects the failure after ~5–15s (ungraceful) or immediately (graceful shutdown).
2. The surviving 2 voters per shard continue serving reads and writes (2/3 quorum maintained).
3. Operator calls `RemoveNode` once the failure is confirmed permanent; reconcile then finds a replacement.
4. If the node restarts on its own (transient failure): gossip re-adds it, Raft re-admits it automatically — no operator action needed.

### Coordinator node removal

Coordinator nodes must be **shut down before removal**. See [Node removal](#node-removal).

---

## Fault tolerance

| Failure | Control plane | Data plane | Recovery |
|---|---|---|---|
| 1 coordinator down | 3/4 or 2/3 quorum — writes OK | No impact | Automatic on restart |
| 2 coordinators down (4-node) | Quorum lost — meta writes fail | No impact | Automatic on restart |
| All coordinators down (crash) | Unavailable | Existing reads served from worker FSM | Auto after restart; gossip heals within ~15s |
| 1 worker down | No impact | 2/3 quorum — reads and writes OK | Automatic on restart; or remove + reconcile replaces |
| 2 workers down | No impact | Quorum lost — 503 on writes, reads from survivor | Automatic on restart |
| All workers down | No impact | Unavailable | Auto on restart; Raft replays BoltDB logs |
| Coordinator leader crash | New election (~3s) | No impact | Automatic |
| Partition leader crash | No impact | New election (~1s) | Automatic |

**Key property:** coordinator failures never affect data durability. Worker Raft logs are fully self-contained on disk. Workers restart and recover all FSM state from BoltDB without any coordinator involvement.

---

## Getting started

```go
import (
    "github.com/arcticOak2/strata"
    "github.com/arcticOak2/strata/config"
    "github.com/hashicorp/raft"
)

cfg, err := config.Load("app.conf")
if err != nil { log.Fatal(err) }

s, err := strata.LoadSettings(cfg)
if err != nil { log.Fatal(err) }

// Worker nodes supply an FSM factory; coordinator nodes leave it nil.
s.FSMFactory = func(partitionID int32) raft.FSM {
    return myapp.NewFSM(partitionID)
}

node, err := strata.NewNode(s)
if err != nil { log.Fatal(err) }
defer node.Close()

// Create a space from the coordinator leader.
if node.Role == strata.RoleCoordinator {
    coord := node.Meta
    if coord.IsLeader() {
        err = coord.CreateSpace(strata.CreateSpaceRequest{
            Name:   "my-dataset",
            Shards: 6,
        })
    }
}
```

`NewNode` starts the gossip mesh, joins seeds, and (on coordinator nodes) starts the join watcher, bootstrap watcher, and reconcile loop. `Close()` shuts down all subsystems in order.

For a full working example — HTTP API, 4+4 cluster config, chaos test suite — see [`example/`](example/).

---

## Configuration

Settings are parsed from a key=value config file via `config.Load` + `strata.LoadSettings`.

**Common (all roles):**

```
cluster.role       = meta | data
cluster.node_name  = <unique name>
cluster.bind_port  = 7946             # gossip port
cluster.seed_dns   = host:port,…      # members to contact; list all coordinator gossip addrs
cluster.bind_addr  =                  # defaults to 0.0.0.0
```

**Coordinator (`cluster.role = meta`):**

```
meta.raft_port  = 12000
meta.dir        = ./data/meta
meta.brokers    = host:12000,host:12001,host:12002   # all coordinator Raft peers
```

The local node is identified by matching `meta.raft_port` against the brokers list.

**Worker (`cluster.role = data`):**

```
data.raft_port  = 9000   # base port; each partition uses base + globalPartitionID
data.ctrl_port  = 9300   # gRPC control endpoint (called by the control plane)
data.dir        = ./data/raft
data.max_stale_read = 5s   # optional, off by default
```

**Example configs:**

```
# meta-1.conf
cluster.role      = meta
cluster.node_name = meta-1
cluster.bind_port = 7946
cluster.seed_dns  = localhost:7946,localhost:7947,localhost:7948
meta.raft_port    = 12000
meta.dir          = ./tmp/meta-1
meta.brokers      = localhost:12000,localhost:12001,localhost:12002
```

```
# data-1.conf
cluster.role      = data
cluster.node_name = data-1
cluster.bind_port = 7956
cluster.seed_dns  = localhost:7946,localhost:7947,localhost:7948
data.raft_port    = 9000
data.ctrl_port    = 9300
data.dir          = ./tmp/data-raft-1
```

> **Multiple seeds:** list at least 2–3 coordinator addresses as seeds so a worker can find the mesh even if one coordinator is restarting.

---

## API reference

### Node

| Field / Method | Description |
|---|---|
| `Role` | `RoleCoordinator` or `RoleWorker` |
| `Meta *Coordinator` | Control plane handle; non-nil on coordinator nodes |
| `Stores *StratumManager` | Data plane handle; non-nil on worker nodes |
| `Discovery *Gossip` | Discovery handle; non-nil on all nodes |
| `RemoveNode(nodeID) error` | Remove a node from the cluster (must be shut down first) |
| `Close() error` | Orderly shutdown of all subsystems |

**`RemoveNode` nodeID format:**
- Worker nodes: gossip node name (e.g. `worker-1`)
- Coordinator nodes: Raft address (e.g. `127.0.0.1:12001`)

### Coordinator

| Method | Description |
|---|---|
| `CreateSpace(CreateSpaceRequest) error` | Assign shards via HRW, build partition records, commit to Raft log |
| `DeleteSpace(name) error` | Remove a space from the control plane state machine |
| `Space(name) (Space, bool)` | Read a single space (from local FSM) |
| `Spaces() []Space` | Read all spaces (from local FSM) |
| `CreateNode(Peer) error` | Register a worker peer (idempotent) |
| `Nodes() []Peer` | Read all registered worker peers |
| `AddVoter(id, addr) error` | Add a coordinator node to the meta Raft quorum |
| `Deregister(id) error` | Remove from meta Raft quorum and peer list |
| `IsLeader() bool` | Whether this node is the current control plane leader |
| `Status() (TopologyView, error)` | Current topology: this node, leader, all followers |

Write methods return `ErrNotLeader` when called on a follower. Redirect to the `Leader` field returned by `Status()`.

### StratumManager

| Method | Description |
|---|---|
| `Store(globalID int32) (*Stratum, bool)` | Get the Stratum for a partition by global ID |

### Stratum

| Method | Description |
|---|---|
| `Apply(cmd []byte) raft.ApplyFuture` | Apply a command through the partition's Raft group (leader only) |
| `IsLeader() bool` | Whether this node is the leader for this partition |
| `LeaderAddr() string` | Current leader's Raft address (from `raft.Leader()`) |
| `CheckRead() error` | `ErrStaleRead` if this follower lost its leader for longer than `MaxStaleRead` |
| `FSM() raft.FSM` | The application state machine for this partition |

### Gossip

| Method | Description |
|---|---|
| `Members() []Member` | Snapshot of all live cluster members across both planes |
| `Shutdown()` | Graceful leave and stop |

---

## Key types

```go
type CreateSpaceRequest struct {
    Name   string
    Shards int32
}

type Space struct {
    Name       string
    Shards     int32
    Placement  map[int32]Placement      // shard index → { Leader, Replicas }
    Partitions map[int32]PartitionState // shard index → partition state
}

type PartitionState struct {
    GlobalID     int32
    Bootstrapped bool
    Voters       []string
    RaftAddrs    map[string]string // peerID → raft host:port (base + globalID)
    CtrlAddrs    map[string]string // peerID → gRPC control endpoint
    LeaderID     string            // last known leader; may be stale
}

type Peer struct {
    ID       string // matches gossip node name
    Address  string // gossip host:port
    RaftAddr string // data plane base Raft addr
    CtrlAddr string // data plane gRPC control addr
}

type Member struct {
    Name     string
    Addr     string // gossip host:port
    Role     string // "meta" or "data"
    RaftAddr string
    CtrlAddr string
    HTTPAddr string
}
```

---

## Node removal

`RemoveNode(nodeID)` handles both coordinator and worker nodes. **The node must be shut down before it can be removed.** If gossip still lists it as alive, the call returns an error.

This requirement exists because:
- For coordinator nodes, removing a live voter can cause split-brain if the removed node has not yet seen the config change.
- For worker nodes, removing a live partition voter while it may be the current leader creates an ambiguous in-flight state.

Once gossip confirms the node is gone, any Raft leader elections triggered by its departure have already completed — Raft heartbeat timeout (~150–300ms) is far shorter than gossip failure detection (~5–15s ungraceful, immediate on graceful shutdown).

**Workflow (same for both roles):**

```bash
# 1. Stop the node
kill <pid>

# 2. Wait for gossip to detect the departure (~5–15s ungraceful; immediate on graceful)

# 3. Call RemoveNode on the coordinator leader
#    For a worker:      nodeID = gossip node name  (e.g. "worker-1")
#    For a coordinator: nodeID = Raft address       (e.g. "127.0.0.1:12001")
curl -X DELETE http://coordinator:8080/nodes/<nodeID>
```

### What happens during removal

**Worker node:**
1. The coordinator fans out `RemoveVoter` gRPC to every remaining voter in each affected partition. The leader processes `RemoveServer`; non-leaders return `ErrNotLeader` and are skipped.
2. The coordinator FSM applies `remove_node_from_partitions` atomically — clears the node from every partition's voter list, removes its addresses, clears any stale cached `LeaderID`, and resets `Bootstrapped=false`.
3. The coordinator FSM applies `remove_node` to deregister the peer.
4. The reconcile loop detects under-replicated partitions on the next tick and begins healing.

**Coordinator node:** `Deregister` removes it from the meta Raft configuration. No partition coordination is needed.

### Retry safety

All steps are idempotent. If the coordinator loses leadership mid-removal, retry against the new leader — `RemoveServer` on an absent voter, `remove_node_from_partitions` for an already-absent node, and `Deregister` for a node not in the config are all no-ops.

---

## Sizing

Each partition Raft group running on a worker node costs roughly:

- **Goroutines:** 3–5 (main Raft loop, FSM apply, snapshot manager, replication goroutines on leader)
- **Memory:** ~500 KB–2 MB at idle (log cache, channel buffers, BoltDB state)
- **File handles:** 2 (BoltDB log store + stable store)
- **Network:** 1 TCP connection per peer per partition group

```
partitions_per_node = (total_shards × replication_factor) / node_count
```

**Recommended: ≤ 200 partitions per node.** Above that, the TCP connection count per node dominates before goroutines or memory. Higher values are possible but require benchmarking.

**Example:** 1,000-shard space, 3× replication, 20-node cluster → 150 partitions per node (fine). Same space on 5 nodes → 600 partitions per node (benchmark first).

**Port spacing:** `data.raft_port` must be spaced far enough apart across workers on the same host to avoid overlap. Each worker uses ports `[base, base + max_global_partition_id]`. The `GlobalID` is `int32`, so the theoretical ceiling is ~2 billion total partitions across all spaces; in practice port availability limits this far sooner.

---

## Design decisions

### Reads are served locally (AP model)

Reads from worker nodes are served from the local FSM without a Raft quorum check. A follower slightly behind in log replication may return a stale value. Writes are linearisable — `Stratum.Apply` only returns once a quorum has committed the entry.

This is an intentional availability trade-off: reads remain available even when quorum is reduced (one of three voters is down), at the cost of potential brief staleness.

### Reconcile loop is stateless

The reconcile loop never persists what it previously did. It recomputes `desired` from scratch on every tick using HRW over the registered node set. This means it handles all cases — join, partial removal, restart — without any explicit state machine of its own.

### Partition leader cache

`PartitionState.LeaderID` caches the last known partition leader to skip gossip lookups on every routing request. On node removal, the FSM clears this field if the removed node was the cached leader. Routing also validates the placement hint against the current voter set — if the cached leader is no longer a voter, routing falls through to any live voter.

### Bootstrap reset on voter removal

When a node is removed from a partition's voter list, `Bootstrapped` resets to `false`. The bootstrap watcher re-sends Bootstrap RPCs to the remaining voters. Each surviving node's BoltDB log is intact and returns `alreadyBootstrapped=true`, so the partition is marked live again without reinitialising data. This is how the reduced voter set re-establishes quorum without the removed node.

### Liveness guard prevents live removal

A live node always fails its own liveness check — gossip sees itself as alive. This means neither the coordinator leader nor any live worker can be accidentally removed via `RemoveNode`. The operator must stop the node first, which is the correct operational sequence in all cases.

### Seed re-join goroutine

`hashicorp/memberlist` v0.7 has no built-in reconnect mechanism for nodes it has previously marked dead. After a full coordinator cluster crash-and-restart, workers with only stale gossip state would never rediscover the restarted coordinators. The `rejoinSeeds` goroutine (every 15s) calls `list.Join(seeds)` to trigger re-gossip and heals this within one interval.

---

## Dependencies

| Package | Role |
|---|---|
| `github.com/hashicorp/raft` | Consensus for both control plane and data plane Raft groups |
| `github.com/hashicorp/raft-boltdb` | Durable Raft log and stable store (BoltDB) |
| `github.com/hashicorp/memberlist` | Gossip-based cluster membership and discovery |
| `google.golang.org/grpc` | Control plane → data plane Bootstrap and RemoveVoter RPCs |

## Module

```
module github.com/arcticOak2/strata
go 1.26
```
