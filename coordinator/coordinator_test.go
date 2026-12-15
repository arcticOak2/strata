package coordinator

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// TestCoordinatorCreateSpacePlacement verifies correct round-robin shard assignment.
func TestCoordinatorCreateSpacePlacement(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	nodes := []Peer{
		{ID: "node-1", Address: "127.0.0.1:12001"},
		{ID: "node-2", Address: "127.0.0.1:12002"},
		{ID: "node-3", Address: "127.0.0.1:12003"},
	}
	for _, n := range nodes {
		if err := s.CreateNode(n); err != nil {
			t.Fatalf("CreateNode %s: %v", n.ID, err)
		}
	}

	if err := s.CreateSpace(CreateSpaceRequest{Name: "movies", Shards: 3}); err != nil {
		t.Fatalf("CreateSpace: %v", err)
	}

	got, ok := s.Space("movies")
	if !ok {
		t.Fatal("Space: not found")
	}
	if got.Shards != 3 {
		t.Fatalf("shards = %d, want 3", got.Shards)
	}

	nodeSet := map[string]bool{"node-1": true, "node-2": true, "node-3": true}

	// Verify placement properties: each shard has 3 distinct nodes, leader is in replica set.
	for shardID, p := range got.Placement {
		if p.Leader == "" {
			t.Errorf("shard %d: empty leader", shardID)
		}
		if len(p.Replicas) != 2 {
			t.Errorf("shard %d: want 2 replicas, got %d", shardID, len(p.Replicas))
		}
		seen := map[string]bool{p.Leader: true}
		for _, r := range p.Replicas {
			if seen[r] {
				t.Errorf("shard %d: duplicate node %q in placement", shardID, r)
			}
			seen[r] = true
		}
		for n := range seen {
			if !nodeSet[n] {
				t.Errorf("shard %d: unknown node %q in placement", shardID, n)
			}
		}
	}

	// Verify placement is deterministic: creating the same space on a fresh coordinator
	// must produce the same leader for each shard.
	s2 := openLeader(t)
	defer s2.Close()
	for _, n := range nodes {
		s2.CreateNode(n) //nolint:errcheck
	}
	if err := s2.CreateSpace(CreateSpaceRequest{Name: "movies", Shards: 3}); err != nil {
		t.Fatalf("CreateSpace s2: %v", err)
	}
	got2, _ := s2.Space("movies")
	for shardID, p := range got.Placement {
		p2 := got2.Placement[shardID]
		if p.Leader != p2.Leader {
			t.Errorf("shard %d: non-deterministic leader: %q vs %q", shardID, p.Leader, p2.Leader)
		}
	}
}

// TestCoordinatorDeleteSpace verifies DeleteSpace removes the space and returns an error
// if the space does not exist.
func TestCoordinatorDeleteSpace(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	s.CreateNode(Peer{ID: "node-1", Address: "127.0.0.1:12001"}) //nolint:errcheck

	if err := s.CreateSpace(CreateSpaceRequest{Name: "movies", Shards: 1}); err != nil {
		t.Fatalf("CreateSpace: %v", err)
	}
	if err := s.DeleteSpace("movies"); err != nil {
		t.Fatalf("DeleteSpace: %v", err)
	}
	if _, ok := s.Space("movies"); ok {
		t.Fatal("space still present after delete")
	}
	if err := s.DeleteSpace("movies"); err == nil {
		t.Fatal("expected error deleting non-existent space")
	}
}

// TestCoordinatorDuplicateSpace verifies that creating a space with a name that already
// exists is rejected.
func TestCoordinatorDuplicateSpace(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	s.CreateNode(Peer{ID: "node-1", Address: "127.0.0.1:12001"}) //nolint:errcheck

	if err := s.CreateSpace(CreateSpaceRequest{Name: "movies", Shards: 1}); err != nil {
		t.Fatalf("first CreateSpace: %v", err)
	}
	if err := s.CreateSpace(CreateSpaceRequest{Name: "movies", Shards: 2}); err == nil {
		t.Fatal("expected error on duplicate space name")
	}
}

// TestCoordinatorCreateSpaceValidation verifies that invalid requests are rejected
// before touching Raft.
func TestCoordinatorCreateSpaceValidation(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	if err := s.CreateSpace(CreateSpaceRequest{Name: "", Shards: 1}); err == nil {
		t.Fatal("expected error for empty space name")
	}
	if err := s.CreateSpace(CreateSpaceRequest{Name: "x", Shards: 0}); err == nil {
		t.Fatal("expected error for zero shards")
	}
	if err := s.CreateSpace(CreateSpaceRequest{Name: "x", Shards: -1}); err == nil {
		t.Fatal("expected error for negative shards")
	}
	// No nodes registered yet.
	if err := s.CreateSpace(CreateSpaceRequest{Name: "x", Shards: 1}); err == nil {
		t.Fatal("expected error for no registered nodes")
	}
}

// TestCoordinatorCreateNodeIdempotent verifies that registering the same peer twice
// does not cause an error or create a duplicate entry.
func TestCoordinatorCreateNodeIdempotent(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	n := Peer{ID: "node-1", Address: "127.0.0.1:12001"}
	if err := s.CreateNode(n); err != nil {
		t.Fatalf("first CreateNode: %v", err)
	}
	if err := s.CreateNode(n); err != nil {
		t.Fatalf("second CreateNode (idempotent): %v", err)
	}
	if got := s.Nodes(); len(got) != 1 {
		t.Fatalf("nodes = %d, want 1", len(got))
	}
}

// TestCoordinatorCreateNodeValidation verifies that nodes with missing ID or address
// are rejected.
func TestCoordinatorCreateNodeValidation(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	if err := s.CreateNode(Peer{ID: "", Address: "127.0.0.1:12001"}); err == nil {
		t.Fatal("expected error for empty ID")
	}
	if err := s.CreateNode(Peer{ID: "node-1", Address: ""}); err == nil {
		t.Fatal("expected error for empty address")
	}
}

// TestCoordinatorMarkPartitionBootstrapped verifies that the bootstrapped flag is
// persisted via Raft and that the call is idempotent.
func TestCoordinatorMarkPartitionBootstrapped(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	s.CreateNode(Peer{ID: "node-1", Address: "127.0.0.1:12001"}) //nolint:errcheck

	if err := s.CreateSpace(CreateSpaceRequest{Name: "ds", Shards: 1}); err != nil {
		t.Fatalf("CreateSpace: %v", err)
	}

	sp, _ := s.Space("ds")
	partID := int32(1)
	if sp.Partitions[partID].Bootstrapped {
		t.Fatal("partition should not be bootstrapped yet")
	}

	if err := s.MarkPartitionBootstrapped("ds", partID); err != nil {
		t.Fatalf("MarkPartitionBootstrapped: %v", err)
	}
	sp, _ = s.Space("ds")
	if !sp.Partitions[partID].Bootstrapped {
		t.Fatal("partition should be bootstrapped after mark")
	}

	// Idempotent: calling again must not error.
	if err := s.MarkPartitionBootstrapped("ds", partID); err != nil {
		t.Fatalf("MarkPartitionBootstrapped (idempotent): %v", err)
	}
}

// TestFSMSnapshotRestore verifies that Snapshot+Restore round-trips peers and spaces
// correctly: deleted spaces must not reappear, active spaces and all peers must survive.
// TestCoordinatorRemoveNodeFromPartitions verifies that a node is removed from
// every partition's voter list, its addresses are cleared, and Bootstrapped is
// reset so the reconcile loop will re-form the partition.
func TestCoordinatorRemoveNodeFromPartitions(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	for _, n := range []Peer{
		{ID: "node-1", Address: "127.0.0.1:12001"},
		{ID: "node-2", Address: "127.0.0.1:12002"},
		{ID: "node-3", Address: "127.0.0.1:12003"},
	} {
		if err := s.CreateNode(n); err != nil {
			t.Fatalf("CreateNode %s: %v", n.ID, err)
		}
	}
	if err := s.CreateSpace(CreateSpaceRequest{Name: "ds", Shards: 2}); err != nil {
		t.Fatalf("CreateSpace: %v", err)
	}

	// Mark both partitions bootstrapped so we can verify the flag is cleared.
	for _, partID := range []int32{1, 2} {
		if err := s.MarkPartitionBootstrapped("ds", partID); err != nil {
			t.Fatalf("MarkPartitionBootstrapped shard %d: %v", partID, err)
		}
	}

	if err := s.RemoveNodeFromPartitions("node-1"); err != nil {
		t.Fatalf("RemoveNodeFromPartitions: %v", err)
	}

	sp, _ := s.Space("ds")
	for partID, part := range sp.Partitions {
		for _, v := range part.Voters {
			if v == "node-1" {
				t.Errorf("shard %d still has node-1 in Voters", partID)
			}
		}
		if _, ok := part.RaftAddrs["node-1"]; ok {
			t.Errorf("shard %d still has node-1 in RaftAddrs", partID)
		}
		if part.Bootstrapped {
			t.Errorf("shard %d Bootstrapped not reset after voter removal", partID)
		}
	}
}

// TestCoordinatorRemoveNodeFromPartitionsNoOp verifies that removing a node that
// is not a voter in any partition is a clean no-op.
func TestCoordinatorRemoveNodeFromPartitionsNoOp(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	s.CreateNode(Peer{ID: "node-1", Address: "127.0.0.1:12001"}) //nolint:errcheck
	if err := s.CreateSpace(CreateSpaceRequest{Name: "ds", Shards: 1}); err != nil {
		t.Fatalf("CreateSpace: %v", err)
	}

	// node-99 is not a voter anywhere.
	if err := s.RemoveNodeFromPartitions("node-99"); err != nil {
		t.Fatalf("RemoveNodeFromPartitions for non-voter: %v", err)
	}
}

// TestCoordinatorDeregisterRemovesPeer verifies that Deregister removes the node
// from both the Raft configuration and the coordinator peer list.
func TestCoordinatorDeregisterRemovesPeer(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	n := Peer{ID: "node-1", Address: "127.0.0.1:12001"}
	if err := s.CreateNode(n); err != nil {
		t.Fatalf("CreateNode: %v", err)
	}
	if got := s.Nodes(); len(got) != 1 {
		t.Fatalf("want 1 node before remove, got %d", len(got))
	}

	if err := s.Deregister("node-1"); err != nil {
		t.Fatalf("Deregister: %v", err)
	}

	if got := s.Nodes(); len(got) != 0 {
		t.Fatalf("want 0 nodes after remove, got %d", len(got))
	}
}

// TestCoordinatorDeregisterIdempotent verifies that removing a node that is not
// in the Raft config is a no-op.
func TestCoordinatorDeregisterIdempotent(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	if err := s.Deregister("nonexistent"); err != nil {
		t.Fatalf("Deregister nonexistent node: %v", err)
	}
}

// TestCoordinatorDeregisterValidation verifies that an empty ID is rejected.
func TestCoordinatorDeregisterValidation(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	if err := s.Deregister(""); err == nil {
		t.Fatal("expected error for empty id")
	}
}

// TestHasDataNode verifies that HasDataNode returns true only for registered data peers.
func TestHasDataNode(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	if s.HasDataNode("node-1") {
		t.Fatal("expected false before node is registered")
	}
	if err := s.CreateNode(Peer{ID: "node-1", Address: "127.0.0.1:12001"}); err != nil {
		t.Fatalf("CreateNode: %v", err)
	}
	if !s.HasDataNode("node-1") {
		t.Fatal("expected true after CreateNode")
	}
	if err := s.Deregister("node-1"); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if s.HasDataNode("node-1") {
		t.Fatal("expected false after Deregister")
	}
}

// TestIsMetaVoter verifies that IsMetaVoter returns true only for nodes in
// the coordinator Raft configuration.
func TestIsMetaVoter(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	// The single-node cluster uses RaftBind as the voter ID.
	if !s.IsMetaVoter(s.RaftBind) {
		t.Fatal("expected leader to be a meta voter")
	}
	if s.IsMetaVoter("nonexistent") {
		t.Fatal("expected false for unknown node")
	}
	// A registered data peer is NOT a meta voter.
	if err := s.CreateNode(Peer{ID: "data-1", Address: "127.0.0.1:12001"}); err != nil {
		t.Fatalf("CreateNode: %v", err)
	}
	if s.IsMetaVoter("data-1") {
		t.Fatal("data node should not be a meta voter")
	}
}

func TestFSMSnapshotRestore(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	for _, n := range []Peer{
		{ID: "node-1", Address: "127.0.0.1:12001"},
		{ID: "node-2", Address: "127.0.0.1:12002"},
		{ID: "node-3", Address: "127.0.0.1:12003"},
	} {
		if err := s.CreateNode(n); err != nil {
			t.Fatalf("CreateNode %s: %v", n.ID, err)
		}
	}
	if err := s.CreateSpace(CreateSpaceRequest{Name: "keep", Shards: 1}); err != nil {
		t.Fatalf("CreateSpace keep: %v", err)
	}
	if err := s.CreateSpace(CreateSpaceRequest{Name: "drop", Shards: 1}); err != nil {
		t.Fatalf("CreateSpace drop: %v", err)
	}
	if err := s.DeleteSpace("drop"); err != nil {
		t.Fatalf("DeleteSpace: %v", err)
	}

	snap, err := (*fsm)(s).Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	sink := &memSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatalf("Persist: %v", err)
	}

	restored := NewCoordinator()
	if err := (*fsm)(restored).Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if _, ok := restored.Space("drop"); ok {
		t.Fatal("deleted space reappeared after restore")
	}
	if _, ok := restored.Space("keep"); !ok {
		t.Fatal("active space missing after restore")
	}
	if got := restored.Nodes(); len(got) != 3 {
		t.Fatalf("restored nodes = %+v, want 3", got)
	}
}

// TestTopNPeersDeterministic forces all HRW scores to the same constant so the
// only differentiator is the ID tiebreak. Without the tiebreak, input-order
// variation would produce different rankings; with it, all orderings must agree.
func TestTopNPeersDeterministic(t *testing.T) {
	orig := hrwScore
	hrwScore = func(_ string, _ int32, _ string) uint32 { return 42 }
	defer func() { hrwScore = orig }()

	nodes := []Peer{
		{ID: "node-a"}, {ID: "node-b"}, {ID: "node-c"},
		{ID: "node-d"}, {ID: "node-e"},
	}
	reversed := make([]Peer, len(nodes))
	for i, p := range nodes {
		reversed[len(nodes)-1-i] = p
	}

	for shard := int32(1); shard <= 8; shard++ {
		fwd := TopNPeers("space", shard, nodes, 3)
		rev := TopNPeers("space", shard, reversed, 3)
		for i := range fwd {
			if fwd[i].ID != rev[i].ID {
				t.Errorf("shard %d rank %d: forward=%q reversed=%q — tiebreak is broken", shard, i, fwd[i].ID, rev[i].ID)
			}
		}
	}
}

// TestConcurrentCreateSpaceUniqueGlobalIDs launches N goroutines each creating
// a distinct space concurrently and asserts no two partitions share a GlobalID.
// Run with -race to catch the data race the FSM lock was added to prevent.
func TestConcurrentCreateSpaceUniqueGlobalIDs(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	for _, n := range []Peer{
		{ID: "node-1", Address: "127.0.0.1:12001"},
		{ID: "node-2", Address: "127.0.0.1:12002"},
		{ID: "node-3", Address: "127.0.0.1:12003"},
	} {
		if err := s.CreateNode(n); err != nil {
			t.Fatalf("CreateNode %s: %v", n.ID, err)
		}
	}

	const N = 6
	errs := make([]error, N)
	var wg sync.WaitGroup
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = s.CreateSpace(CreateSpaceRequest{Name: fmt.Sprintf("space-%d", i), Shards: 2})
		}(i)
	}
	wg.Wait()

	seen := make(map[int32]string)
	for i := 0; i < N; i++ {
		if errs[i] != nil {
			t.Fatalf("CreateSpace space-%d: %v", i, errs[i])
		}
		sp, _ := s.Space(fmt.Sprintf("space-%d", i))
		for partID, p := range sp.Partitions {
			label := fmt.Sprintf("space-%d/part%d", i, partID)
			if prev, ok := seen[p.GlobalID]; ok {
				t.Errorf("GlobalID %d collision: %s and %s", p.GlobalID, label, prev)
			}
			seen[p.GlobalID] = label
		}
	}
}

// TestFSMRestoreIsVisibleToConcurrentReaders runs goroutines calling Space()
// continuously while Restore executes. The race detector will flag the missing
// lock if f.mu is not held during the assignment of f.spaces/f.peers.
func TestFSMRestoreIsVisibleToConcurrentReaders(t *testing.T) {
	s := openLeader(t)
	defer s.Close()

	s.CreateNode(Peer{ID: "node-1", Address: "127.0.0.1:12001"}) //nolint:errcheck
	if err := s.CreateSpace(CreateSpaceRequest{Name: "original", Shards: 1}); err != nil {
		t.Fatalf("CreateSpace: %v", err)
	}

	snap, err := (*fsm)(s).Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	sink := &memSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	data := sink.Bytes()

	fresh := NewCoordinator()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					fresh.Space("original")
					fresh.Nodes()
				}
			}
		}()
	}

	if err := (*fsm)(fresh).Restore(io.NopCloser(bytes.NewReader(data))); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	close(stop)
	wg.Wait()

	if _, ok := fresh.Space("original"); !ok {
		t.Fatal("space not visible after Restore")
	}
	if got := fresh.Nodes(); len(got) != 1 {
		t.Fatalf("restored nodes = %d, want 1", len(got))
	}
}

// --- helpers ---

func openLeader(t *testing.T) *Coordinator {
	t.Helper()
	s := NewCoordinator()
	s.RaftDir = t.TempDir()
	s.RaftBind = freeAddr(t)
	if err := s.OpenCluster([]string{s.RaftBind}); err != nil {
		t.Fatalf("OpenCluster: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if s.raft.State() == raft.Leader {
			return s
		}
		time.Sleep(50 * time.Millisecond)
	}
	s.Close()
	t.Fatal("timed out waiting for leader")
	return nil
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

type memSink struct {
	bytes.Buffer
}

func (m *memSink) ID() string    { return "test" }
func (m *memSink) Cancel() error { return nil }
func (m *memSink) Close() error  { return nil }
