package worker

import (
	"errors"
	"testing"

	"github.com/arcticOak2/strata/coordinator"
)

func openSingleStratum(t *testing.T) *Stratum {
	t.Helper()
	addr := freeAddr(t)
	st := &Stratum{
		NodeID:      "node-1",
		PartitionID: 1,
		RaftDir:     t.TempDir(),
		RaftBind:    addr,
		FSM:         &noopFSM{},
	}
	already, err := st.Open([]DataVoter{{ID: "node-1", RaftAddr: addr}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if already {
		t.Fatal("expected fresh bootstrap")
	}
	return st
}

// TestStratumOpenFresh verifies a first-time Open returns alreadyBootstrapped=false.
func TestStratumOpenFresh(t *testing.T) {
	st := openSingleStratum(t)
	defer st.Close()
}

// TestStratumOpenAlreadyBootstrapped verifies that opening the same directory
// a second time returns alreadyBootstrapped=true.
func TestStratumOpenAlreadyBootstrapped(t *testing.T) {
	dir := t.TempDir()
	addr := freeAddr(t)
	voters := []DataVoter{{ID: "node-1", RaftAddr: addr}}

	st1 := &Stratum{NodeID: "node-1", PartitionID: 1, RaftDir: dir, RaftBind: addr, FSM: &noopFSM{}}
	if _, err := st1.Open(voters); err != nil {
		t.Fatalf("first Open: %v", err)
	}
	st1.Close()

	addr2 := freeAddr(t)
	st2 := &Stratum{NodeID: "node-1", PartitionID: 1, RaftDir: dir, RaftBind: addr2, FSM: &noopFSM{}}
	already, err := st2.Open(voters)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer st2.Close()
	if !already {
		t.Error("expected alreadyBootstrapped=true on second open")
	}
}

// TestStratumOpenNilFSM verifies that Open fails fast when FSM is not set.
func TestStratumOpenNilFSM(t *testing.T) {
	st := &Stratum{NodeID: "node-1", PartitionID: 1, RaftDir: t.TempDir(), RaftBind: freeAddr(t)}
	_, err := st.Open([]DataVoter{{ID: "node-1", RaftAddr: st.RaftBind}})
	if err == nil {
		t.Fatal("expected error for nil FSM")
	}
}

// TestStratumIsLeader verifies that a single-voter stratum elects itself leader.
func TestStratumIsLeader(t *testing.T) {
	st := openSingleStratum(t)
	defer st.Close()
	waitLeader(t, st)
	if !st.IsLeader() {
		t.Error("expected IsLeader=true after election")
	}
}

// TestStratumLeaderAddr verifies that LeaderAddr returns a non-empty address
// once a leader is elected.
func TestStratumLeaderAddr(t *testing.T) {
	st := openSingleStratum(t)
	defer st.Close()
	waitLeader(t, st)
	if st.LeaderAddr() == "" {
		t.Error("expected non-empty LeaderAddr after election")
	}
}

// TestStratumApplyAsLeader verifies that Apply succeeds on the leader.
func TestStratumApplyAsLeader(t *testing.T) {
	st := openSingleStratum(t)
	defer st.Close()
	waitLeader(t, st)
	if err := st.Apply([]byte("hello")); err != nil {
		t.Errorf("Apply on leader: %v", err)
	}
}

// TestStratumApplyNotLeader verifies that Apply returns ErrNotLeader on a
// follower node that has not yet won an election.
func TestStratumApplyNotLeader(t *testing.T) {
	addr := freeAddr(t)
	// Bootstrap with two voters so this node can't reach quorum alone and
	// stays a follower.
	st := &Stratum{
		NodeID:      "node-1",
		PartitionID: 1,
		RaftDir:     t.TempDir(),
		RaftBind:    addr,
		FSM:         &noopFSM{},
	}
	voters := []DataVoter{
		{ID: "node-1", RaftAddr: addr},
		{ID: "node-2", RaftAddr: freeAddr(t)},
	}
	if _, err := st.Open(voters); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	err := st.Apply([]byte("hello"))
	if !errors.Is(err, coordinator.ErrNotLeader) {
		t.Errorf("expected ErrNotLeader, got %v", err)
	}
}

// TestStratumRemoveVoterIdempotent verifies that removing a node not present in
// the Raft config is a no-op (doesn't return an error).
func TestStratumRemoveVoterIdempotent(t *testing.T) {
	st := openSingleStratum(t)
	defer st.Close()
	waitLeader(t, st)

	if err := st.removeVoter("nonexistent-node"); err != nil {
		t.Fatalf("RemoveVoter nonexistent: %v", err)
	}
}

// TestStratumRemoveVoterNotLeader verifies that RemoveVoter returns ErrNotLeader
// when this node is not the partition leader.
func TestStratumRemoveVoterNotLeader(t *testing.T) {
	addr := freeAddr(t)
	st := &Stratum{
		NodeID:      "node-1",
		PartitionID: 1,
		RaftDir:     t.TempDir(),
		RaftBind:    addr,
		FSM:         &noopFSM{},
	}
	// Two voters so this node can't reach quorum alone and stays a follower.
	voters := []DataVoter{
		{ID: "node-1", RaftAddr: addr},
		{ID: "node-2", RaftAddr: freeAddr(t)},
	}
	if _, err := st.Open(voters); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	err := st.removeVoter("node-2")
	if err == nil {
		t.Fatal("expected error from non-leader RemoveVoter")
	}
}

// TestStratumManagerRemoveVoterUnknownPartition verifies that RemoveVoter on the
// manager returns an error for a partition not present on this node.
func TestStratumManagerRemoveVoterUnknownPartition(t *testing.T) {
	mgr := NewStratumManager("node-1", t.TempDir(), fsmFactory)
	defer mgr.Close()

	err := mgr.removeVoter(99, "node-2")
	if err == nil {
		t.Fatal("expected error for unknown partition")
	}
}

// TestStratumCloseIdempotent verifies that Close can be called multiple times
// without panicking or returning an error.
func TestStratumCloseIdempotent(t *testing.T) {
	st := openSingleStratum(t)
	if err := st.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	// Second close: raft and bolt are nil, should be a no-op.
	if err := st.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
