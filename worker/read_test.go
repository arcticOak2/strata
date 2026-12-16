package worker

import (
	"errors"
	"testing"
	"time"
)

func openLoneVoterStratum(t *testing.T, maxStale time.Duration) *Stratum {
	t.Helper()
	addr := freeAddr(t)
	st := &Stratum{
		NodeID:       "node-1",
		PartitionID:  1,
		RaftDir:      t.TempDir(),
		RaftBind:     addr,
		FSM:          &noopFSM{},
		MaxStaleRead: maxStale,
	}
	voters := []DataVoter{
		{ID: "node-1", RaftAddr: addr},
		{ID: "node-2", RaftAddr: freeAddr(t)},
	}
	if _, err := st.Open(voters); err != nil {
		t.Fatalf("Open: %v", err)
	}
	return st
}

func TestCheckReadDisabledByDefault(t *testing.T) {
	st := openLoneVoterStratum(t, 0)
	defer st.Close()
	if err := st.CheckRead(); err != nil {
		t.Errorf("CheckRead with MaxStaleRead unset: %v", err)
	}
}

func TestCheckReadLeaderAlwaysPasses(t *testing.T) {
	st := openSingleStratum(t)
	defer st.Close()
	waitLeader(t, st)
	st.MaxStaleRead = time.Nanosecond
	time.Sleep(10 * time.Millisecond)
	if err := st.CheckRead(); err != nil {
		t.Errorf("CheckRead on leader: %v", err)
	}
}

func TestCheckReadNoLeaderYet(t *testing.T) {
	st := openLoneVoterStratum(t, 5*time.Second)
	defer st.Close()
	if err := st.CheckRead(); !errors.Is(err, ErrStaleRead) {
		t.Errorf("expected ErrStaleRead before any leader contact, got %v", err)
	}
}

func TestCheckReadFollowerCutOffFromLeader(t *testing.T) {
	ids := []string{"node-1", "node-2", "node-3"}
	var voters []DataVoter
	for _, id := range ids {
		voters = append(voters, DataVoter{ID: id, RaftAddr: freeAddr(t)})
	}
	var nodes []*Stratum
	closed := map[*Stratum]bool{}
	defer func() {
		for _, st := range nodes {
			if !closed[st] {
				st.Close()
			}
		}
	}()
	for i, id := range ids {
		st := &Stratum{
			NodeID:       id,
			PartitionID:  1,
			RaftDir:      t.TempDir(),
			RaftBind:     voters[i].RaftAddr,
			FSM:          &noopFSM{},
			MaxStaleRead: time.Second,
		}
		if _, err := st.Open(voters); err != nil {
			t.Fatalf("Open %s: %v", id, err)
		}
		nodes = append(nodes, st)
	}

	var leader *Stratum
	deadline := time.Now().Add(10 * time.Second)
	for leader == nil && time.Now().Before(deadline) {
		for _, st := range nodes {
			if st.IsLeader() {
				leader = st
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leader == nil {
		t.Fatal("no leader elected")
	}

	time.Sleep(300 * time.Millisecond)
	var survivor *Stratum
	for _, st := range nodes {
		if st == leader {
			continue
		}
		if err := st.CheckRead(); err != nil {
			t.Errorf("CheckRead on connected follower %s: %v", st.NodeID, err)
		}
		if survivor == nil {
			survivor = st
		} else {
			st.Close()
			closed[st] = true
		}
	}
	leader.Close()
	closed[leader] = true

	deadline = time.Now().Add(5 * time.Second)
	for !errors.Is(survivor.CheckRead(), ErrStaleRead) {
		if time.Now().After(deadline) {
			t.Fatal("isolated follower still serving reads")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestManagerSetMaxStaleRead(t *testing.T) {
	dir := t.TempDir()
	addr := freeAddr(t)
	st := &Stratum{NodeID: "node-1", PartitionID: 1, RaftDir: dir + "/partition-1", RaftBind: addr, FSM: &noopFSM{}}
	if _, err := st.Open([]DataVoter{{ID: "node-1", RaftAddr: addr}}); err != nil {
		t.Fatalf("Open: %v", err)
	}
	st.Close()

	mgr := NewStratumManager("node-1", dir, fsmFactory)
	defer mgr.Close()
	recovered, ok := mgr.Store(1)
	if !ok {
		t.Fatal("partition 1 not recovered")
	}
	mgr.SetMaxStaleRead(3 * time.Second)
	if recovered.MaxStaleRead != 3*time.Second {
		t.Errorf("recovered partition MaxStaleRead = %v, want 3s", recovered.MaxStaleRead)
	}

	if _, err := mgr.Bootstrap(2, 2, []DataVoter{{ID: "node-1", RaftAddr: freeAddr(t)}}, freeAddr(t)); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	fresh, _ := mgr.Store(2)
	if fresh.MaxStaleRead != 3*time.Second {
		t.Errorf("bootstrapped partition MaxStaleRead = %v, want 3s", fresh.MaxStaleRead)
	}
}
