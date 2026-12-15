package worker

import (
	"errors"
	"testing"
	"time"

	"github.com/arcticOak2/strata/coordinator"
)

// TestPartitionRaftAddr verifies port derivation from base address + globalID.
func TestPartitionRaftAddr(t *testing.T) {
	tests := []struct {
		name        string
		base        string
		globalID    int32
		wantAddr    string
		wantErrContains string
	}{
		{
			name:     "basic offset",
			base:     "127.0.0.1:9000",
			globalID: 3,
			wantAddr: "127.0.0.1:9003",
		},
		{
			name:     "zero global ID",
			base:     "10.0.0.1:9000",
			globalID: 0,
			wantAddr: "10.0.0.1:9000",
		},
		{
			name:     "max valid port",
			base:     "127.0.0.1:65530",
			globalID: 5,
			wantAddr: "127.0.0.1:65535",
		},
		{
			name:            "port overflow",
			base:            "127.0.0.1:65535",
			globalID:        1,
			wantErrContains: "out of valid range",
		},
		{
			name:            "invalid base address",
			base:            "not-an-addr",
			globalID:        1,
			wantErrContains: "split host:port",
		},
		{
			name:            "non-numeric port",
			base:            "127.0.0.1:http",
			globalID:        1,
			wantErrContains: "parse port",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := PartitionRaftAddr(tc.base, tc.globalID)
			if tc.wantErrContains != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.wantErrContains)
				}
				if !contains(err.Error(), tc.wantErrContains) {
					t.Errorf("error %q does not contain %q", err.Error(), tc.wantErrContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.wantAddr {
				t.Errorf("got %q, want %q", got, tc.wantAddr)
			}
		})
	}
}

// TestControlServerBootstrap verifies the full Bootstrap RPC path:
// start a ControlServer, send a Bootstrap RPC via CallBootstrap, confirm
// the partition appears in the StratumManager.
func TestControlServerBootstrap(t *testing.T) {
	ctrlAddr := freeAddr(t)
	raftAddr := freeAddr(t)

	mgr := NewStratumManager("node-1", t.TempDir(), fsmFactory)
	defer mgr.Close()
	cs := NewControlServer(ctrlAddr, mgr)
	if err := cs.Start(); err != nil {
		t.Fatalf("ControlServer.Start: %v", err)
	}
	defer cs.Stop()

	voters := []DataVoter{{ID: "node-1", RaftAddr: raftAddr}}
	if err := CallBootstrap(ctrlAddr, 1, 0, raftAddr, voters); err != nil {
		t.Fatalf("CallBootstrap: %v", err)
	}

	if _, ok := mgr.Store(0); !ok {
		t.Fatal("partition globalID=0 not in store after Bootstrap RPC")
	}
}

// TestControlServerBootstrapIdempotent verifies that sending Bootstrap twice
// for the same partition succeeds both times and doesn't double-register.
func TestControlServerBootstrapIdempotent(t *testing.T) {
	ctrlAddr := freeAddr(t)
	raftAddr := freeAddr(t)

	mgr := NewStratumManager("node-1", t.TempDir(), fsmFactory)
	defer mgr.Close()
	cs := NewControlServer(ctrlAddr, mgr)
	if err := cs.Start(); err != nil {
		t.Fatalf("ControlServer.Start: %v", err)
	}
	defer cs.Stop()

	voters := []DataVoter{{ID: "node-1", RaftAddr: raftAddr}}
	for i := range 2 {
		if err := CallBootstrap(ctrlAddr, 1, 0, raftAddr, voters); err != nil {
			t.Fatalf("CallBootstrap call %d: %v", i+1, err)
		}
	}

	if _, ok := mgr.Store(0); !ok {
		t.Fatal("partition globalID=0 not in store")
	}
}

// TestCallBootstrapConnectionError verifies that CallBootstrap returns an error
// when no server is listening at the target address.
func TestCallBootstrapConnectionError(t *testing.T) {
	addr := freeAddr(t) // nothing listening here
	err := CallBootstrap(addr, 1, 0, freeAddr(t), []DataVoter{{ID: "node-1", RaftAddr: freeAddr(t)}})
	if err == nil {
		t.Fatal("expected error when no server is listening")
	}
}

// TestControlServerRemoveVoter spins up two control servers that form a real
// two-voter partition, then removes node-2 from the group via the leader's
// RemoveVoter RPC. After removal, the partition should continue operating.
func TestControlServerRemoveVoter(t *testing.T) {
	ctrl1 := freeAddr(t)
	ctrl2 := freeAddr(t)
	raft1 := freeAddr(t)
	raft2 := freeAddr(t)

	mgr1 := NewStratumManager("node-1", t.TempDir(), fsmFactory)
	mgr2 := NewStratumManager("node-2", t.TempDir(), fsmFactory)
	cs1 := NewControlServer(ctrl1, mgr1)
	cs2 := NewControlServer(ctrl2, mgr2)
	for _, cs := range []*ControlServer{cs1, cs2} {
		if err := cs.Start(); err != nil {
			t.Fatalf("ControlServer.Start: %v", err)
		}
	}
	t.Cleanup(func() { cs1.Stop(); cs2.Stop() })
	t.Cleanup(func() { mgr1.Close(); mgr2.Close() })

	voters := []DataVoter{
		{ID: "node-1", RaftAddr: raft1},
		{ID: "node-2", RaftAddr: raft2},
	}
	// Bootstrap both nodes into the same partition Raft group.
	if err := CallBootstrap(ctrl1, 1, 0, raft1, voters); err != nil {
		t.Fatalf("CallBootstrap node-1: %v", err)
	}
	if err := CallBootstrap(ctrl2, 1, 0, raft2, voters); err != nil {
		t.Fatalf("CallBootstrap node-2: %v", err)
	}

	// Find and wait for the leader.
	var leaderCtrl string
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for ctrl, mgr := range map[string]*StratumManager{ctrl1: mgr1, ctrl2: mgr2} {
			st, ok := mgr.Store(0)
			if ok && st.IsLeader() {
				leaderCtrl = ctrl
				break
			}
		}
		if leaderCtrl != "" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leaderCtrl == "" {
		t.Fatal("timed out waiting for partition leader")
	}

	// Remove node-2 via the leader's control server. Under race-detector load,
	// leadership can transfer between our detection loop and the RPC; retry on
	// ErrNotLeader, re-discovering the leader each time.
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		err := CallRemoveVoter(leaderCtrl, 0, "node-2")
		if err == nil {
			return
		}
		if !errors.Is(err, coordinator.ErrNotLeader) {
			t.Fatalf("CallRemoveVoter: %v", err)
		}
		// Re-find the leader.
		leaderCtrl = ""
		for time.Now().Before(deadline) {
			for ctrl, mgr := range map[string]*StratumManager{ctrl1: mgr1, ctrl2: mgr2} {
				st, ok := mgr.Store(0)
				if ok && st.IsLeader() {
					leaderCtrl = ctrl
					break
				}
			}
			if leaderCtrl != "" {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	t.Fatal("timed out waiting for RemoveVoter to succeed")
}

// TestControlServerRemoveVoterIdempotent verifies that removing a node not
// present in the Raft config is a no-op at the RPC level.
func TestControlServerRemoveVoterIdempotent(t *testing.T) {
	ctrlAddr := freeAddr(t)
	raftAddr := freeAddr(t)

	mgr := NewStratumManager("node-1", t.TempDir(), fsmFactory)
	defer mgr.Close()
	cs := NewControlServer(ctrlAddr, mgr)
	if err := cs.Start(); err != nil {
		t.Fatalf("ControlServer.Start: %v", err)
	}
	defer cs.Stop()

	if err := CallBootstrap(ctrlAddr, 1, 0, raftAddr, []DataVoter{{ID: "node-1", RaftAddr: raftAddr}}); err != nil {
		t.Fatalf("CallBootstrap: %v", err)
	}
	st, _ := mgr.Store(0)
	waitLeader(t, st)

	if err := CallRemoveVoter(ctrlAddr, 0, "nonexistent"); err != nil {
		t.Fatalf("CallRemoveVoter nonexistent: %v", err)
	}
}

// TestCallRemoveVoterConnectionError verifies that CallRemoveVoter returns an
// error when no server is listening at the target address.
func TestCallRemoveVoterConnectionError(t *testing.T) {
	err := CallRemoveVoter(freeAddr(t), 0, "node-1")
	if err == nil {
		t.Fatal("expected error when no server is listening")
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 ||
		func() bool {
			for i := 0; i <= len(s)-len(substr); i++ {
				if s[i:i+len(substr)] == substr {
					return true
				}
			}
			return false
		}())
}
