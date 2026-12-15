package worker

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// noopFSM is a minimal raft.FSM for tests.
type noopFSM struct{}

func (f *noopFSM) Apply(*raft.Log) interface{} { return nil }
func (f *noopFSM) Snapshot() (raft.FSMSnapshot, error) {
	return &noopSnapshot{}, nil
}
func (f *noopFSM) Restore(io.ReadCloser) error { return nil }

type noopSnapshot struct{}

func (s *noopSnapshot) Persist(sink raft.SnapshotSink) error { return sink.Close() }
func (s *noopSnapshot) Release()                             {}

func fsmFactory(_ int32) raft.FSM { return &noopFSM{} }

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

func waitLeader(t *testing.T, st *Stratum) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st.IsLeader() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for partition leader")
}

// TestPersistAndReadMeta verifies that localPartID and raftBind survive a
// write/read round-trip through the stratum-meta.db bucket.
func TestPersistAndReadMeta(t *testing.T) {
	dir := t.TempDir()
	st := &Stratum{
		NodeID:      "node-1",
		PartitionID: 3,
		RaftDir:     dir,
		RaftBind:    "127.0.0.1:9003",
	}
	if err := st.persistMeta(); err != nil {
		t.Fatalf("persistMeta: %v", err)
	}
	localPartID, raftBind, err := readStratumMeta(dir)
	if err != nil {
		t.Fatalf("readStratumMeta: %v", err)
	}
	if localPartID != 3 {
		t.Errorf("localPartID: got %d, want 3", localPartID)
	}
	if raftBind != "127.0.0.1:9003" {
		t.Errorf("raftBind: got %q, want %q", raftBind, "127.0.0.1:9003")
	}
}

// TestPersistMetaOverwrite verifies that calling persistMeta a second time
// overwrites the previous values cleanly.
func TestPersistMetaOverwrite(t *testing.T) {
	dir := t.TempDir()
	st := &Stratum{NodeID: "n", PartitionID: 1, RaftDir: dir, RaftBind: "127.0.0.1:9001"}
	if err := st.persistMeta(); err != nil {
		t.Fatalf("first persistMeta: %v", err)
	}
	st.PartitionID = 7
	st.RaftBind = "127.0.0.1:9007"
	if err := st.persistMeta(); err != nil {
		t.Fatalf("second persistMeta: %v", err)
	}
	localPartID, raftBind, err := readStratumMeta(dir)
	if err != nil {
		t.Fatalf("readStratumMeta: %v", err)
	}
	if localPartID != 7 {
		t.Errorf("localPartID: got %d, want 7", localPartID)
	}
	if raftBind != "127.0.0.1:9007" {
		t.Errorf("raftBind: got %q, want %q", raftBind, "127.0.0.1:9007")
	}
}

// TestReadStratumMetaMissing verifies that readStratumMeta returns an error
// when the meta file does not exist.
func TestReadStratumMetaMissing(t *testing.T) {
	_, _, err := readStratumMeta(t.TempDir())
	if err == nil {
		t.Fatal("expected error for missing stratum-meta.db")
	}
}

// TestStratumManagerRecovery is the core recovery test: bootstrap a partition,
// close the manager, create a fresh manager on the same DataDir, and verify
// the partition is re-opened without any coordinator involvement.
func TestStratumManagerRecovery(t *testing.T) {
	baseDir := t.TempDir()
	addr := freeAddr(t)

	mgr := NewStratumManager("node-1", baseDir, fsmFactory)
	alreadyBootstrapped, err := mgr.Bootstrap(1, 0, []DataVoter{{ID: "node-1", RaftAddr: addr}}, addr)
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if alreadyBootstrapped {
		t.Fatal("expected fresh bootstrap, got alreadyBootstrapped=true")
	}

	st, ok := mgr.Store(0)
	if !ok {
		t.Fatal("partition 0 not in store after bootstrap")
	}
	waitLeader(t, st)

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Fresh manager — no coordinator, no Bootstrap RPC.
	mgr2 := NewStratumManager("node-1", baseDir, fsmFactory)
	defer mgr2.Close()

	if _, ok := mgr2.Store(0); !ok {
		t.Fatal("partition 0 not recovered after restart")
	}
}

// TestStratumManagerRecoveryMultiplePartitions verifies that all partitions on
// a node are recovered, not just the first one found.
func TestStratumManagerRecoveryMultiplePartitions(t *testing.T) {
	baseDir := t.TempDir()
	addr1, addr2 := freeAddr(t), freeAddr(t)

	mgr := NewStratumManager("node-1", baseDir, fsmFactory)
	for globalID, addr := range map[int32]string{0: addr1, 1: addr2} {
		_, err := mgr.Bootstrap(globalID+1, globalID, []DataVoter{{ID: "node-1", RaftAddr: addr}}, addr)
		if err != nil {
			t.Fatalf("Bootstrap globalID=%d: %v", globalID, err)
		}
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mgr2 := NewStratumManager("node-1", baseDir, fsmFactory)
	defer mgr2.Close()

	for _, globalID := range []int32{0, 1} {
		if _, ok := mgr2.Store(globalID); !ok {
			t.Errorf("partition globalID=%d not recovered", globalID)
		}
	}
}

// TestRecoverSkipsMissingMeta verifies that a partition directory without a
// stratum-meta.db is skipped gracefully — no crash, no phantom entry.
func TestRecoverSkipsMissingMeta(t *testing.T) {
	baseDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(baseDir, "partition-5"), 0755); err != nil {
		t.Fatal(err)
	}
	mgr := NewStratumManager("node-1", baseDir, fsmFactory)
	defer mgr.Close()

	if _, ok := mgr.Store(5); ok {
		t.Fatal("expected partition-5 to be skipped, got entry in store")
	}
}

// TestRecoverIgnoresNonPartitionDirs verifies that unrelated directories under
// DataDir are not mistaken for partition directories.
func TestRecoverIgnoresNonPartitionDirs(t *testing.T) {
	baseDir := t.TempDir()
	for _, name := range []string{"snapshots", "logs", "tmp"} {
		os.MkdirAll(filepath.Join(baseDir, name), 0755)
	}
	mgr := NewStratumManager("node-1", baseDir, fsmFactory)
	defer mgr.Close()

	// No partitions should be in the store.
	for _, id := range []int32{0, 1, 2} {
		if _, ok := mgr.Store(id); ok {
			t.Errorf("unexpected partition %d in store", id)
		}
	}
}

// TestBootstrapReopensShutdownRaft verifies that Bootstrap detects a Raft in
// Shutdown state (as happens when a node applies RemoveServer(self) during
// RF scale-down) and re-opens a fresh instance instead of returning the stale
// entry. Without this fix the caller would receive alreadyBootstrapped=true
// and the partition Raft port would remain dead.
func TestBootstrapReopensShutdownRaft(t *testing.T) {
	baseDir := t.TempDir()
	addr := freeAddr(t)

	mgr := NewStratumManager("node-1", baseDir, fsmFactory)
	voters := []DataVoter{{ID: "node-1", RaftAddr: addr}}

	if _, err := mgr.Bootstrap(1, 0, voters, addr); err != nil {
		t.Fatalf("first Bootstrap: %v", err)
	}
	st, ok := mgr.Store(0)
	if !ok {
		t.Fatal("partition not in store after first Bootstrap")
	}
	waitLeader(t, st)

	// Simulate the Raft shutting itself down after applying RemoveServer(self).
	// The entry stays in the strata map (manager doesn't know it happened).
	if err := st.raft.Shutdown().Error(); err != nil {
		t.Fatalf("manual Raft shutdown: %v", err)
	}

	// Bootstrap must detect Shutdown, clean up the directory, and re-open.
	addr2 := freeAddr(t)
	alreadyBootstrapped, err := mgr.Bootstrap(1, 0, voters, addr2)
	if err != nil {
		t.Fatalf("second Bootstrap after Shutdown: %v", err)
	}
	if alreadyBootstrapped {
		t.Error("expected alreadyBootstrapped=false after Shutdown re-open, got true")
	}
	st2, ok := mgr.Store(0)
	if !ok {
		t.Fatal("partition not in store after re-Bootstrap")
	}
	if st2 == st {
		t.Error("re-Bootstrap returned the same (shutdown) Stratum pointer")
	}

	mgr.Close()
}
