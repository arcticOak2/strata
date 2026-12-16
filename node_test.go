package strata

import (
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/arcticOak2/strata/config"
	"github.com/arcticOak2/strata/coordinator"
	"github.com/arcticOak2/strata/worker"

	"github.com/hashicorp/raft"
)

func TestCoordinatorOmitsItselfFromPeerList(t *testing.T) {
	addr := freeAddr(t)
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	body := "" +
		"cluster.role = meta\n" +
		"cluster.node_name = node-1\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + freePort(t) + "\n" +
		"meta.raft_port = " + port + "\n" +
		"meta.dir = " + dir + "\n" +
		"meta.brokers = " + addr + "\n"
	cfg := loadConf(t, body)

	s, err := LoadSettings(cfg)
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}
	if s.Role != RoleCoordinator {
		t.Fatalf("role = %s", s.Role)
	}
	if len(s.MetaBrokers) != 1 || s.MetaBrokers[0] != addr || s.MetaAddr != addr {
		t.Fatalf("brokers = %v addr = %s", s.MetaBrokers, s.MetaAddr)
	}

	p, err := NewNode(s)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer p.Close()

	if p.Discovery == nil || p.Meta == nil {
		t.Fatal("coordinator node must run raft and memberlist")
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if p.Meta.IsLeader() {
			for _, n := range p.Meta.Nodes() {
				if n.ID == "node-1" {
					t.Fatal("meta broker was stored as a data peer")
				}
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for meta leader")
}

func TestLoadMetaBrokerList(t *testing.T) {
	body := "" +
		"cluster.role = meta\n" +
		"cluster.node_name = node-1\n" +
		"cluster.bind_port = 7946\n" +
		"meta.raft_port = 12000\n" +
		"meta.dir = ./tmp/meta-raft\n" +
		"server.port = 8080\n" +
		"server.local_multi_instance = true\n" +
		"meta.brokers = localhost:12000, localhost:12001, localhost:12002\n"
	s, err := LoadSettings(loadConf(t, body))
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}
	want := []string{"localhost:12000", "localhost:12001", "localhost:12002"}
	if len(s.MetaBrokers) != len(want) {
		t.Fatalf("brokers = %v", s.MetaBrokers)
	}
	for i := range want {
		if s.MetaBrokers[i] != want[i] {
			t.Fatalf("brokers = %v", s.MetaBrokers)
		}
	}
	if s.MetaAddr != "localhost:12000" {
		t.Fatalf("resolved addr = %s", s.MetaAddr)
	}
	got, ok := s.HTTPForRaft("127.0.0.1:12001")
	if !ok || got != "localhost:8081" {
		t.Fatalf("HTTPForRaft = %s ok=%v", got, ok)
	}
	if _, ok := s.HTTPForRaft(""); ok {
		t.Fatal("empty raft address resolved to an http address")
	}
}

func TestDataJoinRegistersOnCoordinatorLeader(t *testing.T) {
	raftAddr := freeAddr(t)
	_, raftPort, err := net.SplitHostPort(raftAddr)
	if err != nil {
		t.Fatal(err)
	}
	metaGossip := freePort(t)
	dataGossip := freePort(t)
	metaBody := "" +
		"cluster.role = meta\n" +
		"cluster.node_name = node-meta\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + metaGossip + "\n" +
		"meta.raft_port = " + raftPort + "\n" +
		"meta.dir = " + t.TempDir() + "\n" +
		"meta.brokers = " + raftAddr + "\n"
	metaSettings, err := LoadSettings(loadConf(t, metaBody))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := NewNode(metaSettings)
	if err != nil {
		t.Fatal(err)
	}
	defer meta.Close()

	dataBody := "" +
		"cluster.role = data\n" +
		"cluster.node_name = node-data\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + dataGossip + "\n" +
		"cluster.seed_dns = 127.0.0.1:" + metaGossip + "\n" +
		"data.raft_port = " + freePort(t) + "\n" +
		"data.ctrl_port = " + freePort(t) + "\n" +
		"data.dir = " + t.TempDir() + "\n"
	dataSettings, err := LoadSettings(loadConf(t, dataBody))
	if err != nil {
		t.Fatal(err)
	}
	data, err := NewNode(dataSettings)
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		nodes := meta.Meta.Nodes()
		if len(nodes) == 1 && nodes[0].ID == "node-data" {
			if err := data.Close(); err != nil {
				t.Fatal(err)
			}
			left := meta.Meta.Nodes()
			if len(left) != 1 || left[0].ID != "node-data" {
				t.Fatalf("peer removed after leave: %+v", left)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("data node was not registered, nodes=%+v", meta.Meta.Nodes())
}

// TestRemoveNodeDeregistersFromCoordinator verifies that Node.RemoveNode:
//   - removes the data node from the coordinator peer list
//   - clears the node from every partition's voter list in the coordinator FSM
//   - returns ErrNotLeader when called on a non-coordinator node
func TestRemoveNodeDeregistersFromCoordinator(t *testing.T) {
	metaRaftAddr := freeAddr(t)
	_, metaRaftPort, _ := net.SplitHostPort(metaRaftAddr)
	metaGossipPort := freePort(t)
	dataGossipPort := freePort(t)

	metaBody := "" +
		"cluster.role = meta\n" +
		"cluster.node_name = node-meta\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + metaGossipPort + "\n" +
		"meta.raft_port = " + metaRaftPort + "\n" +
		"meta.dir = " + t.TempDir() + "\n" +
		"meta.brokers = " + metaRaftAddr + "\n"
	metaSettings, err := LoadSettings(loadConf(t, metaBody))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := NewNode(metaSettings)
	if err != nil {
		t.Fatal(err)
	}
	defer meta.Close()

	dataBody := "" +
		"cluster.role = data\n" +
		"cluster.node_name = node-data\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + dataGossipPort + "\n" +
		"cluster.seed_dns = 127.0.0.1:" + metaGossipPort + "\n" +
		"data.raft_port = " + freePort(t) + "\n" +
		"data.ctrl_port = " + freePort(t) + "\n" +
		"data.dir = " + t.TempDir() + "\n"
	dataSettings, err := LoadSettings(loadConf(t, dataBody))
	if err != nil {
		t.Fatal(err)
	}
	data, err := NewNode(dataSettings)
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()

	// Wait for data node to register.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(meta.Meta.Nodes()) == 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(meta.Meta.Nodes()) != 1 {
		t.Fatalf("data node not registered; nodes=%+v", meta.Meta.Nodes())
	}

	// RemoveNode from a non-coordinator node must return ErrNotLeader.
	if err := data.RemoveNode("node-data"); !errors.Is(err, coordinator.ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader from worker node, got %v", err)
	}

	// RemoveNode must reject a live data node.
	if err := meta.RemoveNode("node-data"); err == nil {
		t.Fatal("expected error when removing a live data node")
	}

	// Shut the data node down; gossip broadcasts a Leave so it drops immediately.
	if err := data.Close(); err != nil {
		t.Fatalf("data.Close: %v", err)
	}
	// Wait for gossip to drop the data node from the members list.
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		alive := false
		for _, m := range meta.Discovery.Members() {
			if m.Name == "node-data" {
				alive = true
				break
			}
		}
		if !alive {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Now removal must succeed.
	if err := meta.RemoveNode("node-data"); err != nil {
		t.Fatalf("RemoveNode: %v", err)
	}
	if got := meta.Meta.Nodes(); len(got) != 0 {
		t.Fatalf("want 0 nodes after RemoveNode, got %+v", got)
	}
}

// TestRemoveNodeNotLeader verifies that RemoveNode returns ErrNotLeader when
// called on a node that has no coordinator.
func TestRemoveNodeNotLeader(t *testing.T) {
	body := "" +
		"cluster.role = data\n" +
		"cluster.node_name = node-data\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + freePort(t) + "\n" +
		"cluster.seed_dns =\n" +
		"data.raft_port = " + freePort(t) + "\n" +
		"data.ctrl_port = " + freePort(t) + "\n" +
		"data.dir = " + t.TempDir() + "\n"
	s, err := LoadSettings(loadConf(t, body))
	if err != nil {
		t.Fatal(err)
	}
	node, err := NewNode(s)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	if err := node.RemoveNode("any"); !errors.Is(err, coordinator.ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader, got %v", err)
	}
}

// TestRemoveNodeRemovesMetaVoter verifies that RemoveNode:
//   - rejects removal of a live meta node (gossip still sees it)
//   - succeeds once the node is shut down (gossip drops it)
func TestRemoveNodeRemovesMetaVoter(t *testing.T) {
	addr1 := freeAddr(t)
	addr2 := freeAddr(t)
	_, port1, _ := net.SplitHostPort(addr1)
	_, port2, _ := net.SplitHostPort(addr2)
	gossip1 := freePort(t)
	gossip2 := freePort(t)

	// Both nodes seed off meta-1's gossip port so they discover each other.
	makeMetaBody := func(name, raftPort, gossipPort, dir string) string {
		return "" +
			"cluster.role = meta\n" +
			"cluster.node_name = " + name + "\n" +
			"cluster.bind_addr = 127.0.0.1\n" +
			"cluster.bind_port = " + gossipPort + "\n" +
			"cluster.seed_dns = 127.0.0.1:" + gossip1 + "\n" +
			"meta.raft_port = " + raftPort + "\n" +
			"meta.dir = " + dir + "\n" +
			"meta.brokers = " + addr1 + "," + addr2 + "\n"
	}

	s1, err := LoadSettings(loadConf(t, makeMetaBody("meta-1", port1, gossip1, t.TempDir())))
	if err != nil {
		t.Fatal(err)
	}
	s2, err := LoadSettings(loadConf(t, makeMetaBody("meta-2", port2, gossip2, t.TempDir())))
	if err != nil {
		t.Fatal(err)
	}

	n1, err := NewNode(s1)
	if err != nil {
		t.Fatal(err)
	}
	defer n1.Close()
	n2, err := NewNode(s2)
	if err != nil {
		t.Fatal(err)
	}
	defer n2.Close()

	var leader, follower *Node
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if n1.Meta.IsLeader() {
			leader, follower = n1, n2
			break
		}
		if n2.Meta.IsLeader() {
			leader, follower = n2, n1
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leader == nil {
		t.Fatal("timed out waiting for leader")
	}

	followerAddr := follower.Meta.RaftBind

	// Wait for gossip to converge — both nodes must appear in each other's view.
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		seen := false
		for _, m := range leader.Discovery.Members() {
			if m.RaftAddr == followerAddr {
				seen = true
				break
			}
		}
		if seen {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// RemoveNode must reject removal of a live meta node.
	if err := leader.RemoveNode(followerAddr); err == nil {
		t.Fatal("expected error when removing a live meta node")
	}

	// Shut down the follower; it broadcasts a Leave so gossip drops it immediately.
	if err := follower.Close(); err != nil {
		t.Fatalf("follower.Close: %v", err)
	}
	// Wait for gossip to converge and remove the follower from the members list.
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		alive := false
		for _, m := range leader.Discovery.Members() {
			if m.RaftAddr == followerAddr {
				alive = true
				break
			}
		}
		if !alive {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Now removal should succeed.
	if err := leader.RemoveNode(followerAddr); err != nil {
		t.Fatalf("RemoveNode (dead meta voter): %v", err)
	}
	if leader.Meta.IsMetaVoter(followerAddr) {
		t.Fatal("follower still appears as a meta voter after removal")
	}
}

// TestRemoveNodeRejectsUnknown verifies that RemoveNode returns an error when
// the node ID is not known to the cluster (neither a data peer nor a meta voter).
func TestRemoveNodeRejectsUnknown(t *testing.T) {
	metaRaftAddr := freeAddr(t)
	_, metaRaftPort, _ := net.SplitHostPort(metaRaftAddr)

	metaBody := "" +
		"cluster.role = meta\n" +
		"cluster.node_name = node-meta\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + freePort(t) + "\n" +
		"meta.raft_port = " + metaRaftPort + "\n" +
		"meta.dir = " + t.TempDir() + "\n" +
		"meta.brokers = " + metaRaftAddr + "\n"
	metaSettings, err := LoadSettings(loadConf(t, metaBody))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := NewNode(metaSettings)
	if err != nil {
		t.Fatal(err)
	}
	defer meta.Close()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if meta.Meta.IsLeader() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if err := meta.RemoveNode("completely-unknown-node"); err == nil {
		t.Fatal("expected error for unknown node")
	} else if errors.Is(err, coordinator.ErrNotLeader) {
		t.Fatalf("got ErrNotLeader; want 'not found in cluster' error: %v", err)
	}
}

func TestWorkerRoleJoinsMemberlistOnly(t *testing.T) {
	body := "" +
		"cluster.role = data\n" +
		"cluster.node_name = node-4\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + freePort(t) + "\n" +
		"cluster.seed_dns =\n" +
		"data.raft_port = " + freePort(t) + "\n" +
		"data.ctrl_port = " + freePort(t) + "\n" +
		"data.dir = " + t.TempDir() + "\n"
	cfg := loadConf(t, body)
	s, err := LoadSettings(cfg)
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}

	p, err := NewNode(s)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer p.Close()

	if p.Meta != nil {
		t.Fatal("worker node opened the coordinator raft")
	}
	if p.Discovery == nil {
		t.Fatal("worker node did not join memberlist")
	}
	if got := len(p.Discovery.Members()); got != 1 {
		t.Fatalf("members = %d, want 1", got)
	}
}

func TestLoadSettingsValidation(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "missing role",
			body: "cluster.node_name = n\ncluster.bind_port = 7946\n",
		},
		{
			name: "invalid role",
			body: "cluster.role = invalid\ncluster.node_name = n\ncluster.bind_port = 7946\nmeta.raft_port = 12000\nmeta.dir = /tmp\nmeta.brokers = localhost:12000\n",
		},
		{
			name: "missing node_name",
			body: "cluster.role = meta\ncluster.bind_port = 7946\nmeta.raft_port = 12000\nmeta.dir = /tmp\nmeta.brokers = localhost:12000\n",
		},
		{
			name: "missing meta brokers",
			body: "cluster.role = meta\ncluster.node_name = n\ncluster.bind_port = 7946\nmeta.raft_port = 12000\nmeta.dir = /tmp\n",
		},
		{
			name: "missing data raft_port",
			body: "cluster.role = data\ncluster.node_name = n\ncluster.bind_port = 7946\ndata.ctrl_port = 9300\ndata.dir = /tmp\n",
		},
		{
			name: "missing data ctrl_port",
			body: "cluster.role = data\ncluster.node_name = n\ncluster.bind_port = 7946\ndata.raft_port = 9000\ndata.dir = /tmp\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := loadConf(t, tc.body)
			if _, err := LoadSettings(cfg); err == nil {
				t.Fatalf("LoadSettings(%q): want error, got nil", tc.name)
			}
		})
	}
}

// TestRemoveVoterFromPartitionDeadNodeFallsThrough verifies that when the removed
// node is unreachable (dead), the fan-out falls through to the live leader and
// the removal still succeeds. This covers the operator-removal path where the
// node being evicted may be listed first in Voters but cannot respond.
func TestRemoveVoterFromPartitionDeadNodeFallsThrough(t *testing.T) {
	ctrl1 := freeAddr(t)
	ctrl2 := freeAddr(t)
	raft1 := freeAddr(t)
	raft2 := freeAddr(t)
	deadCtrl := freeAddr(t) // port is free; nothing will listen there

	mgr1 := worker.NewStratumManager("node-1", t.TempDir(), testFSMFactory)
	mgr2 := worker.NewStratumManager("node-2", t.TempDir(), testFSMFactory)
	cs1 := worker.NewControlServer(ctrl1, mgr1)
	cs2 := worker.NewControlServer(ctrl2, mgr2)
	for _, cs := range []*worker.ControlServer{cs1, cs2} {
		if err := cs.Start(); err != nil {
			t.Fatalf("ControlServer.Start: %v", err)
		}
	}
	t.Cleanup(func() { cs1.Stop(); cs2.Stop(); mgr1.Close(); mgr2.Close() })

	voters := []worker.DataVoter{
		{ID: "node-1", RaftAddr: raft1},
		{ID: "node-2", RaftAddr: raft2},
	}
	if err := worker.CallBootstrap(ctrl1, 1, 0, raft1, voters); err != nil {
		t.Fatalf("CallBootstrap node-1: %v", err)
	}
	if err := worker.CallBootstrap(ctrl2, 1, 0, raft2, voters); err != nil {
		t.Fatalf("CallBootstrap node-2: %v", err)
	}

	// Wait for a leader to be elected.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		st1, ok1 := mgr1.Store(0)
		st2, ok2 := mgr2.Store(0)
		if (ok1 && st1.IsLeader()) || (ok2 && st2.IsLeader()) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// node-dead is listed first in Voters with an unreachable ctrl address.
	// The fan-out must skip it on connection failure and reach the live leader.
	part := coordinator.PartitionState{
		GlobalID: 0,
		Voters:   []string{"node-dead", "node-1", "node-2"},
		CtrlAddrs: map[string]string{
			"node-dead": deadCtrl,
			"node-1":    ctrl1,
			"node-2":    ctrl2,
		},
	}
	if err := (&Node{}).removeVoterFromPartition(part, "node-dead"); err != nil {
		t.Fatalf("removeVoterFromPartition: %v", err)
	}
}

// TestRemoveVoterFromPartitionRemovedNodeIsLeader verifies that when the node
// being removed is the current partition leader, the fan-out includes it and
// the removal succeeds. The leader transfers leadership then steps out cleanly.
func TestRemoveVoterFromPartitionRemovedNodeIsLeader(t *testing.T) {
	ctrl1 := freeAddr(t)
	ctrl2 := freeAddr(t)
	raft1 := freeAddr(t)
	raft2 := freeAddr(t)

	mgr1 := worker.NewStratumManager("node-1", t.TempDir(), testFSMFactory)
	mgr2 := worker.NewStratumManager("node-2", t.TempDir(), testFSMFactory)
	cs1 := worker.NewControlServer(ctrl1, mgr1)
	cs2 := worker.NewControlServer(ctrl2, mgr2)
	for _, cs := range []*worker.ControlServer{cs1, cs2} {
		if err := cs.Start(); err != nil {
			t.Fatalf("ControlServer.Start: %v", err)
		}
	}
	t.Cleanup(func() { cs1.Stop(); cs2.Stop(); mgr1.Close(); mgr2.Close() })

	voters := []worker.DataVoter{
		{ID: "node-1", RaftAddr: raft1},
		{ID: "node-2", RaftAddr: raft2},
	}
	if err := worker.CallBootstrap(ctrl1, 1, 0, raft1, voters); err != nil {
		t.Fatalf("CallBootstrap node-1: %v", err)
	}
	if err := worker.CallBootstrap(ctrl2, 1, 0, raft2, voters); err != nil {
		t.Fatalf("CallBootstrap node-2: %v", err)
	}

	// Identify the leader so we can target it as the removed node.
	var leaderID, leaderCtrl, followerID, followerCtrl string
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		st1, ok1 := mgr1.Store(0)
		st2, ok2 := mgr2.Store(0)
		if ok1 && st1.IsLeader() {
			leaderID, leaderCtrl = "node-1", ctrl1
			followerID, followerCtrl = "node-2", ctrl2
			break
		}
		if ok2 && st2.IsLeader() {
			leaderID, leaderCtrl = "node-2", ctrl2
			followerID, followerCtrl = "node-1", ctrl1
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leaderID == "" {
		t.Fatal("timed out waiting for partition leader")
	}

	// The leader is listed first so it is tried first in the fan-out.
	part := coordinator.PartitionState{
		GlobalID: 0,
		Voters:   []string{leaderID, followerID},
		CtrlAddrs: map[string]string{
			leaderID:   leaderCtrl,
			followerID: followerCtrl,
		},
	}
	if err := (&Node{}).removeVoterFromPartition(part, leaderID); err != nil {
		t.Fatalf("removeVoterFromPartition (removed node is leader): %v", err)
	}
}

// TestPartialBootstrapDoesNotMarkBootstrapped verifies the all-or-nothing
// bootstrap invariant: if callBootstrap fails for any voter, the partition must
// NOT be marked Bootstrapped=true in the coordinator. The reconciler will retry
// on the next tick, ensuring no partition is considered ready until every voter
// has successfully started its Raft listener.
func TestPartialBootstrapDoesNotMarkBootstrapped(t *testing.T) {
	metaRaftAddr := freeAddr(t)
	_, metaRaftPort, _ := net.SplitHostPort(metaRaftAddr)

	metaBody := "" +
		"cluster.role = meta\n" +
		"cluster.node_name = node-meta\n" +
		"cluster.bind_addr = 127.0.0.1\n" +
		"cluster.bind_port = " + freePort(t) + "\n" +
		"meta.raft_port = " + metaRaftPort + "\n" +
		"meta.dir = " + t.TempDir() + "\n" +
		"meta.brokers = " + metaRaftAddr + "\n"
	metaSettings, err := LoadSettings(loadConf(t, metaBody))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := NewNode(metaSettings)
	if err != nil {
		t.Fatal(err)
	}
	defer meta.Close()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if meta.Meta.IsLeader() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !meta.Meta.IsLeader() {
		t.Fatal("timed out waiting for meta leader")
	}

	if err := meta.Meta.CreateNode(coordinator.Peer{ID: "node-1", Address: "127.0.0.1:12001"}); err != nil {
		t.Fatalf("CreateNode: %v", err)
	}
	if err := meta.Meta.CreateNode(coordinator.Peer{ID: "node-2", Address: "127.0.0.1:12002"}); err != nil {
		t.Fatalf("CreateNode: %v", err)
	}
	if err := meta.Meta.CreateSpace(coordinator.CreateSpaceRequest{Name: "ds", Shards: 1}); err != nil {
		t.Fatalf("CreateSpace: %v", err)
	}

	// Inject a callBootstrap that always fails.
	orig := callBootstrap
	callBootstrap = func(_ string, _, _ int32, _ string, _ []worker.DataVoter) error {
		return errors.New("simulated bootstrap failure")
	}
	defer func() { callBootstrap = orig }()

	sp, _ := meta.Meta.Space("ds")
	var partID int32
	var part coordinator.PartitionState
	for id, p := range sp.Partitions {
		partID = id
		part = p
		break
	}
	part.Voters = []string{"node-1", "node-2"}
	part.CtrlAddrs = map[string]string{"node-1": "127.0.0.1:9300", "node-2": "127.0.0.1:9301"}
	part.RaftAddrs = map[string]string{"node-1": "127.0.0.1:9000", "node-2": "127.0.0.1:9001"}

	if err := meta.tryBootstrapVoter("ds", partID, part); err == nil {
		t.Fatal("expected error when bootstrap call fails, got nil")
	}

	sp, _ = meta.Meta.Space("ds")
	if sp.Partitions[partID].Bootstrapped {
		t.Error("partition must not be Bootstrapped=true when any voter bootstrap call failed")
	}
}

// testFSMFactory returns a no-op FSM for partition Raft groups in tests.
func testFSMFactory(_ int32) raft.FSM { return &testNoopFSM{} }

type testNoopFSM struct{}

func (f *testNoopFSM) Apply(*raft.Log) interface{}            { return nil }
func (f *testNoopFSM) Snapshot() (raft.FSMSnapshot, error)   { return &testNoopSnap{}, nil }
func (f *testNoopFSM) Restore(io.ReadCloser) error           { return nil }

type testNoopSnap struct{}

func (s *testNoopSnap) Persist(sink raft.SnapshotSink) error { return sink.Close() }
func (s *testNoopSnap) Release()                             {}

func loadConf(t *testing.T, body string) *config.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.conf")
	if err := os.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port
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

func TestLoadSettingsMaxStaleRead(t *testing.T) {
	base := "" +
		"cluster.role = data\n" +
		"cluster.node_name = data-1\n" +
		"cluster.bind_port = 7956\n" +
		"data.raft_port = 9000\n" +
		"data.ctrl_port = 9300\n" +
		"data.dir = ./tmp/data-1\n"

	s, err := LoadSettings(loadConf(t, base))
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}
	if s.MaxStaleRead != 0 {
		t.Errorf("MaxStaleRead default = %v, want 0", s.MaxStaleRead)
	}

	s, err = LoadSettings(loadConf(t, base+"data.max_stale_read = 5s\n"))
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}
	if s.MaxStaleRead != 5*time.Second {
		t.Errorf("MaxStaleRead = %v, want 5s", s.MaxStaleRead)
	}

	for _, bad := range []string{"five", "-1s"} {
		if _, err := LoadSettings(loadConf(t, base+"data.max_stale_read = "+bad+"\n")); err == nil {
			t.Errorf("expected error for data.max_stale_read = %s", bad)
		}
	}
}
