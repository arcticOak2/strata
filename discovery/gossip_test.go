package discovery

import (
	"fmt"
	"net"
	"testing"
	"time"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func newGossip(t *testing.T, name, role string, port int, seeds []string, onJoin func(Member)) *Gossip {
	t.Helper()
	d, err := New(GossipConfig{
		NodeName: name,
		BindAddr: "127.0.0.1",
		BindPort: port,
		Seeds:    seeds,
		Role:     role,
		OnJoin:   onJoin,
	})
	if err != nil {
		t.Fatalf("NewGossip %s: %v", name, err)
	}
	t.Cleanup(func() { d.Shutdown() })
	return d
}

func waitMembers(t *testing.T, d *Gossip, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(d.Members()) == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("want %d members, got %d", want, len(d.Members()))
}

func TestGossipSingleNodeSeesItself(t *testing.T) {
	d := newGossip(t, "node-1", "data", freePort(t), nil, nil)

	members := d.Members()
	if len(members) != 1 {
		t.Fatalf("want 1 member, got %d", len(members))
	}
	if members[0].Name != "node-1" {
		t.Fatalf("name = %s, want node-1", members[0].Name)
	}
	if members[0].Role != "data" {
		t.Fatalf("role = %s, want data", members[0].Role)
	}
}

func TestGossipTwoNodesJoin(t *testing.T) {
	port1 := freePort(t)
	d1 := newGossip(t, "node-1", "meta", port1, nil, nil)
	seed := fmt.Sprintf("127.0.0.1:%d", port1)
	newGossip(t, "node-2", "data", freePort(t), []string{seed}, nil)

	waitMembers(t, d1, 2)
}

func TestGossipOnJoinCallbackFires(t *testing.T) {
	port1 := freePort(t)
	joined := make(chan Member, 10)
	newGossip(t, "node-meta", "meta", port1, nil, func(m Member) {
		joined <- m
	})
	seed := fmt.Sprintf("127.0.0.1:%d", port1)
	newGossip(t, "node-data", "data", freePort(t), []string{seed}, nil)

	deadline := time.After(5 * time.Second)
	for {
		select {
		case m := <-joined:
			if m.Name != "node-data" {
				continue
			}
			if m.Role != "data" {
				t.Fatalf("role = %s, want data", m.Role)
			}
			return
		case <-deadline:
			t.Fatal("OnJoin callback for node-data not called")
		}
	}
}

// TestGossipMemberMetadata verifies that RaftAddr and CtrlAddr are propagated
// correctly through memberlist metadata when a data node joins.
func TestGossipMemberMetadata(t *testing.T) {
	port1 := freePort(t)
	d1 := newGossip(t, "node-meta", "meta", port1, nil, nil)

	seed := fmt.Sprintf("127.0.0.1:%d", port1)
	d2, err := New(GossipConfig{
		NodeName: "node-data",
		BindAddr: "127.0.0.1",
		BindPort: freePort(t),
		Seeds:    []string{seed},
		Role:     "data",
		RaftPort: "9000",
		CtrlPort: "9300",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { d2.Shutdown() })

	waitMembers(t, d1, 2)

	var dataNode *Member
	for _, m := range d1.Members() {
		if m.Name == "node-data" {
			mc := m
			dataNode = &mc
			break
		}
	}
	if dataNode == nil {
		t.Fatal("node-data not found in d1 members")
	}
	if dataNode.RaftAddr == "" {
		t.Fatal("RaftAddr not propagated")
	}
	if dataNode.CtrlAddr == "" {
		t.Fatal("CtrlAddr not propagated")
	}
}

// TestGossipBothNodesSeeEachOther verifies that membership is symmetric after a join.
func TestGossipBothNodesSeeEachOther(t *testing.T) {
	port1 := freePort(t)
	d1 := newGossip(t, "node-1", "meta", port1, nil, nil)
	seed := fmt.Sprintf("127.0.0.1:%d", port1)
	d2 := newGossip(t, "node-2", "data", freePort(t), []string{seed}, nil)

	waitMembers(t, d1, 2)
	waitMembers(t, d2, 2)
}

// TestGossipEmptyNodeNameReturnsError verifies that New rejects an empty NodeName.
func TestGossipEmptyNodeNameReturnsError(t *testing.T) {
	_, err := New(GossipConfig{BindAddr: "127.0.0.1", BindPort: freePort(t)})
	if err == nil {
		t.Fatal("expected error for empty NodeName")
	}
}

// TestGossipShutdownIdempotent verifies that calling Shutdown twice does not panic
// or return an error.
func TestGossipShutdownIdempotent(t *testing.T) {
	d := newGossip(t, "node-1", "data", freePort(t), nil, nil)
	if err := d.Shutdown(); err != nil {
		t.Fatalf("first Shutdown: %v", err)
	}
	if err := d.Shutdown(); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

func TestGossipLeaveRemovesMember(t *testing.T) {
	port1 := freePort(t)
	d1 := newGossip(t, "node-1", "meta", port1, nil, nil)
	seed := fmt.Sprintf("127.0.0.1:%d", port1)
	d2 := newGossip(t, "node-2", "data", freePort(t), []string{seed}, nil)

	waitMembers(t, d1, 2)

	d2.Shutdown()

	waitMembers(t, d1, 1)
	if d1.Members()[0].Name != "node-1" {
		t.Fatalf("unexpected member after leave: %+v", d1.Members())
	}
}
