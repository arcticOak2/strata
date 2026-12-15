package coordinator

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"io"
	"sort"

	"github.com/hashicorp/raft"
)

// fsm is a type alias that lets Coordinator implement raft.FSM without exposing
// the Apply/Snapshot/Restore methods on the public Coordinator API.
type fsm Coordinator

func (f *fsm) applyCreateSpace(name string, shards, replicas int32) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.spaces[name]; ok {
		return fmt.Errorf("space %q already exists", name)
	}
	nodes := make([]Peer, 0, len(f.peers))
	for _, p := range f.peers {
		nodes = append(nodes, p)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	placement, err := assignShards(name, shards, int(replicas), nodes)
	if err != nil {
		return err
	}
	partitions, nextPartID := buildPartitions(name, shards, int(replicas), nodes, f.nextPartID)
	f.spaces[name] = Space{
		Name:       name,
		Shards:     shards,
		Replicas:   replicas,
		Placement:  placement,
		Partitions: partitions,
	}
	f.nextPartID = nextPartID
	return nil
}

func (f *fsm) applyUpdatePartition(spaceName string, partID int32, part PartitionState) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	sm, ok := f.spaces[spaceName]
	if !ok {
		return fmt.Errorf("space %q not found", spaceName)
	}
	if sm.Partitions == nil {
		sm.Partitions = make(map[int32]PartitionState)
	}
	sm.Partitions[partID] = part
	f.spaces[spaceName] = sm
	return nil
}

func (f *fsm) applyDeleteSpace(key string) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.spaces[key]; !ok {
		return fmt.Errorf("space %q not found", key)
	}
	delete(f.spaces, key)
	return nil
}

func (f *fsm) applyCreateNode(n Peer) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.peers[n.ID] = n
	return nil
}

func (f *fsm) applyRemoveNode(id string) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.peers, id)
	return nil
}

func (f *fsm) applyUpdateSpaceReplicas(name string, replicas int32) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	sp, ok := f.spaces[name]
	if !ok {
		return fmt.Errorf("space %q not found", name)
	}
	sp.Replicas = replicas
	f.spaces[name] = sp
	return nil
}

func (f *fsm) applyRemoveNodeFromPartitions(nodeID string) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	for name, sp := range f.spaces {
		changed := false
		for partID, part := range sp.Partitions {
			if !partHasVoter(part.Voters, nodeID) {
				continue
			}
			updated := part
			updated.Voters = removeStr(part.Voters, nodeID)
			delete(updated.RaftAddrs, nodeID)
			delete(updated.CtrlAddrs, nodeID)
			updated.Bootstrapped = false // quorum shrank; re-bootstrap will re-form the group
			if updated.LeaderID == nodeID {
				updated.LeaderID = "" // stale leader cache; routing will fall back to live voter
			}
			if sp.Partitions == nil {
				sp.Partitions = make(map[int32]PartitionState)
			}
			sp.Partitions[partID] = updated
			changed = true
		}
		if changed {
			f.spaces[name] = sp
		}
	}
	return nil
}

func partHasVoter(voters []string, id string) bool {
	for _, v := range voters {
		if v == id {
			return true
		}
	}
	return false
}

func removeStr(s []string, v string) []string {
	out := s[:0:len(s)]
	for _, x := range s {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}

func (f *fsm) Apply(l *raft.Log) interface{} {
	var c command
	if err := gob.NewDecoder(bytes.NewReader(l.Data)).Decode(&c); err != nil {
		panic(fmt.Sprintf("failed to decode command: %s", err.Error()))
	}

	switch c.Op {
	case "create":
		return f.applyCreateSpace(c.Space, c.Shards, c.Replicas)
	case "delete":
		return f.applyDeleteSpace(c.Space)
	case "create_node":
		return f.applyCreateNode(c.Node)
	case "remove_node":
		return f.applyRemoveNode(c.Node.ID)
	case "remove_node_from_partitions":
		return f.applyRemoveNodeFromPartitions(c.Node.ID)
	case "update_partition":
		return f.applyUpdatePartition(c.SpaceName, c.PartID, c.Part)
	case "update_space_replicas":
		return f.applyUpdateSpaceReplicas(c.Space, c.Replicas)
	default:
		panic(fmt.Sprintf("unrecognized command op: %s", c.Op))
	}
}

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(persistedState{Nodes: f.peers, Spaces: f.spaces, NextPartID: f.nextPartID}); err != nil {
		return nil, err
	}
	return &fsmSnapshot{data: buf.Bytes()}, nil
}

func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()

	var snap persistedState
	if err := gob.NewDecoder(rc).Decode(&snap); err != nil {
		return err
	}
	if snap.Spaces == nil {
		snap.Spaces = make(map[string]Space)
	}
	if snap.Nodes == nil {
		snap.Nodes = make(map[string]Peer)
	}
	f.mu.Lock()
	f.spaces = snap.Spaces
	f.peers = snap.Nodes
	f.nextPartID = snap.NextPartID
	f.mu.Unlock()
	return nil
}

type fsmSnapshot struct {
	data []byte
}

func (f *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		if _, err := sink.Write(f.data); err != nil {
			return err
		}
		return sink.Close()
	}()
	if err != nil {
		sink.Cancel()
	}
	return err
}

func (f *fsmSnapshot) Release() {}
