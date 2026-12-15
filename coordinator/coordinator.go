package coordinator

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"hash/fnv"

	"github.com/arcticOak2/strata/metrics"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// ErrNotLeader is returned to callers whenever a write is attempted on a node
// that is not the current Raft leader.
var ErrNotLeader = errors.New("strata: not leader")

const (
	retainSnapshotCount    = 2
	raftTimeout            = 10 * time.Second
	defaultReplicasPerShard = 3
)

func init() {
	gob.Register(PartitionState{})
	gob.Register(map[int32]PartitionState{})
	gob.Register(map[string]string{})
}

// CreateSpaceRequest carries the user-supplied parameters for a new space.
type CreateSpaceRequest struct {
	Name     string `json:"name"`
	Shards   int32  `json:"shards"`
	Replicas int32  `json:"replicas"` // defaults to 3 if zero or unset
}

// Placement records which data nodes are responsible for one shard.
type Placement struct {
	Leader   string   `json:"leader"`
	Replicas []string `json:"replicas"`
}

// Space is the full committed record for a space stored in the Raft FSM.
type Space struct {
	Name       string                   `json:"name"`
	Shards     int32                    `json:"shards"`
	Replicas   int32                    `json:"replicas"`   // replication factor per shard
	Placement  map[int32]Placement      `json:"placement"`  // shard index is 1-based
	Partitions map[int32]PartitionState `json:"partitions"` // shard index is 1-based
}

// Peer is a data node's stable identity as recorded in the Coordinator.
type Peer struct {
	ID       string `json:"id"`
	Address  string `json:"address"`
	RaftAddr string `json:"raftAddr"`
	CtrlAddr string `json:"ctrlAddr"`
}

// PartitionState tracks the data Raft group state for one shard.
// GlobalID is an int32, supporting up to ~2 billion total partitions across all spaces.
type PartitionState struct {
	GlobalID     int32             `json:"globalId"`
	Bootstrapped bool              `json:"bootstrapped"`
	Voters       []string          `json:"voters"`
	RaftAddrs    map[string]string `json:"raftAddrs"`
	CtrlAddrs    map[string]string `json:"ctrlAddrs"`
	LeaderID     string            `json:"leaderId"`
}

// TopologyView describes the current Raft topology as observed by this node.
type TopologyView struct {
	Me        Peer   `json:"me"`
	Leader    Peer   `json:"leader"`
	Followers []Peer `json:"followers"`
}

// command is a single entry written to the Raft log.
type command struct {
	Op        string
	Space     string
	Meta      Space
	Node      Peer
	SpaceName string
	PartID    int32
	Part      PartitionState
	// Shards and Replicas carry the create-space intent.
	// Partition IDs are assigned inside the FSM to avoid GlobalID collisions
	// when two CreateSpace calls are committed concurrently for different spaces.
	Shards   int32
	Replicas int32
}

// persistedState is the structure serialized into a Raft snapshot.
type persistedState struct {
	Nodes      map[string]Peer
	Spaces     map[string]Space
	NextPartID int32 // monotonically increasing; assigned as GlobalID to each new partition so IDs never collide across spaces
}

// Coordinator is the replicated control-plane store that runs on every coordinator-role node.
type Coordinator struct {
	RaftDir  string
	RaftBind string

	spaces     map[string]Space
	peers      map[string]Peer
	nextPartID int32

	raft *raft.Raft
	bolt *raftboltdb.BoltStore
	log  *log.Logger
	mu   sync.Mutex
}

// NewCoordinator returns an empty, unconfigured Coordinator.
func NewCoordinator() *Coordinator {
	return &Coordinator{
		spaces: make(map[string]Space),
		peers:  make(map[string]Peer),
		log:    log.New(os.Stderr, "[meta] ", log.LstdFlags),
	}
}

// OpenCluster joins this node to the multi-node coordinator Raft quorum described by brokers.
func (s *Coordinator) OpenCluster(brokers []string) error {
	if s.RaftBind == "" {
		return fmt.Errorf("meta addr is required")
	}
	if len(brokers) == 0 {
		return fmt.Errorf("meta.brokers is required")
	}
	found := false
	for _, b := range brokers {
		if _, _, err := net.SplitHostPort(b); err != nil {
			return fmt.Errorf("meta broker %q: %w", b, err)
		}
		if b == s.RaftBind {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("meta addr %s is not in meta.brokers", s.RaftBind)
	}
	return s.open(s.RaftBind, brokers)
}

func (s *Coordinator) open(localID string, brokers []string) error {
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(localID)

	addr, err := net.ResolveTCPAddr("tcp", s.RaftBind)
	if err != nil {
		return err
	}
	transport, err := raft.NewTCPTransport(s.RaftBind, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return err
	}

	snapshots, err := raft.NewFileSnapshotStore(s.RaftDir, retainSnapshotCount, os.Stderr)
	if err != nil {
		return fmt.Errorf("file snapshot store: %s", err)
	}

	boltDB, err := raftboltdb.New(raftboltdb.Options{
		Path: filepath.Join(s.RaftDir, "raft.db"),
	})
	if err != nil {
		return fmt.Errorf("new bbolt store: %s", err)
	}

	ra, err := raft.NewRaft(config, (*fsm)(s), boltDB, boltDB, snapshots, transport)
	if err != nil {
		boltDB.Close()
		return fmt.Errorf("new raft: %s", err)
	}
	s.raft = ra
	s.bolt = boltDB

	var servers []raft.Server
	if len(brokers) > 0 && brokers[0] == localID {
		servers = make([]raft.Server, len(brokers))
		for i, b := range brokers {
			servers[i] = raft.Server{
				ID:      raft.ServerID(b),
				Address: raft.ServerAddress(b),
			}
		}
	}
	if len(servers) > 0 {
		configuration := raft.Configuration{Servers: servers}
		if err := ra.BootstrapCluster(configuration).Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			return fmt.Errorf("bootstrap cluster: %w", err)
		}
	}

	return nil
}

// Close shuts Raft down gracefully and releases the BoltDB file handle.
func (s *Coordinator) Close() error {
	var err error
	if s.raft != nil {
		err = s.raft.Shutdown().Error()
	}
	if s.bolt != nil {
		if cerr := s.bolt.Close(); err == nil {
			err = cerr
		}
	}
	return err
}

// CreateNode registers or updates a data peer.
func (s *Coordinator) CreateNode(n Peer) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	if n.ID == "" || n.Address == "" {
		return fmt.Errorf("node id and address are required")
	}
	s.mu.Lock()
	existing, exists := s.peers[n.ID]
	s.mu.Unlock()
	if exists && existing == n {
		return nil
	}
	if err := s.apply(command{Op: "create_node", Node: n}); err != nil {
		return err
	}
	s.log.Printf("registered data node %s at %s", n.ID, n.Address)
	return nil
}

// Nodes returns a stable-sorted snapshot of all registered data peers.
func (s *Coordinator) Nodes() []Peer {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Peer, 0, len(s.peers))
	for _, n := range s.peers {
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// HasDataNode reports whether id belongs to a registered data node.
// Meta nodes are never added to this peer map, only data nodes are.
func (s *Coordinator) HasDataNode(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.peers[id]
	return ok
}

// IsMetaVoter reports whether id is currently listed as a voter in the
// coordinator Raft configuration.
func (s *Coordinator) IsMetaVoter(id string) bool {
	if s.raft == nil {
		return false
	}
	cfg := s.raft.GetConfiguration()
	if cfg.Error() != nil {
		return false
	}
	for _, srv := range cfg.Configuration().Servers {
		if string(srv.ID) == id {
			return true
		}
	}
	return false
}

// CreateSpace commits a create-space intent to the Raft log. Partition IDs are
// assigned inside the FSM apply to prevent GlobalID collisions when two spaces
// are created concurrently.
func (s *Coordinator) CreateSpace(p CreateSpaceRequest) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	if p.Name == "" {
		return fmt.Errorf("space name is required")
	}
	if p.Shards < 1 {
		return fmt.Errorf("shard count must be >= 1")
	}
	if p.Replicas < 0 {
		return fmt.Errorf("replicas must be >= 1")
	}
	if p.Replicas == 0 {
		p.Replicas = defaultReplicasPerShard
	}

	s.mu.Lock()
	_, exists := s.spaces[p.Name]
	s.mu.Unlock()
	if exists {
		return fmt.Errorf("space %q already exists", p.Name)
	}

	if err := s.apply(command{Op: "create", Space: p.Name, Shards: p.Shards, Replicas: p.Replicas}); err != nil {
		return err
	}
	s.log.Printf("created space %s with %d shards", p.Name, p.Shards)
	return nil
}

// DeleteSpace removes a committed space from the Raft state machine.
func (s *Coordinator) DeleteSpace(name string) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	if name == "" {
		return fmt.Errorf("space name is required")
	}

	s.mu.Lock()
	_, exists := s.spaces[name]
	s.mu.Unlock()
	if !exists {
		return fmt.Errorf("space %q not found", name)
	}

	if err := s.apply(command{Op: "delete", Space: name}); err != nil {
		return err
	}
	s.log.Printf("deleted space %s", name)
	return nil
}

// UpdateSpaceReplicas changes the replication factor for an existing space.
// The reconcile loop will add or remove partition voters on the next tick to
// converge on the new target.
func (s *Coordinator) UpdateSpaceReplicas(name string, replicas int32) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	if name == "" {
		return fmt.Errorf("space name is required")
	}
	if replicas < 1 {
		return fmt.Errorf("replicas must be >= 1")
	}

	s.mu.Lock()
	_, exists := s.spaces[name]
	s.mu.Unlock()
	if !exists {
		return fmt.Errorf("space %q not found", name)
	}

	if err := s.apply(command{Op: "update_space_replicas", Space: name, Replicas: replicas}); err != nil {
		return err
	}
	s.log.Printf("updated space %s replicas to %d", name, replicas)
	return nil
}

// Spaces returns a defensive deep copy of every committed space, sorted by name.
func (s *Coordinator) Spaces() []Space {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Space, 0, len(s.spaces))
	for _, sm := range s.spaces {
		out = append(out, cloneSpace(sm))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Space returns a defensive deep copy of the record for a single space.
func (s *Coordinator) Space(name string) (Space, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sm, ok := s.spaces[name]
	if !ok {
		return Space{}, false
	}
	return cloneSpace(sm), true
}

// AddVoter adds a new voting member to the coordinator Raft quorum.
func (s *Coordinator) AddVoter(id, addr string) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	if id == "" || addr == "" {
		return fmt.Errorf("id and addr are required")
	}
	cfg := s.raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return err
	}
	for _, srv := range cfg.Configuration().Servers {
		if srv.ID == raft.ServerID(id) && srv.Address == raft.ServerAddress(addr) {
			return nil
		}
	}
	f := s.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), 0, raftTimeout)
	return wrapRaftErr(f.Error())
}

// Deregister removes a node from the coordinator Raft quorum (if it is a voter)
// and removes it from the peer list.
func (s *Coordinator) Deregister(id string) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	if id == "" {
		return fmt.Errorf("id is required")
	}
	cfg := s.raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return err
	}
	for _, srv := range cfg.Configuration().Servers {
		if srv.ID == raft.ServerID(id) {
			if err := wrapRaftErr(s.raft.RemoveServer(raft.ServerID(id), 0, raftTimeout).Error()); err != nil {
				return err
			}
			break
		}
	}
	return s.apply(command{Op: "remove_node", Node: Peer{ID: id}})
}

// RemoveNodeFromPartitions removes nodeID from every partition's voter list in
// the coordinator FSM. Called by the leader after the data Raft groups have
// already ejected the node.
func (s *Coordinator) RemoveNodeFromPartitions(nodeID string) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	return s.apply(command{Op: "remove_node_from_partitions", Node: Peer{ID: nodeID}})
}

// IsLeader reports whether this node currently holds the Raft leader lease.
func (s *Coordinator) IsLeader() bool {
	return s.raft != nil && s.raft.State() == raft.Leader
}

// Status returns the current Raft topology: this node, the leader, and all followers.
func (s *Coordinator) Status() (TopologyView, error) {
	leaderServerAddr, leaderId := s.raft.LeaderWithID()
	leader := Peer{
		ID:      string(leaderId),
		Address: string(leaderServerAddr),
	}

	cfg := s.raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return TopologyView{}, err
	}
	servers := cfg.Configuration().Servers
	followers := []Peer{}
	me := Peer{Address: s.RaftBind}
	for _, server := range servers {
		if server.ID != leaderId {
			followers = append(followers, Peer{
				ID:      string(server.ID),
				Address: string(server.Address),
			})
		}
		if string(server.Address) == s.RaftBind {
			me = Peer{
				ID:      string(server.ID),
				Address: string(server.Address),
			}
		}
	}

	return TopologyView{Me: me, Leader: leader, Followers: followers}, nil
}

// MarkPartitionBootstrapped sets Bootstrapped=true for a shard and commits via Raft.
func (s *Coordinator) MarkPartitionBootstrapped(spaceName string, partID int32) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	s.mu.Lock()
	sm, ok := s.spaces[spaceName]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("space %q not found", spaceName)
	}
	// Read from sm.Partitions while still holding mu: Space is stored by value
	// but its Partitions map is a reference shared with s.spaces[spaceName].Partitions,
	// so the FSM's Apply goroutine can write to it concurrently without the lock.
	part, ok := sm.Partitions[partID]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("partition %d not found in space %q", partID, spaceName)
	}
	if part.Bootstrapped {
		return nil
	}
	part.Bootstrapped = true
	return s.apply(command{Op: "update_partition", SpaceName: spaceName, PartID: partID, Part: part})
}

// AddPartitionVoter adds nodeID as a voter to a single partition and resets
// Bootstrapped to false so the bootstrap watcher drives the new node to join.
// Idempotent: returns nil if the node is already a voter.
func (s *Coordinator) AddPartitionVoter(spaceName string, partID int32, nodeID, raftAddr, ctrlAddr string) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	s.mu.Lock()
	sp, ok := s.spaces[spaceName]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("space %q not found", spaceName)
	}
	part, ok := sp.Partitions[partID]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("partition %d not found in space %q", partID, spaceName)
	}
	if partHasVoter(part.Voters, nodeID) {
		return nil
	}
	updated := part
	updated.Voters = append(append([]string(nil), part.Voters...), nodeID)
	ra := make(map[string]string, len(part.RaftAddrs)+1)
	for k, v := range part.RaftAddrs {
		ra[k] = v
	}
	ra[nodeID] = raftAddr
	updated.RaftAddrs = ra
	ca := make(map[string]string, len(part.CtrlAddrs)+1)
	for k, v := range part.CtrlAddrs {
		ca[k] = v
	}
	ca[nodeID] = ctrlAddr
	updated.CtrlAddrs = ca
	updated.Bootstrapped = false
	return s.apply(command{Op: "update_partition", SpaceName: spaceName, PartID: partID, Part: updated})
}

// RemovePartitionVoter removes nodeID from a single partition's voter list.
// Unlike RemoveNodeFromPartitions, this operates on one partition only.
// Idempotent: returns nil if the node is not a voter.
func (s *Coordinator) RemovePartitionVoter(spaceName string, partID int32, nodeID string) error {
	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	s.mu.Lock()
	sp, ok := s.spaces[spaceName]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("space %q not found", spaceName)
	}
	part, ok := sp.Partitions[partID]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("partition %d not found in space %q", partID, spaceName)
	}
	if !partHasVoter(part.Voters, nodeID) {
		return nil
	}
	updated := part
	updated.Voters = removeStr(append([]string(nil), part.Voters...), nodeID)
	ra := make(map[string]string, len(part.RaftAddrs))
	for k, v := range part.RaftAddrs {
		ra[k] = v
	}
	delete(ra, nodeID)
	updated.RaftAddrs = ra
	ca := make(map[string]string, len(part.CtrlAddrs))
	for k, v := range part.CtrlAddrs {
		ca[k] = v
	}
	delete(ca, nodeID)
	updated.CtrlAddrs = ca
	if updated.LeaderID == nodeID {
		updated.LeaderID = ""
	}
	return s.apply(command{Op: "update_partition", SpaceName: spaceName, PartID: partID, Part: updated})
}

func (s *Coordinator) apply(c command) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&c); err != nil {
		return err
	}
	start := time.Now()
	f := s.raft.Apply(buf.Bytes(), raftTimeout)
	metrics.CoordinatorRaftApplyDuration.Observe(time.Since(start).Seconds())
	if err := wrapRaftErr(f.Error()); err != nil {
		return err
	}
	if resp, ok := f.Response().(error); ok && resp != nil {
		return resp
	}
	return nil
}

func wrapRaftErr(err error) error {
	if errors.Is(err, raft.ErrNotLeader) {
		return ErrNotLeader
	}
	return err
}

// hrwScore computes the rendezvous hashing score for a node against a partition.
// Higher score = higher placement priority. Swappable in tests to force ties.
var hrwScore = func(spaceName string, shardIndex int32, nodeID string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(spaceName))
	h.Write([]byte{byte(shardIndex >> 8), byte(shardIndex)})
	h.Write([]byte(nodeID))
	return h.Sum32()
}

// TopNPeers returns the n peers with the highest rendezvous score for the given partition.
func TopNPeers(spaceName string, shardIndex int32, nodes []Peer, n int) []Peer {
	type scored struct {
		peer  Peer
		score uint32
	}
	scores := make([]scored, len(nodes))
	for i, node := range nodes {
		scores[i] = scored{node, hrwScore(spaceName, shardIndex, node.ID)}
	}
	sort.Slice(scores, func(i, j int) bool {
		if scores[i].score != scores[j].score {
			return scores[i].score > scores[j].score
		}
		return scores[i].peer.ID < scores[j].peer.ID
	})
	result := make([]Peer, n)
	for i := range result {
		result[i] = scores[i].peer
	}
	return result
}

// assignShards computes shard placement using rendezvous hashing (HRW).
// The node with the highest score for a partition is the designated leader;
// the remaining (replicas-1) highest are replicas. Scores are stable — existing
// node scores do not change when new nodes are added, so only partitions where a
// new node scores in the top N are affected on rebalance.
func assignShards(spaceName string, shardCount int32, replicas int, nodes []Peer) (map[int32]Placement, error) {
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no nodes")
	}
	copies := replicas
	if copies > len(nodes) {
		copies = len(nodes)
	}
	placement := make(map[int32]Placement, shardCount)
	for i := int32(1); i <= shardCount; i++ {
		top := TopNPeers(spaceName, i, nodes, copies)
		replicas := make([]string, 0, copies-1)
		for _, p := range top[1:] {
			replicas = append(replicas, p.ID)
		}
		placement[i] = Placement{
			Leader:   top[0].ID,
			Replicas: replicas,
		}
	}
	return placement, nil
}

func buildPartitions(spaceName string, shardCount int32, replicas int, nodes []Peer, startPartID int32) (map[int32]PartitionState, int32) {
	if len(nodes) == 0 {
		return make(map[int32]PartitionState), startPartID
	}
	copies := replicas
	if copies > len(nodes) {
		copies = len(nodes)
	}
	parts := make(map[int32]PartitionState, shardCount)
	for i := int32(1); i <= shardCount; i++ {
		globalID := startPartID + (i - 1)
		top := TopNPeers(spaceName, i, nodes, copies)
		voters := make([]string, copies)
		raftAddrs := make(map[string]string, copies)
		ctrlAddrs := make(map[string]string, copies)
		for r, node := range top {
			voters[r] = node.ID
			ctrlAddrs[node.ID] = node.CtrlAddr
			if node.RaftAddr != "" {
				addr, err := partitionRaftAddr(node.RaftAddr, globalID)
				if err == nil {
					raftAddrs[node.ID] = addr
				}
			}
		}
		parts[i] = PartitionState{
			GlobalID:  globalID,
			Voters:    voters,
			RaftAddrs: raftAddrs,
			CtrlAddrs: ctrlAddrs,
		}
	}
	return parts, startPartID + shardCount
}

func partitionRaftAddr(nodeRaftBaseAddr string, globalPartID int32) (string, error) {
	host, portStr, err := net.SplitHostPort(nodeRaftBaseAddr)
	if err != nil {
		return "", fmt.Errorf("split host:port %q: %w", nodeRaftBaseAddr, err)
	}
	basePort, err := strconv.Atoi(portStr)
	if err != nil {
		return "", fmt.Errorf("parse port %q: %w", portStr, err)
	}
	port := basePort + int(globalPartID)
	if port < 1 || port > 65535 {
		return "", fmt.Errorf("computed port %d out of valid range [1, 65535]", port)
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func cloneSpace(sm Space) Space {
	out := sm
	if sm.Placement != nil {
		out.Placement = make(map[int32]Placement, len(sm.Placement))
		for k, v := range sm.Placement {
			v.Replicas = append([]string(nil), v.Replicas...)
			out.Placement[k] = v
		}
	}
	if sm.Partitions != nil {
		out.Partitions = make(map[int32]PartitionState, len(sm.Partitions))
		for k, v := range sm.Partitions {
			v.Voters = append([]string(nil), v.Voters...)
			v.RaftAddrs = cloneStringMap(v.RaftAddrs)
			v.CtrlAddrs = cloneStringMap(v.CtrlAddrs)
			out.Partitions[k] = v
		}
	}
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
