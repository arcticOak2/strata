package strata

import (
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"net/http"

	"github.com/arcticOak2/strata/config"
	"github.com/arcticOak2/strata/coordinator"
	"github.com/arcticOak2/strata/discovery"
	"github.com/arcticOak2/strata/metrics"
	"github.com/arcticOak2/strata/worker"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// callBootstrap is the RPC used to start a partition Raft on a worker. It is a
// package-level var so tests can inject a stub without a live worker process.
var callBootstrap = worker.CallBootstrap

type Role string

const (
	RoleCoordinator Role = "meta"
	RoleWorker      Role = "data"
)

// Settings holds all cluster configuration for one node, parsed from app.conf.
type Settings struct {
	NodeName string
	Role     Role

	BindAddr string
	BindPort int
	Seeds    []string

	RaftPort    int
	MetaAddr    string
	MetaDir     string
	MetaBrokers []string
	HTTPPort    int
	LocalMulti  bool

	DataRaftPort int
	DataCtrlPort int
	DataDir      string

	MaxStaleRead time.Duration

	// FSMFactory is called once per Bootstrap to create the FSM for each data partition.
	// Required for worker-role nodes; ignored for coordinator-role nodes.
	FSMFactory func(partitionID int32) raft.FSM

	MetricsPort int
}

// LoadSettings reads cluster configuration from the parsed app.conf and validates all required fields.
func LoadSettings(c *config.Config) (Settings, error) {
	if c == nil {
		return Settings{}, fmt.Errorf("config is nil")
	}
	roleRaw, err := required(c, "cluster.role")
	if err != nil {
		return Settings{}, err
	}
	name, err := required(c, "cluster.node_name")
	if err != nil {
		return Settings{}, err
	}
	role := Role(strings.ToLower(roleRaw))
	s := Settings{NodeName: name, Role: role, HTTPPort: 8080}
	if err := s.loadHTTP(c); err != nil {
		return Settings{}, err
	}
	if err := s.loadMemberlist(c); err != nil {
		return Settings{}, err
	}

	switch role {
	case RoleCoordinator:
		rawPort, err := required(c, "meta.raft_port")
		if err != nil {
			return Settings{}, err
		}
		port, err := strconv.Atoi(rawPort)
		if err != nil || port < 1 || port > 65535 {
			return Settings{}, fmt.Errorf("meta.raft_port %q: want a port from 1 to 65535", rawPort)
		}
		s.RaftPort = port
		s.MetaDir, err = required(c, "meta.dir")
		if err != nil {
			return Settings{}, err
		}
		brokers, err := required(c, "meta.brokers")
		if err != nil {
			return Settings{}, err
		}
		s.MetaBrokers = splitList(brokers)
		if len(s.MetaBrokers) == 0 {
			return Settings{}, fmt.Errorf("meta.brokers is required")
		}
		s.MetaAddr, err = localBroker(s.MetaBrokers, port)
		if err != nil {
			return Settings{}, err
		}
	case RoleWorker:
		rawRaftPort, err := required(c, "data.raft_port")
		if err != nil {
			return Settings{}, err
		}
		dataRaftPort, err := strconv.Atoi(rawRaftPort)
		if err != nil || dataRaftPort < 1 || dataRaftPort > 65535 {
			return Settings{}, fmt.Errorf("data.raft_port %q: want a port from 1 to 65535", rawRaftPort)
		}
		s.DataRaftPort = dataRaftPort
		rawCtrlPort, err := required(c, "data.ctrl_port")
		if err != nil {
			return Settings{}, err
		}
		dataCtrlPort, err := strconv.Atoi(rawCtrlPort)
		if err != nil || dataCtrlPort < 1 || dataCtrlPort > 65535 {
			return Settings{}, fmt.Errorf("data.ctrl_port %q: want a port from 1 to 65535", rawCtrlPort)
		}
		s.DataCtrlPort = dataCtrlPort
		s.DataDir, err = required(c, "data.dir")
		if err != nil {
			return Settings{}, err
		}
		if raw, ok := c.Get("data.max_stale_read"); ok && strings.TrimSpace(raw) != "" {
			raw = strings.TrimSpace(raw)
			d, err := time.ParseDuration(raw)
			if err != nil || d < 0 {
				return Settings{}, fmt.Errorf("data.max_stale_read %q: want a non-negative duration like 5s", raw)
			}
			s.MaxStaleRead = d
		}
	default:
		return Settings{}, fmt.Errorf("cluster.role must be meta or data, got %q", role)
	}
	return s, nil
}

type Node struct {
	Role      Role
	Discovery *discovery.Gossip
	Meta      *coordinator.Coordinator
	Stores    *worker.StratumManager
	ctrlSrv   *worker.ControlServer

	stop        chan struct{}
	done        chan struct{}
	bootStop    chan struct{}
	bootDone    chan struct{}
	bootTrigger chan struct{}
	reconcileStop chan struct{}
	reconcileDone chan struct{}
	closeOnce   sync.Once
}

func NewNode(s Settings) (*Node, error) {
	switch s.Role {
	case RoleCoordinator:
		coord := coordinator.NewCoordinator()
		coord.RaftDir = s.MetaDir
		coord.RaftBind = s.MetaAddr
		if err := coord.OpenCluster(s.MetaBrokers); err != nil {
			return nil, err
		}
		p := &Node{
			Role:          RoleCoordinator,
			Meta:          coord,
			stop:          make(chan struct{}),
			bootStop:      make(chan struct{}),
			bootTrigger:   make(chan struct{}, 1),
			reconcileStop: make(chan struct{}),
		}
		d, err := discovery.New(discovery.GossipConfig{
			NodeName: s.NodeName,
			BindAddr: s.BindAddr,
			BindPort: s.BindPort,
			Seeds:    s.Seeds,
			Role:     string(RoleCoordinator),
			RaftPort: strconv.Itoa(s.RaftPort),
			HTTPAddr: httpAddrFor(s.BindAddr, s.HTTPPort),
			OnJoin:   p.onMemberJoin,
		})
		if err != nil {
			_ = coord.Close()
			return nil, err
		}
		p.Discovery = d
		p.done = make(chan struct{})
		p.bootDone = make(chan struct{})
		p.reconcileDone = make(chan struct{})
		go p.runJoinWatcher()
		go p.runBootstrapWatcher()
		go p.runReconcileWatcher()
		if s.MetricsPort > 0 {
			startMetricsServer(s.MetricsPort)
		}
		return p, nil
	case RoleWorker:
		bindHost := s.BindAddr
		if bindHost == "" {
			bindHost = "0.0.0.0"
		}
		ctrlAddr := net.JoinHostPort(bindHost, strconv.Itoa(s.DataCtrlPort))

		mgr := worker.NewStratumManager(s.NodeName, s.DataDir, s.FSMFactory)
		mgr.SetMaxStaleRead(s.MaxStaleRead)
		cs := worker.NewControlServer(ctrlAddr, mgr)
		if err := cs.Start(); err != nil {
			return nil, fmt.Errorf("data control server: %w", err)
		}
		d, err := discovery.New(discovery.GossipConfig{
			NodeName: s.NodeName,
			BindAddr: s.BindAddr,
			BindPort: s.BindPort,
			Seeds:    s.Seeds,
			Role:     string(RoleWorker),
			RaftPort: strconv.Itoa(s.DataRaftPort),
			CtrlPort: strconv.Itoa(s.DataCtrlPort),
			HTTPAddr: httpAddrFor(s.BindAddr, s.HTTPPort),
		})
		if err != nil {
			cs.Stop()
			return nil, err
		}
		node := &Node{Role: RoleWorker, Discovery: d, Stores: mgr, ctrlSrv: cs}
		if s.MetricsPort > 0 {
			startMetricsServer(s.MetricsPort)
			go mgr.RunMetricsLoop()
		}
		return node, nil
	default:
		return nil, fmt.Errorf("cluster.role must be meta or data, got %q", s.Role)
	}
}

func (p *Node) onMemberJoin(m discovery.Member) {
	switch m.Role {
	case string(RoleWorker):
		p.registerDataNode(m)
	case string(RoleCoordinator):
		p.addCoordinatorVoter(m)
	}
}

func (p *Node) runJoinWatcher() {
	defer close(p.done)
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	p.syncNodes()
	for {
		select {
		case <-p.stop:
			return
		case <-tick.C:
			p.syncNodes()
		}
	}
}

func (p *Node) syncNodes() {
	if p.Discovery == nil {
		return
	}
	for _, m := range p.Discovery.Members() {
		switch m.Role {
		case string(RoleWorker):
			p.registerDataNode(m)
		case string(RoleCoordinator):
			p.addCoordinatorVoter(m)
		}
	}
}

func (p *Node) addCoordinatorVoter(m discovery.Member) {
	if p.Meta == nil || !p.Meta.IsLeader() {
		return
	}
	if m.RaftAddr == "" {
		return
	}
	if err := p.Meta.AddVoter(m.RaftAddr, m.RaftAddr); err != nil && !errors.Is(err, coordinator.ErrNotLeader) {
		log.Printf("add coordinator voter %s: %v", m.Name, err)
	}
}

func (p *Node) runBootstrapWatcher() {
	defer close(p.bootDone)
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-p.bootStop:
			return
		case <-tick.C:
			p.reconcileBootstrap()
		case <-p.bootTrigger:
			p.reconcileBootstrap()
		}
	}
}

func (p *Node) reconcileBootstrap() {
	if p.Meta == nil || !p.Meta.IsLeader() {
		return
	}
	for _, sm := range p.Meta.Spaces() {
		for partID, part := range sm.Partitions {
			if part.Bootstrapped {
				continue
			}
			if err := p.tryBootstrapVoter(sm.Name, partID, part); err != nil {
				log.Printf("bootstrap space=%s part=%d: %v", sm.Name, partID, err)
			}
		}
	}
}

func (p *Node) tryBootstrapVoter(spaceName string, partID int32, part coordinator.PartitionState) error {
	voters := make([]worker.DataVoter, 0, len(part.Voters))
	for _, nodeID := range part.Voters {
		raftAddr, ok := part.RaftAddrs[nodeID]
		if !ok {
			continue
		}
		voters = append(voters, worker.DataVoter{ID: nodeID, RaftAddr: raftAddr})
	}
	if len(voters) == 0 {
		return fmt.Errorf("no voters with raft addresses for partition %d", partID)
	}

	var firstErr error
	for _, nodeID := range part.Voters {
		ctrlAddr, ok := part.CtrlAddrs[nodeID]
		if !ok || ctrlAddr == "" {
			continue
		}
		raftAddr, ok := part.RaftAddrs[nodeID]
		if !ok {
			continue
		}
		metrics.BootstrapAttempts.Inc()
		if err := callBootstrap(ctrlAddr, partID, part.GlobalID, raftAddr, voters); err != nil {
			metrics.BootstrapFailures.Inc()
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	// Only mark bootstrapped once every voter has successfully started its Raft
	// listener. A partial bootstrap leaves some voters without a running Raft, so
	// the watcher must retry until all succeed.
	if firstErr != nil {
		return firstErr
	}
	if merr := p.Meta.MarkPartitionBootstrapped(spaceName, partID); merr != nil {
		return merr
	}
	return nil
}

func (p *Node) registerDataNode(m discovery.Member) {
	if p.Meta == nil || !p.Meta.IsLeader() {
		return
	}
	err := p.Meta.CreateNode(coordinator.Peer{
		ID:       m.Name,
		Address:  m.Addr,
		RaftAddr: m.RaftAddr,
		CtrlAddr: m.CtrlAddr,
	})
	if err != nil && !errors.Is(err, coordinator.ErrNotLeader) {
		log.Printf("register %s: %v", m.Name, err)
	}
}

// RemoveNode removes a node from the cluster. Behaviour depends on the node's role:
//   - Data node: removed from every partition Raft group it belongs to, then
//     deregistered from the coordinator peer list.
//   - Coordinator (meta) node: removed from the meta Raft quorum only; no
//     partition coordination is required.
//
// Returns an error if nodeID is unknown to the cluster.
// Must be called on the coordinator leader.
func (p *Node) RemoveNode(nodeID string) error {
	if p.Meta == nil || !p.Meta.IsLeader() {
		return coordinator.ErrNotLeader
	}

	switch {
	case p.Meta.HasDataNode(nodeID):
		// Reject removal of a live data node — same rule as meta nodes.
		// The operator must shut the node down first so gossip drops it.
		for _, m := range p.Discovery.Members() {
			if m.Name == nodeID {
				return fmt.Errorf("node %q is still alive; shut it down before removing it from the cluster", nodeID)
			}
		}
		// Data node: remove from every partition Raft group, then deregister.
		for _, sp := range p.Meta.Spaces() {
			for _, part := range sp.Partitions {
				if !partHasVoter(part.Voters, nodeID) {
					continue
				}
				if err := p.removeVoterFromPartition(part, nodeID); err != nil {
					log.Printf("remove voter %s from partition globalID=%d: %v", nodeID, part.GlobalID, err)
				}
			}
		}
		if err := p.Meta.RemoveNodeFromPartitions(nodeID); err != nil {
			return err
		}
		if err := p.Meta.Deregister(nodeID); err != nil {
			return err
		}
		metrics.NodeRemovals.WithLabelValues("data").Inc()
		return nil

	case p.Meta.IsMetaVoter(nodeID):
		// Only allow removal of a dead coordinator node. If gossip still sees
		// it alive, the operator must shut it down first to avoid removing a
		// healthy node or creating a split-brain scenario.
		for _, m := range p.Discovery.Members() {
			if m.RaftAddr == nodeID {
				return fmt.Errorf("node %q is still alive; shut it down before removing it from the cluster", nodeID)
			}
		}
		if err := p.Meta.Deregister(nodeID); err != nil {
			return err
		}
		metrics.NodeRemovals.WithLabelValues("meta").Inc()
		return nil

	default:
		return fmt.Errorf("node %q not found in cluster", nodeID)
	}
}

// removeVoterFromPartition fans the RemoveVoter RPC out to all partition voters
// until the current leader accepts it. Non-leaders return ErrNotLeader and are
// skipped; the removed node itself is included so that a live leader can transfer
// leadership and step out cleanly (dead nodes simply return a connection error
// which is treated the same as any other non-leader response).
func (p *Node) removeVoterFromPartition(part coordinator.PartitionState, nodeID string) error {
	var firstErr error
	for _, voterID := range part.Voters {
		ctrlAddr, ok := part.CtrlAddrs[voterID]
		if !ok || ctrlAddr == "" {
			continue
		}
		err := worker.CallRemoveVoter(ctrlAddr, part.GlobalID, nodeID)
		if err == nil {
			return nil
		}
		if !errors.Is(err, coordinator.ErrNotLeader) {
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return fmt.Errorf("no reachable partition leader found for globalID=%d", part.GlobalID)
}

func partHasVoter(voters []string, id string) bool {
	for _, v := range voters {
		if v == id {
			return true
		}
	}
	return false
}

func (p *Node) runReconcileWatcher() {
	defer close(p.reconcileDone)
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	wasLeader := false
	for {
		select {
		case <-t.C:
			isLeader := p.Meta != nil && p.Meta.IsLeader()
			if isLeader != wasLeader {
				metrics.CoordinatorLeaderChanges.Inc()
				wasLeader = isLeader
			}
			if isLeader {
				metrics.CoordinatorIsLeader.Set(1)
			} else {
				metrics.CoordinatorIsLeader.Set(0)
			}
			p.updateCoordinatorMetrics()
			p.reconcilePartitions()
		case <-p.reconcileStop:
			return
		}
	}
}

func (p *Node) updateCoordinatorMetrics() {
	if p.Meta == nil {
		return
	}
	spaces := p.Meta.Spaces()
	var total, unboot int
	for _, sp := range spaces {
		for _, part := range sp.Partitions {
			total++
			if !part.Bootstrapped {
				unboot++
			}
		}
	}
	metrics.CoordinatorSpaces.Set(float64(len(spaces)))
	metrics.CoordinatorPartitions.Set(float64(total))
	metrics.CoordinatorUnbootstrapped.Set(float64(unboot))
	metrics.CoordinatorPeers.Set(float64(len(p.Meta.Nodes())))
}

func (p *Node) reconcilePartitions() {
	if p.Meta == nil || !p.Meta.IsLeader() {
		return
	}
	nodes := p.Meta.Nodes()
	if len(nodes) == 0 {
		return
	}
	metrics.ReconcileRuns.Inc()
	for _, sp := range p.Meta.Spaces() {
		for partID, part := range sp.Partitions {
			if err := p.reconcilePartition(sp.Name, partID, int(sp.Replicas), part, nodes); err != nil {
				log.Printf("reconcile space=%s part=%d: %v", sp.Name, partID, err)
				metrics.ReconcileErrors.Inc()
			}
		}
	}
}

func (p *Node) reconcilePartition(spaceName string, partID int32, replicas int, part coordinator.PartitionState, nodes []coordinator.Peer) error {
	n := replicas
	if len(nodes) < n {
		n = len(nodes)
	}
	desired := coordinator.TopNPeers(spaceName, partID, nodes, n)

	desiredSet := make(map[string]coordinator.Peer, len(desired))
	for _, peer := range desired {
		desiredSet[peer.ID] = peer
	}
	actualSet := make(map[string]bool, len(part.Voters))
	for _, v := range part.Voters {
		actualSet[v] = true
	}

	var toAdd []coordinator.Peer
	for id, peer := range desiredSet {
		if !actualSet[id] {
			toAdd = append(toAdd, peer)
		}
	}
	var toRemove []string
	for v := range actualSet {
		if _, ok := desiredSet[v]; !ok {
			toRemove = append(toRemove, v)
		}
	}

	if len(toAdd) == 0 && len(toRemove) == 0 {
		return nil
	}

	metrics.ReconcileVotersAdded.Add(float64(len(toAdd)))

	for _, peer := range toAdd {
		// Compute the per-partition Raft address (base + globalID) before writing
		// to the FSM. buildPartitions does the same; callers store base address in
		// the Peer struct, but each partition binds a different port.
		partRaftAddr, err := worker.PartitionRaftAddr(peer.RaftAddr, part.GlobalID)
		if err != nil {
			return fmt.Errorf("compute raft addr for new voter %s: %w", peer.ID, err)
		}
		if err := p.Meta.AddPartitionVoter(spaceName, partID, peer.ID, partRaftAddr, peer.CtrlAddr); err != nil {
			return fmt.Errorf("add voter %s to FSM: %w", peer.ID, err)
		}
		sp, ok := p.Meta.Space(spaceName)
		if !ok {
			return nil
		}
		part, ok = sp.Partitions[partID]
		if !ok {
			return nil
		}

		raftAddr, ok := part.RaftAddrs[peer.ID]
		if !ok {
			return fmt.Errorf("no raft addr for new voter %s", peer.ID)
		}
		ctrlAddr, ok2 := part.CtrlAddrs[peer.ID]
		if !ok2 {
			return fmt.Errorf("no ctrl addr for new voter %s", peer.ID)
		}
		voters := make([]worker.DataVoter, 0, len(part.Voters))
		for _, vid := range part.Voters {
			if ra, ok := part.RaftAddrs[vid]; ok {
				voters = append(voters, worker.DataVoter{ID: vid, RaftAddr: ra})
			}
		}
		if err := callBootstrap(ctrlAddr, partID, part.GlobalID, raftAddr, voters); err != nil {
			return fmt.Errorf("bootstrap new voter %s: %w", peer.ID, err)
		}
		if err := p.addVoterToPartition(part, peer.ID, raftAddr); err != nil {
			return fmt.Errorf("raft AddVoter %s: %w", peer.ID, err)
		}
	}

	sp, ok := p.Meta.Space(spaceName)
	if !ok {
		return nil
	}
	part, ok = sp.Partitions[partID]
	if !ok {
		return nil
	}

	// Wait for all additions to be bootstrapped before removing displaced voters.
	if !part.Bootstrapped {
		return nil
	}

	metrics.ReconcileVotersRemoved.Add(float64(len(toRemove)))

	for _, nodeID := range toRemove {
		if err := p.removeVoterFromPartition(part, nodeID); err != nil {
			return fmt.Errorf("remove voter %s from data raft: %w", nodeID, err)
		}
		if err := p.Meta.RemovePartitionVoter(spaceName, partID, nodeID); err != nil {
			return fmt.Errorf("remove voter %s from FSM: %w", nodeID, err)
		}
		sp, ok = p.Meta.Space(spaceName)
		if !ok {
			return nil
		}
		part, ok = sp.Partitions[partID]
		if !ok {
			return nil
		}
	}
	return nil
}

func (p *Node) addVoterToPartition(part coordinator.PartitionState, nodeID, raftAddr string) error {
	var firstErr error
	for _, voterID := range part.Voters {
		if voterID == nodeID {
			continue
		}
		ctrlAddr, ok := part.CtrlAddrs[voterID]
		if !ok || ctrlAddr == "" {
			continue
		}
		err := worker.CallAddVoter(ctrlAddr, part.GlobalID, nodeID, raftAddr)
		if err == nil {
			return nil
		}
		if !errors.Is(err, coordinator.ErrNotLeader) {
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return fmt.Errorf("no reachable partition leader found for globalID=%d", part.GlobalID)
}

// Close stops all background goroutines and shuts down all subsystems.
func (p *Node) Close() error {
	if p == nil {
		return nil
	}
	var err error
	p.closeOnce.Do(func() {
		// Stop background goroutines in reverse start order, waiting for each
		// to exit before proceeding. The channel fields must NOT be nil'd here
		// because the goroutines read them on every select iteration — a
		// concurrent nil assignment would be a data race.
		if p.reconcileStop != nil {
			close(p.reconcileStop)
			<-p.reconcileDone
		}
		if p.bootStop != nil {
			close(p.bootStop)
			<-p.bootDone
		}
		if p.stop != nil {
			close(p.stop)
			<-p.done
		}
		if p.ctrlSrv != nil {
			p.ctrlSrv.Stop()
			p.ctrlSrv = nil
		}
		if p.Stores != nil {
			if serr := p.Stores.Close(); err == nil {
				err = serr
			}
			p.Stores = nil
		}
		if p.Discovery != nil {
			if derr := p.Discovery.Shutdown(); err == nil {
				err = derr
			}
			p.Discovery = nil
		}
		if p.Meta != nil {
			if merr := p.Meta.Close(); err == nil {
				err = merr
			}
			p.Meta = nil
		}
	})
	return err
}

func (s *Settings) loadHTTP(c *config.Config) error {
	if raw, ok := c.Get("server.port"); ok && strings.TrimSpace(raw) != "" {
		port, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("server.port %q: want a port from 1 to 65535", raw)
		}
		s.HTTPPort = port
	}
	if raw, ok := c.Get("server.local_multi_instance"); ok {
		s.LocalMulti = strings.EqualFold(strings.TrimSpace(raw), "true")
	}
	if raw, ok := c.Get("metrics.port"); ok && strings.TrimSpace(raw) != "" {
		port, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("metrics.port %q: want a port from 1 to 65535", raw)
		}
		s.MetricsPort = port
	}
	return nil
}

func (s *Settings) loadMemberlist(c *config.Config) error {
	if raw, ok := c.Get("cluster.bind_addr"); ok {
		s.BindAddr = strings.TrimSpace(raw)
	}
	rawPort, err := required(c, "cluster.bind_port")
	if err != nil {
		return err
	}
	port, err := strconv.Atoi(rawPort)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("cluster.bind_port %q: want a port from 1 to 65535", rawPort)
	}
	s.BindPort = port
	if raw, ok := c.Get("cluster.seed_dns"); ok {
		s.Seeds = splitList(raw)
	}
	return nil
}

func required(c *config.Config, key string) (string, error) {
	v, ok := c.Get(key)
	v = strings.TrimSpace(v)
	if !ok || v == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	return v, nil
}

func localBroker(brokers []string, raftPort int) (string, error) {
	want := strconv.Itoa(raftPort)
	var match string
	for _, b := range brokers {
		_, port, err := net.SplitHostPort(b)
		if err != nil {
			return "", fmt.Errorf("meta broker %q: %w", b, err)
		}
		if port != want {
			continue
		}
		if match != "" {
			return "", fmt.Errorf("meta.raft_port %d matches both %s and %s", raftPort, match, b)
		}
		match = b
	}
	if match == "" {
		return "", fmt.Errorf("meta.raft_port %d is not in meta.brokers", raftPort)
	}
	return match, nil
}

// HTTPForRaft translates a Raft address (host:raftPort) to its HTTP address (host:httpPort).
func (s Settings) HTTPForRaft(raftAddr string) (string, bool) {
	if raftAddr == "" {
		return "", false
	}
	for _, broker := range s.MetaBrokers {
		if !sameEndpoint(broker, raftAddr) {
			continue
		}
		host, rawPort, err := net.SplitHostPort(broker)
		if err != nil {
			return "", false
		}
		port := s.HTTPPort
		if s.LocalMulti {
			brokerPort, err := strconv.Atoi(rawPort)
			if err != nil {
				return "", false
			}
			port += brokerPort - s.RaftPort
		}
		if port < 1 || port > 65535 {
			return "", false
		}
		return net.JoinHostPort(host, strconv.Itoa(port)), true
	}
	return "", false
}

func sameEndpoint(a, b string) bool {
	ah, ap, errA := net.SplitHostPort(a)
	bh, bp, errB := net.SplitHostPort(b)
	if errA != nil || errB != nil {
		return a == b
	}
	return ap == bp && canonicalHost(ah) == canonicalHost(bh)
}

func canonicalHost(host string) string {
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			return v4.String()
		}
		return ip.String()
	}
	ips, err := net.LookupHost(host)
	if err != nil || len(ips) == 0 {
		return host
	}
	chosen := ips[0]
	for _, candidate := range ips {
		if ip := net.ParseIP(candidate); ip != nil && ip.To4() != nil {
			return candidate
		}
	}
	return chosen
}

func httpAddrFor(bindAddr string, httpPort int) string {
	if bindAddr == "" || httpPort == 0 {
		return ""
	}
	return net.JoinHostPort(bindAddr, strconv.Itoa(httpPort))
}

func startMetricsServer(port int) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	addr := net.JoinHostPort("", strconv.Itoa(port))
	go func() {
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Printf("[metrics] server on %s exited: %v", addr, err)
		}
	}()
	log.Printf("[metrics] serving at http://%s/metrics", addr)
}

func splitList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
