package discovery

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/arcticOak2/strata/metrics"

	"github.com/hashicorp/memberlist"
)

// Member represents one live node as seen by the local gossip layer.
type Member struct {
	Name     string
	Addr     string
	Role     string
	RaftAddr string
	CtrlAddr string
	HTTPAddr string
}

// GossipConfig holds everything needed to start a gossip participant.
type GossipConfig struct {
	NodeName string
	BindAddr string
	BindPort int
	Seeds    []string
	Role     string
	RaftPort string
	CtrlPort string
	HTTPAddr string
	OnJoin   func(Member)
}

// Gossip wraps a memberlist instance and maintains a local map of live cluster members.
type Gossip struct {
	list   *memberlist.Memberlist
	closed bool

	mu      sync.RWMutex
	members map[string]Member
	onJoin  func(Member)
}

// New creates a memberlist node using cfg, registers itself as the first known member,
// and joins the seed nodes if any are provided.
func New(cfg GossipConfig) (*Gossip, error) {
	if cfg.NodeName == "" {
		return nil, fmt.Errorf("cluster: NodeName is required")
	}

	mlCfg := memberlist.DefaultLANConfig()
	mlCfg.Name = cfg.NodeName
	if cfg.BindAddr != "" {
		mlCfg.BindAddr = cfg.BindAddr
	}
	if cfg.BindPort > 0 {
		mlCfg.BindPort = cfg.BindPort
		mlCfg.AdvertisePort = cfg.BindPort
	}

	d := &Gossip{members: make(map[string]Member), onJoin: cfg.OnJoin}
	mlCfg.Events = &eventDelegate{d: d}
	mlCfg.Delegate = &metaDelegate{meta: nodeMeta{
		Role:     cfg.Role,
		RaftPort: cfg.RaftPort,
		CtrlPort: cfg.CtrlPort,
		HTTPAddr: cfg.HTTPAddr,
	}}

	list, err := memberlist.Create(mlCfg)
	if err != nil {
		return nil, fmt.Errorf("cluster: create memberlist: %w", err)
	}
	d.list = list

	// memberlist fires NotifyJoin for the local node asynchronously via Create.
	// We also track it here directly so Members() is never empty right after New.
	local := toMember(list.LocalNode())
	if local.Role == "" {
		local.Role = cfg.Role
	}
	d.trackMember(local)

	if len(cfg.Seeds) > 0 {
		if _, err := list.Join(cfg.Seeds); err != nil {
			_ = list.Shutdown()
			return nil, fmt.Errorf("cluster: join seeds %v: %w", cfg.Seeds, err)
		}
		// Periodically re-join seeds so the cluster heals if one side restarts.
		// memberlist v0.7 has no automatic reconnect for dead nodes; re-joining
		// the seeds rediscovers any nodes that came back up at the same address.
		go d.rejoinSeeds(cfg.Seeds)
	}

	return d, nil
}

func (d *Gossip) rejoinSeeds(seeds []string) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		d.mu.RLock()
		closed := d.closed
		d.mu.RUnlock()
		if closed {
			return
		}
		d.list.Join(seeds) //nolint:errcheck // best-effort; seeds may be temporarily down
	}
}

// Members returns a snapshot of all currently known live nodes in the cluster.
func (d *Gossip) Members() []Member {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]Member, 0, len(d.members))
	for _, m := range d.members {
		out = append(out, m)
	}
	return out
}

// Shutdown sends a graceful leave message so peers remove this node immediately,
// then stops the gossip listener.
func (d *Gossip) Shutdown() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	d.mu.Unlock()
	_ = d.list.Leave(time.Second)
	return d.list.Shutdown()
}

func (d *Gossip) trackMember(m Member) {
	d.mu.Lock()
	d.members[m.Name] = m
	d.mu.Unlock()
}

func (d *Gossip) notifyJoin(m Member) {
	d.mu.RLock()
	fn := d.onJoin
	d.mu.RUnlock()
	if fn != nil {
		fn(m)
	}
}

func (d *Gossip) removeMember(name string) {
	d.mu.Lock()
	delete(d.members, name)
	d.mu.Unlock()
}

func (d *Gossip) updateRoleMetrics() {
	d.mu.RLock()
	counts := make(map[string]int)
	for _, m := range d.members {
		if m.Role != "" {
			counts[m.Role]++
		}
	}
	d.mu.RUnlock()
	for role, n := range counts {
		metrics.GossipMembersByRole.WithLabelValues(role).Set(float64(n))
	}
}

func (d *Gossip) memberCount() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.members)
}

type nodeMeta struct {
	Role     string `json:"role"`
	RaftPort string `json:"raftPort,omitempty"`
	CtrlPort string `json:"ctrlPort,omitempty"`
	HTTPAddr string `json:"httpAddr,omitempty"`
}

type eventDelegate struct {
	d *Gossip
}

func (e *eventDelegate) NotifyJoin(n *memberlist.Node) {
	m := toMember(n)
	e.d.trackMember(m)
	count := e.d.memberCount()
	log.Printf("[cluster] join %s (%s) role=%s — %d members", m.Name, m.Addr, m.Role, count)
	metrics.GossipJoins.Inc()
	metrics.GossipMembers.Set(float64(count))
	e.d.updateRoleMetrics()
	e.d.notifyJoin(m)
}

func (e *eventDelegate) NotifyLeave(n *memberlist.Node) {
	m := toMember(n)
	e.d.removeMember(m.Name)
	count := e.d.memberCount()
	log.Printf("[cluster] leave %s (%s) — %d members", m.Name, m.Addr, count)
	metrics.GossipLeaves.Inc()
	metrics.GossipMembers.Set(float64(count))
	e.d.updateRoleMetrics()
}

func (e *eventDelegate) NotifyUpdate(n *memberlist.Node) {
	e.d.trackMember(toMember(n))
}

func toMember(n *memberlist.Node) Member {
	ip := n.Addr
	if ip4 := ip.To4(); ip4 != nil {
		ip = ip4
	}
	host := ip.String()
	gossipAddr := net.JoinHostPort(host, fmt.Sprintf("%d", n.Port))

	var nm nodeMeta
	if err := json.Unmarshal(n.Meta, &nm); err != nil {
		return Member{Name: n.Name, Addr: gossipAddr, Role: string(n.Meta)}
	}

	m := Member{
		Name: n.Name,
		Addr: gossipAddr,
		Role: nm.Role,
	}
	if nm.RaftPort != "" {
		m.RaftAddr = net.JoinHostPort(host, nm.RaftPort)
	}
	if nm.CtrlPort != "" {
		m.CtrlAddr = net.JoinHostPort(host, nm.CtrlPort)
	}
	m.HTTPAddr = nm.HTTPAddr
	return m
}

type metaDelegate struct {
	meta nodeMeta
}

func (d *metaDelegate) NodeMeta(limit int) []byte {
	b, err := json.Marshal(d.meta)
	if err != nil || len(b) > limit {
		// Fall back to role-only metadata rather than truncating to invalid JSON.
		b = []byte(`{"role":"` + d.meta.Role + `"}`)
	}
	return b
}

func (d *metaDelegate) NotifyMsg([]byte)                            {}
func (d *metaDelegate) GetBroadcasts(overhead, limit int) [][]byte { return nil }
func (d *metaDelegate) LocalState(join bool) []byte                 { return nil }
func (d *metaDelegate) MergeRemoteState(buf []byte, join bool)      {}
