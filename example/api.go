package main

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/arcticOak2/strata"
	"github.com/arcticOak2/strata/coordinator"
)

type server struct {
	node *strata.Node
	reg  *fsmRegistry
}

func newServer(node *strata.Node, reg *fsmRegistry) http.Handler {
	s := &server{node: node, reg: reg}
	mux := http.NewServeMux()
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/spaces", s.handleSpaces)
	mux.HandleFunc("/spaces/", s.handleSpaceKey)
	mux.HandleFunc("/partitions/", s.handlePartition)
	mux.HandleFunc("/nodes", s.handleNodes)
	mux.HandleFunc("/nodes/", s.handleNode)
	return mux
}

// handleStatus returns topology info on coordinator nodes, member count on workers.
func (s *server) handleStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.node.Meta != nil {
		st, err := s.node.Meta.Status()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(st)
		return
	}
	json.NewEncoder(w).Encode(map[string]interface{}{
		"role":    s.node.Role,
		"members": len(s.node.Discovery.Members()),
	})
}

// handleNodes serves GET /nodes, returning all registered data peers.
func (s *server) handleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.node.Meta == nil {
		http.Error(w, "not a coordinator node", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.node.Meta.Nodes())
}

// handleSpaces serves GET /spaces and POST /spaces on coordinator nodes.
func (s *server) handleSpaces(w http.ResponseWriter, r *http.Request) {
	if s.node.Meta == nil {
		http.Error(w, "not a coordinator node", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	switch r.Method {
	case http.MethodGet:
		json.NewEncoder(w).Encode(s.node.Meta.Spaces())

	case http.MethodPost:
		if !s.node.Meta.IsLeader() {
			st, _ := s.node.Meta.Status()
			http.Error(w, fmt.Sprintf("not leader; try %s", st.Leader.Address), http.StatusServiceUnavailable)
			return
		}
		var req strata.CreateSpaceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.node.Meta.CreateSpace(req); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleSpaceKey handles /spaces/{space}/keys/{key} (GET/PUT routing) and
// /spaces/{space} (PATCH to update replicas).
func (s *server) handleSpaceKey(w http.ResponseWriter, r *http.Request) {
	if s.node.Meta == nil {
		http.Error(w, "not a coordinator node; use /partitions/{id}/keys/{key} directly", http.StatusServiceUnavailable)
		return
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/spaces/")

	// PATCH /spaces/{name} — update replication factor
	if r.Method == http.MethodPatch && !strings.Contains(trimmed, "/") {
		spaceName := trimmed
		if spaceName == "" {
			http.Error(w, "space name is required", http.StatusBadRequest)
			return
		}
		if !s.node.Meta.IsLeader() {
			st, _ := s.node.Meta.Status()
			http.Error(w, fmt.Sprintf("not leader; try %s", st.Leader.Address), http.StatusServiceUnavailable)
			return
		}
		var req struct {
			Replicas int32 `json:"replicas"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.node.Meta.UpdateSpaceReplicas(spaceName, req.Replicas); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// GET/PUT /spaces/{space}/keys/{key}
	parts := strings.SplitN(trimmed, "/keys/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		http.Error(w, "path must be /spaces/{space}/keys/{key}", http.StatusBadRequest)
		return
	}
	spaceName, key := parts[0], parts[1]

	target, err := s.routeKey(spaceName, key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	http.Redirect(w, r, target, http.StatusTemporaryRedirect)
}

// routeKey hashes the key to its shard, finds the partition leader in gossip,
// and returns the target URL on that leader's HTTP server.
func (s *server) routeKey(spaceName, key string) (string, error) {
	sp, ok := s.node.Meta.Space(spaceName)
	if !ok {
		return "", fmt.Errorf("space %q not found", spaceName)
	}
	shard := shardFor(key, sp.Shards)
	part, ok := sp.Partitions[shard]
	if !ok {
		return "", fmt.Errorf("no partition for shard %d", shard)
	}
	placement, ok := sp.Placement[shard]
	if !ok {
		return "", fmt.Errorf("no placement for shard %d", shard)
	}

	// prefer cached leader ID, fall back to designated leader from placement —
	// but only if that node is still a voter (it may have been removed).
	leaderID := part.LeaderID
	if leaderID == "" {
		leaderID = placement.Leader
	}
	if !partHasVoter(part.Voters, leaderID) {
		leaderID = "" // removed node; skip to live-voter fallback
	}

	members := s.node.Discovery.Members()
	// fast path: cached/designated leader is live
	if leaderID != "" {
		for _, m := range members {
			if m.Name == leaderID && m.HTTPAddr != "" {
				return fmt.Sprintf("http://%s/partitions/%d/keys/%s", m.HTTPAddr, part.GlobalID, key), nil
			}
		}
	}
	// slow path: leader not in gossip (node failed); try any live voter —
	// that node will redirect to the current Raft leader if it isn't one.
	voterSet := make(map[string]bool, len(part.Voters))
	for _, v := range part.Voters {
		voterSet[v] = true
	}
	for _, m := range members {
		if voterSet[m.Name] && m.HTTPAddr != "" {
			return fmt.Sprintf("http://%s/partitions/%d/keys/%s", m.HTTPAddr, part.GlobalID, key), nil
		}
	}
	return "", fmt.Errorf("no live voter for partition %d (last leader: %q)", part.GlobalID, leaderID)
}

// handlePartition serves GET/PUT /partitions/{partID}/keys/{key} on worker nodes.
func (s *server) handlePartition(w http.ResponseWriter, r *http.Request) {
	if s.node.Stores == nil {
		http.Error(w, "not a worker node", http.StatusServiceUnavailable)
		return
	}
	// parse /partitions/{partID}/keys/{key}
	parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/partitions/"), "/keys/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		http.Error(w, "path must be /partitions/{partID}/keys/{key}", http.StatusBadRequest)
		return
	}
	partID64, err := strconv.ParseInt(parts[0], 10, 16)
	if err != nil {
		http.Error(w, "invalid partition ID", http.StatusBadRequest)
		return
	}
	partID, key := int32(partID64), parts[1]

	st, ok := s.node.Stores.Store(partID)
	if !ok {
		http.Error(w, fmt.Sprintf("partition %d not bootstrapped on this node", partID), http.StatusServiceUnavailable)
		return
	}

	switch r.Method {
	case http.MethodGet:
		if err := st.CheckRead(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		// st.PartitionID is the space-local shard index used as the FSM registry key.
		// partID (GlobalID) is used only for StratumManager lookup.
		fsm, ok := s.reg.get(st.PartitionID)
		if !ok {
			http.Error(w, "FSM not ready", http.StatusServiceUnavailable)
			return
		}
		v, found := fsm.Get(key)
		if !found {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, v)

	case http.MethodPut:
		if !st.IsLeader() {
			if url := s.findLeaderHTTP(st.LeaderAddr(), r.URL.Path); url != "" {
				http.Redirect(w, r, url, http.StatusTemporaryRedirect)
				return
			}
			http.Error(w, fmt.Sprintf("not leader for partition %d; leader unknown", partID), http.StatusServiceUnavailable)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(kvCmd{Op: "set", Key: key, Value: string(body)}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := st.Apply(buf.Bytes()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// findLeaderHTTP translates a partition-specific Raft address (host:basePort+globalID)
// to the HTTP address of the data node that owns that Raft addr, using gossip membership.
// It picks the member whose base RaftPort is the largest value <= leaderRaftPort on the
// same host, which corresponds to the smallest globalID offset and therefore the correct node.
func (s *server) findLeaderHTTP(leaderRaftAddr, path string) string {
	if leaderRaftAddr == "" {
		return ""
	}
	lHost, lPortStr, err := net.SplitHostPort(leaderRaftAddr)
	if err != nil {
		return ""
	}
	lPort, err := strconv.Atoi(lPortStr)
	if err != nil {
		return ""
	}
	bestDiff := -1
	bestHTTP := ""
	for _, m := range s.node.Discovery.Members() {
		if m.Role != "data" || m.RaftAddr == "" || m.HTTPAddr == "" {
			continue
		}
		mHost, mPortStr, err := net.SplitHostPort(m.RaftAddr)
		if err != nil {
			continue
		}
		mPort, err := strconv.Atoi(mPortStr)
		if err != nil {
			continue
		}
		diff := lPort - mPort
		if mHost != lHost || diff < 0 || diff >= 1000 {
			continue
		}
		if bestDiff < 0 || diff < bestDiff {
			bestDiff = diff
			bestHTTP = m.HTTPAddr
		}
	}
	if bestHTTP == "" {
		return ""
	}
	return fmt.Sprintf("http://%s%s", bestHTTP, path)
}

// handleNode serves DELETE /nodes/{nodeID} on coordinator nodes.
// It calls RemoveNode which removes the node from all partition Raft groups
// and from the coordinator peer list.
func (s *server) handleNode(w http.ResponseWriter, r *http.Request) {
	if s.node.Meta == nil {
		http.Error(w, "not a coordinator node", http.StatusServiceUnavailable)
		return
	}
	nodeID := strings.TrimPrefix(r.URL.Path, "/nodes/")
	if nodeID == "" {
		http.Error(w, "path must be /nodes/{nodeID}", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodDelete:
		if !s.node.Meta.IsLeader() {
			st, _ := s.node.Meta.Status()
			http.Error(w, fmt.Sprintf("not leader; try %s", st.Leader.Address), http.StatusServiceUnavailable)
			return
		}
		if err := s.node.RemoveNode(nodeID); err != nil {
			if errors.Is(err, coordinator.ErrNotLeader) {
				// Leadership changed mid-removal; removal is idempotent so the
				// new leader will complete it cleanly on retry.
				st, _ := s.node.Meta.Status()
				http.Error(w, fmt.Sprintf("not leader; try %s", st.Leader.Address), http.StatusServiceUnavailable)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func partHasVoter(voters []string, id string) bool {
	for _, v := range voters {
		if v == id {
			return true
		}
	}
	return false
}

// shardFor maps a key to a 1-based shard index using FNV-32a hashing.
func shardFor(key string, numShards int32) int32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int32(h.Sum32()%uint32(numShards)) + 1
}
