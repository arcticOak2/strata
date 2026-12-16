package worker

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/arcticOak2/strata/metrics"

	"github.com/hashicorp/raft"
)

// StratumManager holds all data Raft groups running on this worker node, one per partition.
type StratumManager struct {
	nodeID      string
	raftBaseDir string
	fsmFactory  func(partitionID int32) raft.FSM

	maxStaleRead time.Duration

	mu     sync.RWMutex
	strata map[int32]*Stratum
}

func NewStratumManager(nodeID, raftBaseDir string, fsmFactory func(partitionID int32) raft.FSM) *StratumManager {
	sm := &StratumManager{
		nodeID:      nodeID,
		raftBaseDir: raftBaseDir,
		fsmFactory:  fsmFactory,
		strata:      make(map[int32]*Stratum),
	}
	sm.recoverPartitions()
	return sm
}

// recoverPartitions scans the raftBaseDir for existing partition directories and
// re-opens each one so the strata map is populated on restart without any
// coordinator involvement.
func (sm *StratumManager) recoverPartitions() {
	if sm.fsmFactory == nil {
		return
	}
	entries, err := os.ReadDir(sm.raftBaseDir)
	if err != nil {
		return // base dir doesn't exist yet on a fresh node
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		var globalID int32
		if _, err := fmt.Sscanf(e.Name(), "partition-%d", &globalID); err != nil {
			continue
		}
		dir := filepath.Join(sm.raftBaseDir, e.Name())
		localPartID, raftBind, err := readStratumMeta(dir)
		if err != nil {
			log.Printf("stratum: skip recovery of %s: %v", e.Name(), err)
			continue
		}
		st := &Stratum{
			NodeID:      sm.nodeID,
			PartitionID: localPartID,
			RaftDir:     dir,
			RaftBind:    raftBind,
			FSM:         sm.fsmFactory(localPartID),
		}
		if _, err := st.Open(nil); err != nil {
			log.Printf("stratum: recover %s: %v", e.Name(), err)
			continue
		}
		sm.strata[globalID] = st
		log.Printf("stratum: recovered partition globalID=%d localPartID=%d", globalID, localPartID)
	}
}

// Bootstrap starts a data Raft group for the given partition. globalID is the
// cluster-unique partition identifier used as the map key and RaftDir path;
// localPartID is the space-local shard index passed to the FSM factory.
// Returns (true, nil) when the group was already running.
func (sm *StratumManager) Bootstrap(localPartID, globalID int32, voters []DataVoter, raftBind string) (bool, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	raftDir := fmt.Sprintf("%s/partition-%d", sm.raftBaseDir, globalID)
	if st, ok := sm.strata[globalID]; ok {
		if st.raft.State() != raft.Shutdown {
			return true, nil
		}
		// The Raft was removed from the voter set (e.g. during RF scale-down) and
		// shut itself down after replaying the RemoveServer log entry. The on-disk
		// log contains that committed removal, so simply re-opening would cause the
		// Raft to replay it and shut down again immediately. Delete the directory so
		// the node rejoins as a fresh member; the leader will send a snapshot.
		_ = st.Close()
		delete(sm.strata, globalID)
		if err := os.RemoveAll(raftDir); err != nil {
			return false, fmt.Errorf("clear stale raft dir for partition %d: %w", globalID, err)
		}
	}
	if sm.fsmFactory == nil {
		return false, fmt.Errorf("StratumManager: fsmFactory is nil")
	}
	st := &Stratum{
		NodeID:       sm.nodeID,
		PartitionID:  localPartID,
		RaftDir:      raftDir,
		RaftBind:     raftBind,
		FSM:          sm.fsmFactory(localPartID),
		MaxStaleRead: sm.maxStaleRead,
	}
	alreadyBootstrapped, err := st.Open(voters)
	if err != nil {
		return false, err
	}
	sm.strata[globalID] = st
	return alreadyBootstrapped, nil
}

// SetMaxStaleRead sets the limit for current and future partitions.
func (sm *StratumManager) SetMaxStaleRead(d time.Duration) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.maxStaleRead = d
	for _, st := range sm.strata {
		st.MaxStaleRead = d
	}
}

func (sm *StratumManager) Store(globalID int32) (*Stratum, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	st, ok := sm.strata[globalID]
	return st, ok
}

func (sm *StratumManager) addVoter(globalID int32, nodeID, raftAddr string) error {
	st, ok := sm.Store(globalID)
	if !ok {
		return fmt.Errorf("partition globalID=%d not found on this node", globalID)
	}
	return st.AddVoter(nodeID, raftAddr)
}

func (sm *StratumManager) removeVoter(globalID int32, nodeID string) error {
	st, ok := sm.Store(globalID)
	if !ok {
		return fmt.Errorf("partition globalID=%d not found on this node", globalID)
	}
	return st.removeVoter(nodeID)
}

// RunMetricsLoop periodically updates worker Prometheus metrics.
// It runs until the process exits; call it in a goroutine.
func (sm *StratumManager) RunMetricsLoop() {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for range t.C {
		sm.mu.RLock()
		total := len(sm.strata)
		leaders, candidates := 0, 0
		for _, st := range sm.strata {
			switch {
			case st.IsLeader():
				leaders++
			case st.IsCandidate():
				candidates++
			}
		}
		sm.mu.RUnlock()
		metrics.WorkerPartitions.Set(float64(total))
		metrics.WorkerPartitionLeaders.Set(float64(leaders))
		metrics.WorkerPartitionCandidates.Set(float64(candidates))
	}
}

func (sm *StratumManager) Close() error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	var errs []error
	for _, st := range sm.strata {
		if err := st.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
