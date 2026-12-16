package worker

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/arcticOak2/strata/coordinator"
	"github.com/arcticOak2/strata/metrics"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	bbolt "go.etcd.io/bbolt"
)

const dataRaftTimeout = 10 * time.Second
const metaBucket = "stratum-meta"

// DataVoter identifies one member of a data Raft group.
type DataVoter struct {
	ID       string
	RaftAddr string
}

// Stratum manages a single data Raft group for one partition.
type Stratum struct {
	NodeID      string
	PartitionID int32
	RaftDir     string
	RaftBind    string
	FSM         raft.FSM

	// MaxStaleRead limits how long a follower serves local reads after losing
	// its leader. 0 means no limit.
	MaxStaleRead time.Duration

	raft *raft.Raft
	bolt *raftboltdb.BoltStore
}

// Open starts the data Raft instance. Returns (true, nil) when BoltDB already existed.
func (st *Stratum) Open(voters []DataVoter) (alreadyBootstrapped bool, retErr error) {
	if st.FSM == nil {
		return false, fmt.Errorf("Stratum.FSM must be set before Open")
	}
	if err := os.MkdirAll(st.RaftDir, 0755); err != nil {
		return false, fmt.Errorf("mkdir %s: %w", st.RaftDir, err)
	}

	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(st.NodeID)

	addr, err := net.ResolveTCPAddr("tcp", st.RaftBind)
	if err != nil {
		return false, err
	}
	transport, err := raft.NewTCPTransport(st.RaftBind, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return false, err
	}
	defer func() {
		if retErr != nil {
			transport.Close()
		}
	}()

	snapshots, err := raft.NewFileSnapshotStore(st.RaftDir, 2, os.Stderr)
	if err != nil {
		return false, fmt.Errorf("snapshot store: %w", err)
	}

	boltDB, err := raftboltdb.New(raftboltdb.Options{
		Path: filepath.Join(st.RaftDir, "raft.db"),
	})
	if err != nil {
		return false, fmt.Errorf("bolt store: %w", err)
	}
	defer func() {
		if retErr != nil {
			boltDB.Close()
		}
	}()

	// Write the initial configuration directly to BoltDB before starting Raft.
	// This avoids going through the Raft goroutine (ra.BootstrapCluster blocks
	// until the follower processes it, causing deadlocks under lock contention).
	if len(voters) > 0 {
		servers := make([]raft.Server, len(voters))
		for i, v := range voters {
			servers[i] = raft.Server{
				ID:      raft.ServerID(v.ID),
				Address: raft.ServerAddress(v.RaftAddr),
			}
		}
		configuration := raft.Configuration{Servers: servers}
		if err := raft.BootstrapCluster(cfg, boltDB, boltDB, snapshots, transport, configuration); err != nil {
			if !errors.Is(err, raft.ErrCantBootstrap) {
				return false, fmt.Errorf("bootstrap: %w", err)
			}
			alreadyBootstrapped = true
		}
	}

	ra, err := raft.NewRaft(cfg, st.FSM, boltDB, boltDB, snapshots, transport)
	if err != nil {
		return false, fmt.Errorf("new raft: %w", err)
	}
	st.raft = ra
	st.bolt = boltDB

	if err := st.persistMeta(); err != nil {
		st.Close()
		st.raft = nil
		st.bolt = nil
		return false, fmt.Errorf("persist stratum meta: %w", err)
	}
	return alreadyBootstrapped, nil
}

// persistMeta writes localPartID and raftBind to a dedicated bucket in a
// separate bbolt file so the StratumManager can recover partitions on restart
// without coordinator involvement.
func (st *Stratum) persistMeta() error {
	db, err := bbolt.Open(filepath.Join(st.RaftDir, "stratum-meta.db"), 0600, nil)
	if err != nil {
		return err
	}
	defer db.Close()
	return db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte(metaBucket))
		if err != nil {
			return err
		}
		partID := make([]byte, 4)
		binary.BigEndian.PutUint32(partID, uint32(st.PartitionID))
		if err := b.Put([]byte("localPartID"), partID); err != nil {
			return err
		}
		return b.Put([]byte("raftBind"), []byte(st.RaftBind))
	})
}

func readStratumMeta(dir string) (localPartID int32, raftBind string, err error) {
	db, err := bbolt.Open(filepath.Join(dir, "stratum-meta.db"), 0600, &bbolt.Options{ReadOnly: true})
	if err != nil {
		return 0, "", err
	}
	defer db.Close()
	err = db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(metaBucket))
		if b == nil {
			return fmt.Errorf("bucket %q not found", metaBucket)
		}
		v := b.Get([]byte("localPartID"))
		if len(v) != 4 {
			return fmt.Errorf("invalid localPartID value")
		}
		localPartID = int32(binary.BigEndian.Uint32(v))
		raftBind = string(b.Get([]byte("raftBind")))
		if raftBind == "" {
			return fmt.Errorf("raftBind is empty")
		}
		return nil
	})
	return
}

// Apply commits cmd to the Raft log. Only the current leader accepts writes.
func (st *Stratum) Apply(cmd []byte) error {
	if st.raft.State() != raft.Leader {
		return coordinator.ErrNotLeader
	}
	start := time.Now()
	f := st.raft.Apply(cmd, dataRaftTimeout)
	metrics.PartitionApplyDuration.Observe(time.Since(start).Seconds())
	return f.Error()
}

func (st *Stratum) AddVoter(id, raftAddr string) error {
	if st.raft.State() != raft.Leader {
		leaderAddr, _ := st.raft.LeaderWithID()
		return fmt.Errorf("%w: redirect to %s", coordinator.ErrNotLeader, leaderAddr)
	}
	f := st.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(raftAddr), 0, dataRaftTimeout)
	return f.Error()
}

func (st *Stratum) removeVoter(id string) error {
	if st.raft.State() != raft.Leader {
		leaderAddr, _ := st.raft.LeaderWithID()
		return fmt.Errorf("%w: redirect to %s", coordinator.ErrNotLeader, leaderAddr)
	}
	cfg := st.raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return err
	}
	for _, srv := range cfg.Configuration().Servers {
		if srv.ID == raft.ServerID(id) {
			// Self-removal: transfer leadership away first so a remaining node
			// runs the removal. That node can Barrier+Snapshot afterwards without
			// shutting down. If we remove ourselves here, Barrier fails immediately
			// ("raft is already shutdown") and no snapshot is taken, leaving the
			// RemoveServer entry uncovered. Future re-joins then replay it and
			// shut down before the AddVoter entry can be applied.
			if id == st.NodeID {
				if err := st.raft.LeadershipTransfer().Error(); err != nil {
					log.Printf("leadership transfer before self-removal of %s: %v", id, err)
					// Only one voter left; nobody to transfer to. Fall through to
					// direct self-removal (no Barrier+Snapshot possible either way).
				} else {
					// Transfer succeeded: we are no longer leader. Return
					// ErrNotLeader so the coordinator retries on the new leader.
					leaderAddr, _ := st.raft.LeaderWithID()
					return fmt.Errorf("%w: redirect to %s", coordinator.ErrNotLeader, leaderAddr)
				}
			}
			if err := st.raft.RemoveServer(raft.ServerID(id), 0, dataRaftTimeout).Error(); err != nil {
				return err
			}
			// Barrier: wait for the FSM to apply the config change before
			// snapshotting ("cannot take snapshot now, wait until configuration
			// entry at N has been applied").
			if err := st.raft.Barrier(dataRaftTimeout).Error(); err != nil {
				log.Printf("barrier after remove voter %s: %v (non-fatal)", id, err)
				return nil
			}
			if err := st.raft.Snapshot().Error(); err != nil {
				log.Printf("snapshot after remove voter %s: %v (non-fatal)", id, err)
			}
			return nil
		}
	}
	return nil
}

// ErrStaleRead is returned by CheckRead.
var ErrStaleRead = errors.New("strata: no leader contact within max stale read")

// CheckRead returns ErrStaleRead if this node is a follower that hasn't heard
// from a leader within MaxStaleRead. Call it before reading the FSM.
func (st *Stratum) CheckRead() error {
	if st.MaxStaleRead <= 0 || st.raft == nil {
		return nil
	}
	if st.raft.State() == raft.Leader {
		return nil
	}
	last := st.raft.LastContact()
	if last.IsZero() || time.Since(last) > st.MaxStaleRead {
		return ErrStaleRead
	}
	return nil
}

func (st *Stratum) IsLeader() bool {
	return st.raft != nil && st.raft.State() == raft.Leader
}

func (st *Stratum) IsCandidate() bool {
	return st.raft != nil && st.raft.State() == raft.Candidate
}

func (st *Stratum) LeaderAddr() string {
	addr, _ := st.raft.LeaderWithID()
	return string(addr)
}

func (st *Stratum) Close() error {
	var err error
	if st.raft != nil {
		err = st.raft.Shutdown().Error()
	}
	if st.bolt != nil {
		if cerr := st.bolt.Close(); err == nil {
			err = cerr
		}
	}
	return err
}
