package strata

import (
	"github.com/arcticOak2/strata/coordinator"
	"github.com/arcticOak2/strata/discovery"
	"github.com/arcticOak2/strata/worker"
)

// ErrNotLeader is returned when a write is attempted on a non-leader node.
// Identical to coordinator.ErrNotLeader; both check with errors.Is.
var ErrNotLeader = coordinator.ErrNotLeader

// ErrStaleRead is returned by Stratum.CheckRead.
var ErrStaleRead = worker.ErrStaleRead

type (
	CreateSpaceRequest = coordinator.CreateSpaceRequest
	Space              = coordinator.Space
	Peer               = coordinator.Peer
	Placement          = coordinator.Placement
	PartitionState     = coordinator.PartitionState
	TopologyView       = coordinator.TopologyView
)

type (
	Stratum        = worker.Stratum
	StratumManager = worker.StratumManager
	DataVoter      = worker.DataVoter
)

type (
	Gossip       = discovery.Gossip
	Member       = discovery.Member
	GossipConfig = discovery.GossipConfig
)
