package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	// --- coordinator ---

	CoordinatorIsLeader = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_coordinator_is_leader",
		Help: "1 if this coordinator node is the current Raft leader.",
	})

	CoordinatorLeaderChanges = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_coordinator_leader_changes_total",
		Help: "Total number of coordinator leadership transitions on this node.",
	})

	CoordinatorPeers = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_coordinator_peers",
		Help: "Number of data nodes currently registered with the coordinator.",
	})

	CoordinatorSpaces = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_coordinator_spaces",
		Help: "Number of spaces managed by the coordinator.",
	})

	CoordinatorPartitions = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_coordinator_partitions",
		Help: "Total number of partitions across all spaces.",
	})

	CoordinatorUnbootstrapped = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_coordinator_partitions_unbootstrapped",
		Help: "Number of partitions with bootstrapped=false (pending formation).",
	})

	// --- reconcile ---

	ReconcileRuns = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_reconcile_runs_total",
		Help: "Total number of reconcile loop iterations run by this coordinator node.",
	})

	ReconcileVotersAdded = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_reconcile_voters_added_total",
		Help: "Total number of partition voters added by the reconcile loop.",
	})

	ReconcileVotersRemoved = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_reconcile_voters_removed_total",
		Help: "Total number of partition voters removed by the reconcile loop.",
	})

	// --- gossip ---

	GossipMembers = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_gossip_members",
		Help: "Current number of live nodes in the gossip mesh.",
	})

	GossipJoins = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_gossip_node_joins_total",
		Help: "Total number of node join events observed by gossip.",
	})

	GossipLeaves = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_gossip_node_leaves_total",
		Help: "Total number of node leave/failure events observed by gossip.",
	})

	// --- worker ---

	WorkerPartitions = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_worker_partitions",
		Help: "Number of active partition Raft groups on this worker node.",
	})

	WorkerPartitionLeaders = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_worker_partition_leaders",
		Help: "Number of partitions for which this worker node is the current Raft leader.",
	})

	WorkerPartitionCandidates = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "strata_worker_partition_candidates",
		Help: "Number of partition Raft groups currently in leader election (candidate state); non-zero indicates quorum disruption.",
	})

	PartitionApplyDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "strata_partition_apply_duration_seconds",
		Help:    "Latency of partition Raft Apply (write) operations in seconds.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	})

	// --- bootstrap ---

	BootstrapAttempts = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_bootstrap_attempts_total",
		Help: "Total number of Bootstrap RPC attempts made by the coordinator.",
	})

	BootstrapFailures = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_bootstrap_failures_total",
		Help: "Total number of Bootstrap attempts that failed (no voter responded).",
	})

	// --- reconcile errors ---

	ReconcileErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "strata_reconcile_errors_total",
		Help: "Total number of errors encountered during reconcile partition iterations.",
	})

	// --- gossip by role ---

	GossipMembersByRole = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "strata_gossip_members_by_role",
		Help: "Current number of live gossip members by role (meta or data).",
	}, []string{"role"})

	// --- coordinator Raft latency ---

	CoordinatorRaftApplyDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "strata_coordinator_raft_apply_duration_seconds",
		Help:    "Latency of coordinator Raft Apply (metadata write) operations in seconds.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	})

	// --- node removals ---

	NodeRemovals = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "strata_node_removals_total",
		Help: "Total number of successful node removals by role (data or meta).",
	}, []string{"role"})
)

func init() {
	prometheus.MustRegister(
		CoordinatorIsLeader,
		CoordinatorLeaderChanges,
		CoordinatorPeers,
		CoordinatorSpaces,
		CoordinatorPartitions,
		CoordinatorUnbootstrapped,
		ReconcileRuns,
		ReconcileVotersAdded,
		ReconcileVotersRemoved,
		ReconcileErrors,
		GossipMembers,
		GossipJoins,
		GossipLeaves,
		GossipMembersByRole,
		WorkerPartitions,
		WorkerPartitionLeaders,
		WorkerPartitionCandidates,
		PartitionApplyDuration,
		BootstrapAttempts,
		BootstrapFailures,
		CoordinatorRaftApplyDuration,
		NodeRemovals,
	)
}
