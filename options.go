package waraft

import (
	"log/slog"
	"time"
)

// MaxElectionWeight is the largest election weight. A replica with weight w
// uses an election timeout scaled by MaxElectionWeight/w, so heavier replicas
// time out (and therefore campaign) sooner. Weight 0 never campaigns.
const MaxElectionWeight = 10

// Tuning holds the per-table knobs. Zero values are replaced by the defaults
// from DefaultTuning (use the Disable* / explicit fields to turn features
// off where a zero value is meaningful).
type Tuning struct {
	// Queues / back-pressure.
	MaxPendingApplies             int
	MaxPendingApplyBytes          int64
	MaxPendingHighPriorityCommits int
	MaxPendingLowPriorityCommits  int
	MaxPendingReads               int

	// Elections.
	ElectionTimeoutMin  time.Duration
	ElectionTimeoutMax  time.Duration
	StartupGracePeriod  time.Duration
	PreVote             bool
	CheckQuorum         bool
	CandidateBuffer     bool // buffer commits/reads while a candidate
	PromotionGrace      time.Duration
	LivenessGracePeriod time.Duration
	StaleGraceEntries   int64
	LeaderStaleInterval time.Duration

	// Leader read lease. Zero disables lease reads.
	LeaderReadLease time.Duration

	// Replication.
	HeartbeatInterval     time.Duration
	HeartbeatMaxEntries   int
	HeartbeatMaxBytes     int
	CommitBatchInterval   time.Duration // zero disables batching
	CommitBatchMaxEntries int
	DisableCommitBatching bool

	// Apply.
	MaxConsecutiveApplyEntries int
	MaxConsecutiveApplyBytes   int
	StorageNotifyComplete      bool
	StorageNotifyBuffer        int
	WitnessApplyInterval       int

	// Log retention.
	MaxRetainedEntries   int64
	LogRotationInterval  int64
	LogRotationKeep      int64
	RotateByTrimIndex    bool
	SnapshotCatchupAfter int64 // follower lag (last - applied) that triggers snapshot catch-up

	// Handover.
	HandoverMaxEntries          int64
	HandoverMaxUnappliedEntries int64 // zero means use HandoverMaxEntries
	HandoverMaxBytes            int
	HandoverTimeout             time.Duration

	// Snapshot catch-up.
	SnapshotCatchupConcurrency int
	SnapshotCatchupBackoff     time.Duration
}

// DefaultTuning returns the WARaft default configuration values.
func DefaultTuning() Tuning {
	return Tuning{
		MaxPendingApplies:             1000,
		MaxPendingApplyBytes:          32_000_000,
		MaxPendingHighPriorityCommits: 1500,
		MaxPendingLowPriorityCommits:  250,
		MaxPendingReads:               5000,

		ElectionTimeoutMin:  5000 * time.Millisecond,
		ElectionTimeoutMax:  7500 * time.Millisecond,
		PromotionGrace:      60 * time.Second,
		LivenessGracePeriod: 30 * time.Second,
		StaleGraceEntries:   5000,
		LeaderStaleInterval: 180 * time.Second,

		HeartbeatInterval:     120 * time.Millisecond,
		HeartbeatMaxEntries:   15,
		HeartbeatMaxBytes:     1 << 20,
		CommitBatchInterval:   2 * time.Millisecond,
		CommitBatchMaxEntries: 15,

		MaxConsecutiveApplyEntries: 200,
		MaxConsecutiveApplyBytes:   200 * 4 * 1024,
		StorageNotifyComplete:      true,
		StorageNotifyBuffer:        100,
		WitnessApplyInterval:       5000,

		MaxRetainedEntries:   1_500_000,
		LogRotationInterval:  200_000,
		LogRotationKeep:      2_000_000,
		SnapshotCatchupAfter: 100_000,

		HandoverMaxEntries: 200,
		HandoverMaxBytes:   50 << 20,
		HandoverTimeout:    600 * time.Millisecond,

		SnapshotCatchupConcurrency: 5,
		SnapshotCatchupBackoff:     10 * time.Second,
	}
}

func (t Tuning) withDefaults() Tuning {
	d := DefaultTuning()
	setI := func(v *int, dv int) {
		if *v == 0 {
			*v = dv
		}
	}
	setI64 := func(v *int64, dv int64) {
		if *v == 0 {
			*v = dv
		}
	}
	setD := func(v *time.Duration, dv time.Duration) {
		if *v == 0 {
			*v = dv
		}
	}
	setI(&t.MaxPendingApplies, d.MaxPendingApplies)
	setI64(&t.MaxPendingApplyBytes, d.MaxPendingApplyBytes)
	setI(&t.MaxPendingHighPriorityCommits, d.MaxPendingHighPriorityCommits)
	setI(&t.MaxPendingLowPriorityCommits, d.MaxPendingLowPriorityCommits)
	setI(&t.MaxPendingReads, d.MaxPendingReads)
	setD(&t.ElectionTimeoutMin, d.ElectionTimeoutMin)
	if t.ElectionTimeoutMax == 0 {
		t.ElectionTimeoutMax = t.ElectionTimeoutMin * 3 / 2
	}
	setD(&t.StartupGracePeriod, t.ElectionTimeoutMin)
	setD(&t.PromotionGrace, d.PromotionGrace)
	setD(&t.LivenessGracePeriod, d.LivenessGracePeriod)
	setI64(&t.StaleGraceEntries, d.StaleGraceEntries)
	setD(&t.LeaderStaleInterval, d.LeaderStaleInterval)
	setD(&t.HeartbeatInterval, d.HeartbeatInterval)
	setI(&t.HeartbeatMaxEntries, d.HeartbeatMaxEntries)
	setI(&t.HeartbeatMaxBytes, d.HeartbeatMaxBytes)
	if !t.DisableCommitBatching {
		setD(&t.CommitBatchInterval, d.CommitBatchInterval)
	} else {
		t.CommitBatchInterval = 0
	}
	setI(&t.CommitBatchMaxEntries, d.CommitBatchMaxEntries)
	setI(&t.MaxConsecutiveApplyEntries, d.MaxConsecutiveApplyEntries)
	setI(&t.MaxConsecutiveApplyBytes, d.MaxConsecutiveApplyBytes)
	setI(&t.StorageNotifyBuffer, d.StorageNotifyBuffer)
	setI(&t.WitnessApplyInterval, d.WitnessApplyInterval)
	setI64(&t.MaxRetainedEntries, d.MaxRetainedEntries)
	setI64(&t.LogRotationInterval, d.LogRotationInterval)
	if t.LogRotationKeep == 0 {
		t.LogRotationKeep = t.LogRotationInterval * 10
	}
	setI64(&t.SnapshotCatchupAfter, d.SnapshotCatchupAfter)
	setI64(&t.HandoverMaxEntries, d.HandoverMaxEntries)
	setI(&t.HandoverMaxBytes, d.HandoverMaxBytes)
	setD(&t.HandoverTimeout, d.HandoverTimeout)
	setI(&t.SnapshotCatchupConcurrency, d.SnapshotCatchupConcurrency)
	setD(&t.SnapshotCatchupBackoff, d.SnapshotCatchupBackoff)
	return t
}

// Options configures a partition.
type Options struct {
	ID   PartitionID
	Self Identity
	// Dir is the partition's data directory (durable state, snapshots).
	Dir string

	// Leader eligibility for this node. Nil means eligible.
	LeaderEligible *bool
	// ElectionWeight in [0, MaxElectionWeight]. Nil means MaxElectionWeight.
	ElectionWeight *int

	Tuning Tuning

	Log          LogProvider
	Storage      StorageProvider
	Distribution Distribution
	Transport    SnapshotTransport // optional; enables snapshot catch-up
	Label        Labeler           // optional
	Metrics      Metrics           // optional
	Logger       *slog.Logger      // optional
}

func (o *Options) leaderEligible() bool { return o.LeaderEligible == nil || *o.LeaderEligible }

func (o *Options) electionWeight() int {
	if o.ElectionWeight == nil {
		return MaxElectionWeight
	}
	return *o.ElectionWeight
}

// Bool and Int are helpers for optional option fields.
func Bool(b bool) *bool { return &b }
func Int(i int) *int    { return &i }
