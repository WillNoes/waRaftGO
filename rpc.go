package waraft

import "encoding/gob"

// RPC is a Raft message between replicas of the same partition. Term is the
// sender's current term; Body is one of the procedure types below.
type RPC struct {
	Term Term
	From Identity
	Body any
}

// Raft procedures.
type (
	AppendEntries struct {
		PrevLogIndex  Index
		PrevLogTerm   Term
		Entries       []LogEntry
		CommitIndex   Index
		TrimIndex     Index
		LeaderMTimeMs int64
	}
	AppendEntriesResponse struct {
		PrevLogIndex  Index
		Success       bool
		MatchIndex    Index
		LastApplied   Index
		LeaderMTimeMs int64
	}
	RequestPreVote struct{ Ref uint64 }
	PreVote        struct {
		Ref       uint64
		Vote      bool
		LastIndex Index
		LastTerm  Term
	}
	RequestVote struct {
		ElectionType     ElectionType
		LastIndex        Index
		LastTerm         Term
		CandidateMTimeMs int64
	}
	Vote struct {
		Vote             bool
		CandidateMTimeMs int64
	}
	Handover struct {
		Ref          uint64
		PrevLogIndex Index
		PrevLogTerm  Term
		Entries      []LogEntry
		LeaseEnabled bool
	}
	HandoverProceeding         struct{ Ref uint64 }
	HandoverProceedingResponse struct{ Ref uint64 }
	HandoverFailed             struct{ Ref uint64 }
	NotifyTerm                 struct{}
)

func init() {
	gob.Register(AppendEntries{})
	gob.Register(AppendEntriesResponse{})
	gob.Register(RequestPreVote{})
	gob.Register(PreVote{})
	gob.Register(RequestVote{})
	gob.Register(Vote{})
	gob.Register(Handover{})
	gob.Register(HandoverProceeding{})
	gob.Register(HandoverProceedingResponse{})
	gob.Register(HandoverFailed{})
	gob.Register(NotifyTerm{})
}

// Distribution delivers RPCs to replicas. Cast must not block for long and
// gives no delivery guarantee; Raft tolerates loss, duplication and
// reordering.
type Distribution interface {
	Cast(to Identity, id PartitionID, rpc RPC) error
}

// SnapshotTransport moves a snapshot directory to a peer and installs it
// there (by calling Partition.SnapshotAvailable on the receiving side).
type SnapshotTransport interface {
	SendSnapshot(to Identity, id PartitionID, dir string, pos LogPos) error
}
