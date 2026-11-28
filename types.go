// Package waraft is a Go port of WhatsApp's WARaft, a Raft consensus library
// for building replicated state machines.
//
// The design follows the Erlang original closely: every partition of a table
// is served by a small set of cooperating actors (a server state machine, a
// storage applier, an acceptor front-end and a set of shared queues), and the
// replicated log, the state machine, RPC distribution, snapshot transport,
// labels and metrics are all pluggable.
//
// Beyond textbook Raft the server implements the WARaft extensions: stalled
// and disabled states, witnesses, non-voting participants, single-step
// membership changes, leader handover, pre-vote, check-quorum, leader read
// leases, commit batching with high/low priority queues and back-pressure,
// and snapshot catch-up for lagging followers.
package waraft

import (
	"fmt"
	"sort"
	"time"
)

// Index is a position in the replicated log.
type Index = int64

// Term is a Raft term.
type Term = int64

// LogPos identifies a log entry by index and term.
type LogPos struct {
	Index Index
	Term  Term
}

func (p LogPos) String() string { return fmt.Sprintf("%d:%d", p.Index, p.Term) }

// Identity names a Raft replica: the server name together with the node it
// lives on. Peer bookkeeping (match indices, votes, ...) is keyed by Node, so
// every replica of a partition must live on a distinct node.
type Identity struct {
	Name string
	Node string
}

func (i Identity) String() string { return i.Name + "@" + i.Node }

// IsZero reports whether the identity is unset.
func (i Identity) IsZero() bool { return i.Name == "" && i.Node == "" }

// Priority of a commit request. High priority commits are appended first and
// have a larger admission quota.
type Priority int

const (
	High Priority = iota
	Low
)

func (p Priority) String() string {
	if p == Low {
		return "low"
	}
	return "high"
}

// Built-in commands. Any other value is an application command that is passed
// to the StorageProvider untouched.
type (
	// Noop is appended by a new leader to establish quorum in its term.
	Noop struct{}
	// NoopOmitted replaces application commands in entries sent to witnesses.
	NoopOmitted struct{}
	// ConfigCommand carries a new cluster configuration.
	ConfigCommand struct{ Config Config }
)

// ReadOpKey is the key used for the no-op entries that leaders append to
// establish a fresh quorum for strongly-consistent reads.
const ReadOpKey = "$read"

// Op is a keyed command submitted to the log.
type Op struct {
	Key     string
	Command any
}

// EntryOp is the payload stored in a log entry.
type EntryOp struct {
	Key     string
	Label   any
	Command any
}

// LogEntry is a single entry in the replicated log. An entry with a nil Op is
// a placeholder (for example the entry at the start of a reset log).
type LogEntry struct {
	Term Term
	Op   *EntryOp
}

// State is the state of a Raft server.
type State int

const (
	Stalled State = iota
	Leader
	Follower
	Candidate
	Disabled
	Witness
)

func (s State) String() string {
	switch s {
	case Stalled:
		return "stalled"
	case Leader:
		return "leader"
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Disabled:
		return "disabled"
	case Witness:
		return "witness"
	}
	return fmt.Sprintf("state(%d)", int(s))
}

// ElectionType describes the kind of election a candidate is running.
type ElectionType int

const (
	// NormalElection is subject to leader-liveness protection on voters.
	NormalElection ElectionType = iota
	// ForceElection bypasses liveness protection (used after handover).
	ForceElection
	// AllowedElection is a normal election that a voter has already verified
	// is not protected. It is never sent over the wire.
	AllowedElection
	electionHandover // internal: acknowledged lease-safe handover
)

func (e ElectionType) String() string {
	switch e {
	case NormalElection:
		return "normal"
	case ForceElection:
		return "force"
	case AllowedElection:
		return "allowed"
	case electionHandover:
		return "handover"
	}
	return "unknown"
}

// PartitionID identifies a partition of a table within an application.
type PartitionID struct {
	Application string
	Table       string
	Partition   int
}

func (p PartitionID) String() string {
	return fmt.Sprintf("%s/%s/%d", p.Application, p.Table, p.Partition)
}

// Result is the outcome of a commit or read.
type Result struct {
	Value any
	Err   error
}

// nowMs returns a monotonic millisecond clock shared by the whole process.
var clockStart = time.Now()

func nowMs() int64 { return time.Since(clockStart).Milliseconds() }

func sortIdentities(ids []Identity) {
	sort.Slice(ids, func(i, j int) bool {
		if ids[i].Name != ids[j].Name {
			return ids[i].Name < ids[j].Name
		}
		return ids[i].Node < ids[j].Node
	})
}
