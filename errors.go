package waraft

import (
	"errors"
	"fmt"
)

// Errors returned to clients and operators.
var (
	ErrNotLeader         = errors.New("waraft: not leader")
	ErrCommitStalled     = errors.New("waraft: commit stalled")
	ErrCommitQueueFull   = errors.New("waraft: commit queue full")
	ErrApplyQueueFull    = errors.New("waraft: apply queue full")
	ErrReadQueueFull     = errors.New("waraft: read queue full")
	ErrCancelled         = errors.New("waraft: cancelled")
	ErrTimeout           = errors.New("waraft: timeout")
	ErrStopped           = errors.New("waraft: server stopped")
	ErrInvalidState      = errors.New("waraft: invalid state")
	ErrIneligible        = errors.New("waraft: ineligible")
	ErrRejected          = errors.New("waraft: rejected")
	ErrInvalidTerm       = errors.New("waraft: invalid term")
	ErrInvalidConfig     = errors.New("waraft: invalid configuration")
	ErrAlreadyEnabled    = errors.New("waraft: already enabled")
	ErrAlreadyBootstrap  = errors.New("waraft: already bootstrapped")
	ErrNoQuorum          = errors.New("waraft: no quorum in current term")
	ErrConfigNotReady    = errors.New("waraft: previous configuration not yet committed")
	ErrConfigIndex       = errors.New("waraft: configuration index mismatch")
	ErrInvalidPeer       = errors.New("waraft: invalid peer")
	ErrNoValidPeer       = errors.New("waraft: no valid peer")
	ErrPeerLagging       = errors.New("waraft: peer lagging")
	ErrOversize          = errors.New("waraft: handover would be oversized")
	ErrDuplicateHandover = errors.New("waraft: handover already in progress")
	ErrNotParticipant    = errors.New("waraft: not a participant")
	ErrNotReady          = errors.New("waraft: peer not ready")
	ErrNotMember         = errors.New("waraft: not a member")
	ErrNotWitness        = errors.New("waraft: not a witness")
	ErrAlreadyMember     = errors.New("waraft: already a member")
	ErrAlreadyWitness    = errors.New("waraft: already a witness")
	ErrAlreadyParticip   = errors.New("waraft: already participating")
	ErrCannotRemoveSelf  = errors.New("waraft: cannot remove self")
	ErrCannotDemoteSelf  = errors.New("waraft: cannot demote self")
	ErrUnreachable       = errors.New("waraft: unreachable")
	ErrOutOfOrderApply   = errors.New("waraft: out of order apply")
	ErrSnapshotMismatch  = errors.New("waraft: snapshot position mismatch")
	ErrNoSnapshotSupport = errors.New("waraft: storage provider does not support this snapshot operation")
)

// RedirectError is returned for commits and reads that arrive at a leader
// that is handing leadership over to Peer.
type RedirectError struct{ Peer string }

func (e *RedirectError) Error() string { return fmt.Sprintf("waraft: redirect to %s", e.Peer) }

// FatalError describes an unrecoverable condition (for example a request to
// truncate committed log entries) that caused a server to disable itself.
type FatalError struct{ Reason string }

func (e *FatalError) Error() string { return "waraft: fatal: " + e.Reason }
