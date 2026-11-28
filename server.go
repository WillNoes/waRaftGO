package waraft

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

type evKind int

const (
	evRPC evKind = iota
	evCommit
	evRead
	evCall
	evTimeout
	evNotifyComplete
)

type event struct {
	kind evKind

	rpc RPC

	// commit / read
	op       Op
	prio     Priority
	command  any
	minIndex Index // -1 = none
	reply    replyFn

	// call
	call any
	resp chan callResult

	// timeout
	gen uint64
	tag string
}

type callResult struct {
	val any
	err error
}

// TermSpec selects a term for TriggerElection / Promote.
type TermSpec struct {
	kind   int // 0 exact, 1 current, 2 next(+offset)
	value  Term
	offset Term
}

// ExactTerm, CurrentTerm and NextTerm build TermSpecs.
func ExactTerm(t Term) TermSpec          { return TermSpec{kind: 0, value: t} }
func CurrentTerm() TermSpec              { return TermSpec{kind: 1} }
func NextTerm() TermSpec                 { return TermSpec{kind: 2, offset: 1} }
func NextTermOffset(off Term) TermSpec   { return TermSpec{kind: 2, offset: off} }
func (t TermSpec) resolve(cur Term) Term { return [...]Term{t.value, cur, cur + t.offset}[t.kind] }

type (
	cmdStatus          struct{}
	cmdConfig          struct{}
	cmdTriggerElection struct{ term TermSpec }
	cmdPromote         struct {
		term  TermSpec
		force bool
	}
	cmdResign       struct{}
	cmdAdjustConfig struct {
		action ConfigAction
		index  Index // -1 = any
		from   replyFn
	}
	cmdHandover struct {
		peer  string // node; "" = pick a candidate
		force bool
	}
	cmdHandoverCandidates struct{}
	cmdIsPeerReady        struct{ peer Identity }
	cmdEnable             struct{}
	cmdDisable            struct{ reason string }
	cmdBootstrap          struct {
		pos  LogPos
		cfg  Config
		data any
	}
	cmdSnapshotAvailable struct {
		dir string
		pos LogPos
	}
)

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

type pendingCommit struct {
	op    Op
	reply replyFn
}

type queuedCommit struct {
	reply replyFn
	prio  Priority
}

type handoverState struct {
	peer    string
	ref     uint64
	timeout int64
}

type leaseState int

const (
	leaseUnaffected leaseState = iota
	leaseInProgress
	leasePendingReconfirmation
)

// server is the Raft state machine of one replica. All fields are owned by
// the server goroutine.
type server struct {
	opts    *Options
	t       *Tuning
	self    Identity
	id      PartitionID
	log     *raftLog
	store   *storage
	q       *queues
	dist    Distribution
	label   Labeler
	metrics Metrics
	lg      *slog.Logger
	catchup *snapshotCatchup
	info    *info

	box      *mailbox[event]
	internal []event
	done     chan struct{}
	stopped  chan struct{}
	timer    *time.Timer
	timerGen uint64
	rng      *rand.Rand
	nextRef  uint64

	state State

	commitIndex  Index
	lastApplied  Index
	cachedConfig *struct {
		index Index
		cfg   Config
	}
	lastLabel any

	leaderQuorumTs      *int64
	leaderCommitIndex   *Index
	leaderCommitIndexTs *int64

	currentTerm      Term
	votedFor         string
	votes            map[string]bool
	preVoteRef       uint64
	preVotes         map[string]bool
	nextElectionType ElectionType
	handoverWait     uint64
	leader           *Identity

	serverStartTs int64
	stateStartTs  int64

	pendingHigh  []pendingCommit
	pendingLow   []pendingCommit
	pendingReads int
	queued       map[Index]queuedCommit

	nextIndices        map[string]Index
	matchIndices       map[string]Index
	lastAppliedIndices map[string]Index
	heartbeatSendTs    map[string]int64
	heartbeatReplyTs   map[string]int64

	firstCurrentTermLogIndex Index
	handover                 *handoverState
	handoverLease            leaseState

	disableReason string
}

func newServer(o *Options, l *raftLog, st *storage, q *queues, inf *info, lg *slog.Logger) *server {
	s := &server{
		opts:    o,
		t:       &o.Tuning,
		self:    o.Self,
		id:      o.ID,
		log:     l,
		store:   st,
		q:       q,
		dist:    o.Distribution,
		label:   o.Label,
		metrics: o.Metrics,
		lg:      lg,
		info:    inf,
		box:     newMailbox[event](),
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
		rng:     rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(len(o.Self.Node))<<32)),
		queued:  map[Index]queuedCommit{},
	}
	s.resetPeerMaps()
	return s
}

func (s *server) resetPeerMaps() {
	s.votes = map[string]bool{}
	s.preVotes = map[string]bool{}
	s.nextIndices = map[string]Index{}
	s.matchIndices = map[string]Index{}
	s.lastAppliedIndices = map[string]Index{}
	s.heartbeatSendTs = map[string]int64{}
}

// init loads persistent state and decides the initial state. It runs before
// the server goroutine starts.
func (s *server) init(storagePos LogPos) error {
	now := nowMs()
	s.commitIndex = storagePos.Index
	s.lastApplied = storagePos.Index
	s.currentTerm = storagePos.Term
	s.serverStartTs = now
	s.stateStartTs = now
	s.heartbeatReplyTs = map[string]int64{}
	if err := s.loadConfig(); err != nil {
		return err
	}
	switch ds, err := loadDurableState(s.opts.Dir); {
	case err == nil:
		if ds.CurrentTerm > s.currentTerm {
			s.currentTerm = ds.CurrentTerm
			s.votedFor = ds.VotedFor
		} else if ds.CurrentTerm == s.currentTerm {
			s.votedFor = ds.VotedFor
		}
		s.disableReason = ds.DisableReason
	case err == errNoState:
	default:
		return err
	}
	s.state = s.initialState()
	s.info.setTerm(s.currentTerm, "", "")
	s.info.setStatus(s.state, false, true, true)
	return nil
}

func (s *server) initialState() State {
	switch {
	case s.disableReason != "":
		return Disabled
	case s.lastApplied == 0, s.cachedConfig == nil:
		return Stalled
	case s.config().isSingleMember(s.self):
		return Candidate
	}
	return s.followerOrWitness()
}

func (s *server) start() {
	go s.run()
}

func (s *server) stop() {
	close(s.done)
	<-s.stopped
}

func (s *server) run() {
	defer close(s.stopped)
	defer func() {
		if s.timer != nil {
			s.timer.Stop()
		}
		s.cancelPendingAndQueued(ErrStopped)
		for _, ev := range s.box.close() {
			s.rejectEvent(ev, ErrStopped)
		}
	}()
	// Enter the initial state.
	s.enter(s.state, s.state)
	for {
		for len(s.internal) > 0 {
			ev := s.internal[0]
			s.internal = s.internal[1:]
			s.dispatch(ev)
		}
		evs, ok := s.box.take(s.done)
		if !ok {
			return
		}
		for _, ev := range evs {
			s.dispatch(ev)
			for len(s.internal) > 0 {
				iev := s.internal[0]
				s.internal = s.internal[1:]
				s.dispatch(iev)
			}
		}
	}
}

func (s *server) rejectEvent(ev event, err error) {
	switch ev.kind {
	case evCommit:
		s.q.commitDone(ev.reply, Result{Err: err}, ev.prio)
	case evRead:
		s.q.readDone(ev.reply, Result{Err: err})
	case evCall:
		if c, ok := ev.call.(cmdAdjustConfig); ok && c.from != nil {
			s.q.commitDone(c.from, Result{Err: err}, High)
		}
		ev.resp <- callResult{err: err}
	}
}

// send enqueues an event to this server from any goroutine.
func (s *server) send(ev event) bool {
	if !s.box.put(ev) {
		s.rejectEvent(ev, ErrStopped)
		return false
	}
	return true
}

func (s *server) callWith(c any, timeout time.Duration) (any, error) {
	resp := make(chan callResult, 1)
	if !s.send(event{kind: evCall, call: c, resp: resp}) {
		return nil, ErrStopped
	}
	var tc <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		tc = t.C
	}
	select {
	case r := <-resp:
		return r.val, r.err
	case <-tc:
		return nil, ErrTimeout
	}
}

// ---------------------------------------------------------------------------
// State machine plumbing (the gen_statem equivalent)
// ---------------------------------------------------------------------------

func (s *server) logf(level slog.Level, msg string, args ...any) {
	s.lg.Log(context.Background(), level, fmt.Sprintf("server[%s term %d %s] %s", s.self, s.currentTerm, s.state, msg), args...)
}

func (s *server) count(m string) { s.metrics.Count(s.id.Table, m) }

// setTimeout arms the state timeout, replacing any previous one.
func (s *server) setTimeout(d time.Duration, tag string) {
	s.timerGen++
	gen := s.timerGen
	if s.timer != nil {
		s.timer.Stop()
	}
	s.timer = time.AfterFunc(d, func() { s.box.put(event{kind: evTimeout, gen: gen, tag: tag}) })
}

func (s *server) cancelTimeout() {
	s.timerGen++
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

func (s *server) electionTimeout()  { s.setTimeout(s.randomElectionTimeout(), "election") }
func (s *server) heartbeatTimeout() { s.setTimeout(s.t.HeartbeatInterval, "heartbeat") }

func (s *server) randomElectionTimeout() time.Duration {
	min, max := s.t.ElectionTimeoutMin, s.t.ElectionTimeoutMax
	d := min
	if max > min {
		d = min + time.Duration(s.rng.Int63n(int64(max-min)))
	}
	if w := s.opts.electionWeight(); w > 0 && w <= MaxElectionWeight {
		return d * MaxElectionWeight / time.Duration(w)
	}
	return d * MaxElectionWeight
}

// next moves to a new state (running its enter handler). Moving to the
// current state is a no-op, as with gen_statem's next_state.
func (s *server) next(st State) {
	if st == s.state {
		return
	}
	prev := s.state
	s.cancelTimeout()
	s.state = st
	s.enter(st, prev)
}

// repeat re-runs the enter handler of the current state.
func (s *server) repeat() { s.enter(s.state, s.state) }

// postpone re-delivers an event once the current handler finishes, before
// any other queued event.
func (s *server) postpone(ev event) { s.internal = append([]event{ev}, s.internal...) }

func (s *server) enter(st, prev State) {
	if st != prev {
		s.logf(slog.LevelInfo, fmt.Sprintf("becomes %s from %s", st, prev))
	}
	s.count(st.String() + ".enter")
	switch st {
	case Stalled:
		s.enterState(st)
	case Leader:
		s.enterLeader()
	case Follower, Witness:
		s.enterState(st)
		s.electionTimeout()
	case Candidate:
		s.enterCandidate()
	case Disabled:
		if prev == Disabled {
			s.enterState(st)
			return
		}
		if s.disableReason == "" {
			s.disableReason = "No reason specified."
		}
		s.enterState(st)
		s.storeDurable()
	}
}

func (s *server) enterState(st State) {
	now := nowMs()
	s.stateStartTs = now
	s.handoverWait = 0
	if st == Leader {
		self := s.self
		s.leader = &self
	} else if s.leader != nil && *s.leader == s.self {
		s.leader = nil
	}
	if st != Leader {
		s.cancelPending(ErrNotLeader)
	}
	if st == Leader {
		s.leaderQuorumTs = &now
		s.heartbeatReplyTs = map[string]int64{}
	}
	s.updateTermInfo()
	s.updateStatus()
}

func (s *server) dispatch(ev event) {
	switch ev.kind {
	case evRPC:
		s.handleRPC(ev.rpc)
	case evTimeout:
		if ev.gen == s.timerGen {
			s.timer = nil
			s.onTimeout(ev.tag)
		}
	case evCommit:
		s.onCommit(ev)
	case evRead:
		s.onRead(ev)
	case evNotifyComplete:
		s.onNotifyComplete()
	case evCall:
		s.onCall(ev)
	}
}

// ---------------------------------------------------------------------------
// RPC handling
// ---------------------------------------------------------------------------

func (s *server) sendRPC(to Identity, body any) error { return s.sendRPCTerm(to, s.currentTerm, body) }

func (s *server) sendRPCTerm(to Identity, term Term, body any) error {
	if to == s.self {
		s.box.put(event{kind: evRPC, rpc: RPC{Term: term, From: s.self, Body: body}})
		return nil
	}
	if err := s.dist.Cast(to, s.id, RPC{Term: term, From: s.self, Body: body}); err != nil {
		s.count("server.cast.error")
		return err
	}
	return nil
}

func (s *server) sendToAllMembers(body any) {
	for _, m := range s.config().Membership {
		if m != s.self {
			_ = s.sendRPC(m, body)
		}
	}
}

func (s *server) handleRPC(r RPC) {
	if r.Term < s.currentTerm {
		if s.state != Disabled {
			_ = s.sendRPC(r.From, NotifyTerm{})
		}
		return
	}
	body := r.Body
	switch b := body.(type) {
	case RequestPreVote:
		// Pre-votes never advance the term.
		s.procedure(r.From, body)
		return
	case RequestVote:
		if b.ElectionType == NormalElection {
			now := nowMs()
			if !(s.leaderContactExpired(now) && s.startupHoldoffExpired(now)) {
				s.count("server.request_vote.drop")
				_ = s.sendRPCTerm(r.From, r.Term, Vote{Vote: false, CandidateMTimeMs: b.CandidateMTimeMs})
				return
			}
			b.ElectionType = AllowedElection
			body = b
		}
	}
	if r.Term > s.currentTerm {
		s.onAdvanceTerm(r.Term)
	}
	if _, ok := body.(NotifyTerm); ok {
		return
	}
	s.procedure(r.From, body)
}

func (s *server) onAdvanceTerm(term Term) {
	s.logf(slog.LevelInfo, fmt.Sprintf("advancing to new term %d", term))
	s.advanceTerm(term, "")
	switch s.state {
	case Leader, Candidate:
		s.next(s.followerOrWitness())
	default:
		s.repeat()
	}
}

func (s *server) procedure(from Identity, body any) {
	switch b := body.(type) {
	case HandoverProceeding:
		_ = s.sendRPC(from, HandoverProceedingResponse{Ref: b.Ref})
		return
	case HandoverProceedingResponse:
		if s.state != Follower {
			return
		}
	case AppendEntries, Handover:
		if s.leader == nil {
			l := from
			s.leader = &l
			s.logf(slog.LevelInfo, "leader is now "+from.String())
			s.updateTermInfo()
		}
	}
	switch s.state {
	case Stalled:
		s.stalledRPC(from, body)
	case Leader:
		s.leaderRPC(from, body)
	case Follower:
		s.followerRPC(from, body)
	case Candidate:
		s.candidateRPC(from, body)
	case Disabled:
		s.disabledRPC(from, body)
	case Witness:
		s.witnessRPC(from, body)
	}
}

func (s *server) stalledRPC(from Identity, body any) {
	if ae, ok := body.(AppendEntries); ok {
		// A stalled replica cannot accept entries, but it records the
		// leader's progress as liveness evidence.
		ci, now := ae.CommitIndex, nowMs()
		s.leaderCommitIndex, s.leaderCommitIndexTs = &ci, &now
		_ = s.sendRPC(from, AppendEntriesResponse{PrevLogIndex: ae.PrevLogIndex, Success: false, LeaderMTimeMs: ae.LeaderMTimeMs})
	}
}

func (s *server) leaderRPC(from Identity, body any) {
	switch b := body.(type) {
	case AppendEntriesResponse:
		s.leaderHandleAppendResponse(from, b)
	case RequestPreVote:
		s.handleRequestPreVote(from, b.Ref)
	case RequestVote:
		_ = s.sendRPC(from, Vote{Vote: false, CandidateMTimeMs: b.CandidateMTimeMs})
	case Handover:
		_ = s.sendRPC(from, HandoverFailed{Ref: b.Ref})
	case HandoverFailed:
		if s.handover != nil && s.handover.peer == from.Node && s.handover.ref == b.Ref {
			s.logf(slog.LevelInfo, "resuming normal operations after failed handover to "+from.String())
			s.handover = nil
			s.handoverLease = leaseUnaffected
		}
	}
}

func (s *server) leaderHandleAppendResponse(from Identity, r AppendEntriesResponse) {
	peer := from.Node
	s.updateHeartbeatReplyTs(peer, r.LeaderMTimeMs)
	if r.Success {
		next, ok := s.nextIndices[peer]
		if !ok {
			next = s.firstCurrentTermLogIndex
		}
		s.matchIndices[peer] = r.MatchIndex
		s.nextIndices[peer] = max(next, r.MatchIndex+1)
		s.lastAppliedIndices[peer] = r.LastApplied
		s.leaderAdvanceCommitIndex()
		s.leaderApplyLog()
	} else {
		s.count("leader.append.failure")
		s.leaderMaybeRequestSnapshot(peer, r.MatchIndex, r.LastApplied)
		// Trust the follower's reported log end: it may have installed a
		// snapshot since the last successful append.
		s.nextIndices[peer] = r.MatchIndex + 1
		s.lastAppliedIndices[peer] = r.LastApplied
		s.leaderApplyLog()
	}
	s.leaderMaybeHeartbeat()
}

func (s *server) followerRPC(from Identity, body any) {
	switch b := body.(type) {
	case AppendEntries:
		s.handoverWait = 0
		s.handleHeartbeat(from, b)
	case RequestPreVote:
		s.handleRequestPreVote(from, b.Ref)
	case RequestVote:
		s.handleRequestVote(from, b)
	case Handover:
		if s.leader != nil && *s.leader == from {
			s.followerHandover(from, b)
		}
	case HandoverProceedingResponse:
		if s.handoverWait != 0 && s.handoverWait == b.Ref {
			s.handoverWait = 0
			if s.opts.leaderEligible() && s.opts.electionWeight() != 0 {
				s.logf(slog.LevelInfo, "handover initiator acknowledged; starting force election")
				s.nextElectionType = electionHandover
				s.next(Candidate)
			} else {
				s.electionTimeout()
			}
		}
	}
}

func (s *server) followerHandover(from Identity, h Handover) {
	s.count("follower.handover")
	if !(s.opts.leaderEligible() && s.opts.electionWeight() != 0) {
		s.logf(slog.LevelInfo, "not considering handover due to being ineligible for leadership")
		_ = s.sendRPC(from, HandoverFailed{Ref: h.Ref})
		return
	}
	accepted, _, fatal := s.appendEntries(h.PrevLogIndex, h.PrevLogTerm, h.Entries)
	switch {
	case fatal != nil:
		_ = s.sendRPC(from, HandoverFailed{Ref: h.Ref})
		s.disableReason = fatal.Error()
		s.next(Disabled)
	case !accepted:
		s.count("follower.handover.rejected")
		_ = s.sendRPC(from, HandoverFailed{Ref: h.Ref})
	case s.isSelfWitness():
		_ = s.sendRPC(from, HandoverFailed{Ref: h.Ref})
		s.next(Witness)
	case h.LeaseEnabled:
		// Lease-safe handover: claim the next term (voting for ourselves)
		// and wait for the old leader to step down before campaigning, so
		// its read lease cannot overlap with our leadership.
		s.advanceTerm(s.currentTerm+1, s.self.Node)
		s.handoverWait = h.Ref
		_ = s.sendRPC(from, HandoverProceeding{Ref: h.Ref})
		s.setTimeout(s.t.HandoverTimeout, "handover_proceeding")
	default:
		s.logf(slog.LevelInfo, "starting election due to handover")
		s.nextElectionType = ForceElection
		s.next(Candidate)
	}
}

func (s *server) candidateRPC(from Identity, body any) {
	switch b := body.(type) {
	case AppendEntries, Handover:
		s.next(s.followerOrWitness())
		s.procedure(from, body)
	case RequestPreVote:
		s.handleRequestPreVote(from, b.Ref)
	case PreVote:
		if b.Ref != 0 && b.Ref == s.preVoteRef {
			s.candidateHandlePreVote(from, b)
		}
	case RequestVote:
		_ = s.sendRPC(from, Vote{Vote: false, CandidateMTimeMs: b.CandidateMTimeMs})
	case Vote:
		s.candidateHandleVote(from, b)
	}
}

func (s *server) candidateHandlePreVote(from Identity, b PreVote) {
	lastIndex := s.log.last()
	lastTerm := s.log.mustTerm(lastIndex)
	upToDate := lastTerm > b.LastTerm || (lastTerm == b.LastTerm && lastIndex >= b.LastIndex)
	s.preVotes[from.Node] = b.Vote && upToDate
	outcome, found := memberMajority(s.preVotes, s.config())
	if !found {
		return
	}
	if outcome {
		if s.electionAllowed(nowMs(), NormalElection) {
			s.count("candidate.pre_vote.passed")
			s.candidateStartElection(NormalElection)
		} else {
			s.count("candidate.pre_vote.election_guarded")
			s.electionTimeout()
		}
		return
	}
	s.count("candidate.pre_vote.failed")
	s.next(s.followerOrWitness())
}

func (s *server) candidateHandleVote(from Identity, b Vote) {
	s.votes[from.Node] = b.Vote
	s.updateHeartbeatReplyTs(from.Node, b.CandidateMTimeMs)
	outcome, found := memberMajority(s.votes, s.config())
	if !found {
		return
	}
	if outcome {
		s.logf(slog.LevelInfo, fmt.Sprintf("is becoming leader after %d ms", nowMs()-s.stateStartTs))
		s.count("candidate.elected")
		s.next(Leader)
	} else {
		s.count("candidate.rejected")
		s.next(s.followerOrWitness())
	}
}

func (s *server) disabledRPC(from Identity, body any) {
	if b, ok := body.(RequestVote); ok {
		_ = s.sendRPC(from, Vote{Vote: false, CandidateMTimeMs: b.CandidateMTimeMs})
	}
}

func (s *server) witnessRPC(from Identity, body any) {
	switch b := body.(type) {
	case AppendEntries:
		s.handleHeartbeat(from, b)
	case Handover:
		_ = s.sendRPC(from, HandoverFailed{Ref: b.Ref})
	case RequestPreVote:
		s.handleRequestPreVote(from, b.Ref)
	case RequestVote:
		s.handleRequestVote(from, b)
	}
}

// ---------------------------------------------------------------------------
// Timeouts
// ---------------------------------------------------------------------------

func (s *server) onTimeout(tag string) {
	switch s.state {
	case Leader:
		if s.handover != nil {
			if nowMs() > s.handover.timeout {
				s.logf(slog.LevelInfo, "handover to "+s.handover.peer+" timed out")
				// The target's fate is unknown, so require a fresh quorum
				// before the read lease may be used again.
				s.handover = nil
				s.handoverLease = leasePendingReconfirmation
				s.heartbeatReplyTs = map[string]int64{}
				s.leaderHeartbeat()
			} else {
				s.updateStatus()
				s.heartbeatTimeout()
			}
			return
		}
		s.leaderHeartbeat()
	case Follower:
		if tag == "handover_proceeding" && s.handoverWait != 0 {
			s.logf(slog.LevelInfo, "handover acknowledgement timed out")
			s.handoverWait = 0
			s.electionTimeout()
			return
		}
		s.count("follower.timeout")
		if s.candidateEligible() {
			s.logf(slog.LevelInfo, fmt.Sprintf("times out and starts election at %d", s.log.last()))
			s.next(Candidate)
		} else {
			s.repeat()
		}
	case Candidate:
		if s.candidateEligible() {
			s.repeat()
		} else {
			s.next(s.followerOrWitness())
		}
	case Witness:
		s.updateStatus()
		s.electionTimeout()
	}
}

// ---------------------------------------------------------------------------
// Leader
// ---------------------------------------------------------------------------

func (s *server) enterLeader() {
	s.enterState(Leader)
	last := s.log.last()
	if e, ok := s.log.get(last); ok && e.Op != nil {
		s.lastLabel = e.Op.Label
	} else {
		s.lastLabel = s.loadLabelState()
	}
	s.firstCurrentTermLogIndex = last + 1
	s.handoverLease = leaseUnaffected
	if !s.hasPendingCommits() {
		// Establish quorum in the new term with a no-op.
		entry := s.makeLogEntry(Op{Key: s.newKey(), Command: Noop{}})
		if err := s.log.append([]LogEntry{entry}, true, High); err != nil {
			s.fatal(fmt.Sprintf("failed to append leader no-op: %v", err))
			return
		}
	}
	s.leaderCommitAndReplicate()
	s.heartbeatTimeout()
}

func (s *server) newKey() string {
	s.nextRef++
	return fmt.Sprintf("%s#%d#%d", s.self.Node, s.currentTerm, s.nextRef)
}

func (s *server) newRef() uint64 {
	s.nextRef++
	return uint64(s.rng.Int63())<<1 | 1
}

func (s *server) loadLabelState() any {
	if s.label == nil {
		return nil
	}
	l, err := s.store.label()
	if err != nil {
		s.logf(slog.LevelWarn, "failed to load label state", "err", err)
	}
	return l
}

func (s *server) makeLogEntry(op Op) LogEntry {
	e := &EntryOp{Key: op.Key, Command: op.Command}
	if s.label != nil {
		switch op.Command.(type) {
		case Noop, ConfigCommand:
		default:
			s.lastLabel = s.label.NewLabel(s.lastLabel, op.Command)
			e.Label = s.lastLabel
		}
	}
	return LogEntry{Term: s.currentTerm, Op: e}
}

func (s *server) leaderAdvanceCommitIndex() {
	all := make(map[string]int64, len(s.matchIndices)+1)
	for k, v := range s.matchIndices {
		all[k] = v
	}
	all[s.self.Node] = s.log.last()
	q, ok := memberQuorum(all, s.config())
	switch {
	case !ok:
	case q < s.firstCurrentTermLogIndex:
		// Only entries from the current term commit by counting replicas.
		s.count("apply.delay.old")
	case q > s.commitIndex:
		now := nowMs()
		s.commitIndex = q
		s.leaderCommitIndex, s.leaderCommitIndexTs = &q, &now
	}
}

func (s *server) leaderApplyLog() {
	trim := int64(math.MaxInt64)
	for _, p := range s.config().ParticipantList() {
		v := s.matchIndices[p.Node]
		if p == s.self {
			v = s.lastApplied
		}
		trim = min(trim, v)
	}
	s.applyLog(trim)
}

func (s *server) leaderBatchOrHeartbeat() {
	if s.t.CommitBatchInterval > 0 && s.pendingCount() <= s.t.CommitBatchMaxEntries {
		s.count("commit.batch.delay")
		s.setTimeout(s.t.CommitBatchInterval, "batch_commit")
		return
	}
	s.leaderHeartbeat()
}

func (s *server) leaderMaybeHeartbeat() {
	if s.state != Leader {
		return
	}
	should := s.handover == nil
	if should && len(s.heartbeatSendTs) > 0 {
		var latest int64 = math.MinInt64
		for _, ts := range s.heartbeatSendTs {
			latest = max(latest, ts)
		}
		should = nowMs()-latest > s.t.HeartbeatInterval.Milliseconds()
	}
	if should {
		s.leaderHeartbeat()
	} else {
		s.heartbeatTimeout()
	}
}

func (s *server) leaderHeartbeat() {
	switch reason := s.leaderEligibility(); reason {
	case "eligible":
		s.leaderCommitAndReplicate()
		s.updateStatus()
		s.heartbeatTimeout()
	default:
		s.count("leader.resign." + reason)
		s.logf(slog.LevelInfo, "resigns from leadership because this node is "+reason)
		s.next(s.followerOrWitness())
	}
}

func (s *server) leaderEligibility() string {
	if !s.opts.leaderEligible() || !s.isSelfMember() {
		return "ineligible"
	}
	if s.t.CheckQuorum {
		if s.leaderQuorumTs == nil || nowMs()-*s.leaderQuorumTs > s.t.LivenessGracePeriod.Milliseconds() {
			return "stale"
		}
	}
	return "eligible"
}

func (s *server) leaderCommitAndReplicate() {
	s.count("leader.heartbeat")
	s.commitPending(High)
	s.commitPending(Low)
	if s.state != Leader {
		return
	}
	if s.config().isSingleMember(s.self) {
		s.leaderAdvanceCommitIndex()
		s.leaderApplyLog()
		s.updateQuorumTs(nowMs())
	}
	for _, p := range s.config().ParticipantList() {
		if p != s.self {
			s.leaderReplicateToPeer(p)
		}
	}
}

func (s *server) leaderReplicateToPeer(p Identity) {
	now := nowMs()
	node := p.Node
	next, ok := s.nextIndices[node]
	if !ok {
		next = s.firstCurrentTermLogIndex
	}
	prev := next - 1
	s.heartbeatSendTs[node] = now
	last := s.log.last()
	prevTerm, ok := s.log.term(prev)
	if !ok {
		// The entry the follower needs is not in our log (trimmed or past
		// the end). Send an empty heartbeat at our log end; the follower's
		// response tells us where it is, possibly triggering a snapshot.
		s.count("leader.heartbeat.not_ready")
		_ = s.sendRPC(p, AppendEntries{PrevLogIndex: last, PrevLogTerm: s.log.mustTerm(last),
			CommitIndex: s.commitIndex, LeaderMTimeMs: now})
		return
	}
	cfg := s.config()
	var entries []LogEntry
	if cfg.IsWitness(p) {
		// Witnesses only need entries that a data replica already has.
		var maxMatch Index
		for _, m := range cfg.FullMembers() {
			maxMatch = max(maxMatch, s.matchIndices[m.Node])
		}
		limit := min(int64(s.t.HeartbeatMaxEntries), max(0, maxMatch-next+1))
		raw := s.log.entries(next, int(limit), s.t.HeartbeatMaxBytes)
		entries = stubEntries(raw)
	} else {
		entries = s.log.entries(next, s.t.HeartbeatMaxEntries, s.t.HeartbeatMaxBytes)
	}
	trim := last
	for _, pp := range cfg.ParticipantList() {
		v := s.matchIndices[pp.Node]
		if pp == s.self {
			v = last
		}
		trim = min(trim, v)
	}
	err := s.sendRPC(p, AppendEntries{PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: entries,
		CommitIndex: s.commitIndex, TrimIndex: trim, LeaderMTimeMs: now})
	if err == nil {
		// Pipelining: assume delivery; a failed response resets next.
		s.nextIndices[node] = prev + Index(len(entries)) + 1
	}
}

func stubEntries(in []LogEntry) []LogEntry {
	out := make([]LogEntry, len(in))
	for i, e := range in {
		out[i] = e
		if e.Op == nil {
			continue
		}
		op := *e.Op
		switch op.Command.(type) {
		case ConfigCommand:
		case Noop:
			if op.Key == ReadOpKey {
				op.Command = NoopOmitted{}
			}
		default:
			op.Command = NoopOmitted{}
		}
		out[i].Op = &op
	}
	return out
}

func (s *server) hasPendingCommits() bool { return len(s.pendingHigh) > 0 || len(s.pendingLow) > 0 }

func (s *server) pendingCount() int {
	return max(len(s.pendingHigh)+len(s.pendingLow), s.pendingReads)
}

func (s *server) addPending(ev event) {
	pc := pendingCommit{op: ev.op, reply: ev.reply}
	if ev.prio == Low {
		s.pendingLow = append(s.pendingLow, pc)
	} else {
		s.pendingHigh = append(s.pendingHigh, pc)
	}
}

// commitPending appends the pending commits of one priority to the log (or a
// read no-op if only reads are pending).
func (s *server) commitPending(prio Priority) {
	if !s.hasPendingCommits() && s.pendingReads == 0 {
		return
	}
	pending := s.pendingHigh
	if prio == Low {
		pending = s.pendingLow
	}
	savedLabel := s.lastLabel
	var entries []LogEntry
	if !s.hasPendingCommits() {
		entries = []LogEntry{s.makeLogEntry(Op{Key: ReadOpKey, Command: Noop{}})}
	} else {
		for _, pc := range pending {
			entries = append(entries, s.makeLogEntry(pc.op))
		}
	}
	if len(entries) == 0 {
		return
	}
	switch err := s.log.append(entries, false, prio); {
	case err == nil:
		last := s.log.last()
		first := last - Index(len(entries)) + 1
		if s.hasPendingCommits() {
			for k, pc := range pending {
				s.queued[first+Index(k)] = queuedCommit{reply: pc.reply, prio: prio}
			}
		}
		s.pendingReads = 0
		if prio == Low {
			s.pendingLow = nil
		} else {
			s.pendingHigh = nil
		}
	case err == ErrAppendSkipped:
		s.lastLabel = savedLabel
		s.metrics.CountV(s.id.Table, "commit.skipped", int64(len(entries)))
		s.cancelPending(ErrCommitStalled)
	default:
		s.lastLabel = savedLabel
		s.fatal(fmt.Sprintf("log append failed: %v", err))
	}
}

func (s *server) cancelPending(err error) {
	for _, pc := range s.pendingHigh {
		s.q.commitDone(pc.reply, Result{Err: err}, High)
	}
	for _, pc := range s.pendingLow {
		s.q.commitDone(pc.reply, Result{Err: err}, Low)
	}
	if s.pendingReads > 0 {
		s.store.cancelReads(err)
	}
	s.pendingHigh, s.pendingLow, s.pendingReads = nil, nil, 0
}

func (s *server) cancelPendingAndQueued(err error) {
	s.cancelPending(err)
	for i, qc := range s.queued {
		s.q.commitDone(qc.reply, Result{Err: err}, qc.prio)
		delete(s.queued, i)
	}
}

func (s *server) cancelQueued(from, to Index, err error) {
	for i := from; i <= to && len(s.queued) > 0; i++ {
		if qc, ok := s.queued[i]; ok {
			s.q.commitDone(qc.reply, Result{Err: err}, qc.prio)
			delete(s.queued, i)
		}
	}
}

// ---------------------------------------------------------------------------
// Followers: AppendEntries
// ---------------------------------------------------------------------------

func (s *server) handleHeartbeat(leader Identity, ae AppendEntries) {
	accepted, match, fatal := s.appendEntries(ae.PrevLogIndex, ae.PrevLogTerm, ae.Entries)
	if fatal != nil {
		s.disableReason = fatal.Error()
		s.next(Disabled)
		return
	}
	adjustedApplied := max(0, s.lastApplied-s.q.applyQueueSize())
	_ = s.sendRPC(leader, AppendEntriesResponse{PrevLogIndex: ae.PrevLogIndex, Success: accepted,
		MatchIndex: match, LastApplied: adjustedApplied, LeaderMTimeMs: ae.LeaderMTimeMs})
	now, ci := nowMs(), ae.CommitIndex
	s.leaderCommitIndexTs, s.leaderCommitIndex = &now, &ci
	if accepted {
		trim := int64(math.MaxInt64)
		if s.t.RotateByTrimIndex {
			trim = ae.TrimIndex
		}
		s.commitIndex = max(s.commitIndex, min(ae.CommitIndex, match))
		s.applyLog(trim)
	}
	s.updateStatus()
	if st := s.followerOrWitness(); st != s.state {
		s.next(st)
	} else {
		s.electionTimeout()
	}
}

// appendEntries reconciles the local log with entries following prevIndex.
func (s *server) appendEntries(prevIndex Index, prevTerm Term, entries []LogEntry) (bool, Index, error) {
	n := Index(len(entries))
	all := append([]LogEntry{{Term: prevTerm}}, entries...)
	res, conflict, newEntries := s.log.checkHeartbeat(prevIndex, all)
	last := s.log.last()
	switch res {
	case hbOutOfRange:
		if n != 0 {
			s.count("heartbeat.skip.out_of_range")
		}
		return false, last, nil
	case hbOK:
		if len(newEntries) == 0 {
			return true, prevIndex + n, nil
		}
		switch err := s.log.append(newEntries, false, High); {
		case err == nil:
			return true, prevIndex + n, nil
		case err == ErrAppendSkipped:
			return false, last, nil
		default:
			return false, last, &FatalError{Reason: fmt.Sprintf("log append failed: %v", err)}
		}
	}
	// Conflict.
	if conflict <= s.commitIndex {
		local, _ := s.log.term(conflict)
		s.count("heartbeat.error.corruption.excessive_truncation")
		return false, 0, &FatalError{Reason: fmt.Sprintf(
			"heartbeat at %d to %d in term %d required truncating past %d (term %d vs %d) when entries up to %d were committed",
			prevIndex, prevIndex+n, s.currentTerm, conflict, newEntries[0].Term, local, s.commitIndex)}
	}
	s.logf(slog.LevelInfo, fmt.Sprintf("truncating local log ending at %d to before %d", last, conflict))
	if err := s.log.truncate(conflict); err != nil {
		s.count("heartbeat.truncate.error")
		return false, last, nil
	}
	s.cancelQueued(conflict, last, ErrNotLeader)
	if conflict == prevIndex {
		return false, s.log.last(), nil
	}
	switch err := s.log.append(newEntries, false, High); {
	case err == nil:
		return true, prevIndex + n, nil
	case err == ErrAppendSkipped:
		return false, s.log.last(), nil
	default:
		return false, s.log.last(), &FatalError{Reason: fmt.Sprintf("log append failed: %v", err)}
	}
}

// ---------------------------------------------------------------------------
// Applying committed entries
// ---------------------------------------------------------------------------

// applyLog sends a bounded batch of committed entries to storage and then
// rotates the log, retaining entries at or after trimIndex.
func (s *server) applyLog(trimIndex Index) {
	if s.commitIndex <= s.lastApplied {
		return
	}
	if s.q.applyQueueFull() {
		s.count("apply.delay")
		return
	}
	limited := min(s.commitIndex, s.lastApplied+Index(s.t.MaxConsecutiveApplyEntries))
	witness := s.isSelfWitness()
	bytes := 0
	for i := s.lastApplied + 1; i <= limited; i++ {
		e, ok := s.log.get(i)
		if !ok {
			s.fatal(fmt.Sprintf("log entry %d missing from log covering %d to %d", i, s.log.first(), s.log.last()))
			return
		}
		size := entrySize(e)
		if i > s.lastApplied+1 && bytes+size > s.t.MaxConsecutiveApplyBytes {
			break
		}
		bytes += size
		s.applyOp(i, e, size, witness)
	}
	rotate := max(limited-s.t.MaxRetainedEntries, min(s.lastApplied, trimIndex))
	s.log.rotate(rotate)
}

func (s *server) applyOp(i Index, e LogEntry, size int, witness bool) {
	if e.Op == nil {
		e.Op = &EntryOp{Command: Noop{}}
	}
	qc, ok := s.queued[i]
	if ok {
		delete(s.queued, i)
	} else {
		qc = queuedCommit{prio: High}
	}
	s.q.reserveApply(size)
	s.store.apply(&applyRecord{index: i, entry: e, size: size, reply: qc.reply, prio: qc.prio, witness: witness})
	s.lastApplied = i
	if c, ok := e.Op.Command.(ConfigCommand); ok {
		s.cachedConfig = &struct {
			index Index
			cfg   Config
		}{i, c.Config}
	}
}

func (s *server) onNotifyComplete() {
	switch s.state {
	case Leader, Follower, Witness:
	default:
		return
	}
	if s.q.applyQueueSize() > int64(s.t.StorageNotifyBuffer) {
		return
	}
	if s.state == Leader {
		s.leaderApplyLog()
	} else {
		s.applyLog(math.MaxInt64)
	}
}

// ---------------------------------------------------------------------------
// Elections
// ---------------------------------------------------------------------------

func (s *server) enterCandidate() {
	if s.nextElectionType == electionHandover {
		s.nextElectionType = NormalElection
		s.enterState(Candidate)
		s.candidateRequestVotes(ForceElection)
		return
	}
	et := s.nextElectionType
	s.nextElectionType = NormalElection
	s.enterState(Candidate)
	now := nowMs()
	switch {
	case !s.electionAllowed(now, et):
		s.electionTimeout()
	case et == NormalElection && s.t.PreVote:
		s.preVoteRef = s.newRef()
		s.preVotes = map[string]bool{s.self.Node: true}
		s.sendToAllMembers(RequestPreVote{Ref: s.preVoteRef})
		s.electionTimeout()
		if _, found := memberMajority(s.preVotes, s.config()); found {
			s.candidateStartElection(NormalElection) // single member
		}
	default:
		s.candidateStartElection(et)
	}
}

func (s *server) candidateStartElection(et ElectionType) {
	s.advanceTerm(s.currentTerm+1, s.self.Node)
	s.candidateRequestVotes(et)
}

func (s *server) candidateRequestVotes(et ElectionType) {
	lastIndex := s.log.last()
	lastTerm := s.log.mustTerm(lastIndex)
	s.logf(slog.LevelInfo, fmt.Sprintf("starts %s election at %d:%d", et, lastIndex, lastTerm))
	now := nowMs()
	s.sendToAllMembers(RequestVote{ElectionType: et, LastIndex: lastIndex, LastTerm: lastTerm, CandidateMTimeMs: now})
	_ = s.sendRPC(s.self, Vote{Vote: true, CandidateMTimeMs: now})
	s.electionTimeout()
}

func (s *server) handleRequestPreVote(from Identity, ref uint64) {
	idx := s.log.last()
	now := nowMs()
	allowed := s.leaderContactExpired(now) && s.startupHoldoffExpired(now)
	_ = s.sendRPC(from, PreVote{Ref: ref, Vote: allowed, LastIndex: idx, LastTerm: s.log.mustTerm(idx)})
}

func (s *server) handleRequestVote(from Identity, rv RequestVote) {
	if s.votedFor != "" && s.votedFor != from.Node {
		_ = s.sendRPC(from, Vote{Vote: false, CandidateMTimeMs: rv.CandidateMTimeMs})
		return
	}
	idx := s.log.last()
	term := s.log.mustTerm(idx)
	upToDate := rv.LastTerm > term || (rv.LastTerm == term && rv.LastIndex >= idx)
	if !upToDate {
		s.logf(slog.LevelInfo, fmt.Sprintf("refuses to vote for %s with outdated log %d:%d vs local %d:%d",
			from, rv.LastIndex, rv.LastTerm, idx, term))
		_ = s.sendRPC(from, Vote{Vote: false, CandidateMTimeMs: rv.CandidateMTimeMs})
		return
	}
	if s.votedFor == "" {
		s.votedFor = from.Node
		s.storeDurable() // persist the vote before answering
	}
	_ = s.sendRPC(from, Vote{Vote: true, CandidateMTimeMs: rv.CandidateMTimeMs})
}

func (s *server) advanceTerm(term Term, votedFor string) {
	if term <= s.currentTerm {
		return
	}
	s.currentTerm = term
	s.votedFor = votedFor
	s.preVoteRef = 0
	s.leader = nil
	s.resetPeerMaps()
	s.handover = nil
	s.handoverWait = 0
	s.handoverLease = leaseUnaffected
	s.updateTermInfo()
	s.storeDurable()
}

func (s *server) storeDurable() {
	if err := storeDurableState(s.opts.Dir, durableState{CurrentTerm: s.currentTerm, VotedFor: s.votedFor,
		DisableReason: s.disableReason}); err != nil {
		s.logf(slog.LevelError, "failed to persist durable state", "err", err)
	}
}

func (s *server) candidateEligible() bool {
	return s.opts.leaderEligible() && s.isSelfMember() && s.opts.electionWeight() != 0 &&
		s.electionAllowed(nowMs(), NormalElection)
}

func (s *server) electionAllowed(now int64, et ElectionType) bool {
	if et != NormalElection {
		return true
	}
	return s.leaderContactExpired(now) && (s.config().isSingleMember(s.self) || s.startupHoldoffExpired(now))
}

func (s *server) startupHoldoffExpired(now int64) bool {
	grace := max(s.t.StartupGracePeriod, s.t.ElectionTimeoutMin).Milliseconds()
	return now-s.serverStartTs > grace
}

func (s *server) leaderContactExpired(now int64) bool {
	ts := s.latestLivenessTs()
	return ts == nil || now-*ts > s.t.ElectionTimeoutMin.Milliseconds()
}

func (s *server) latestLivenessTs() *int64 {
	switch {
	case s.leaderQuorumTs == nil:
		return s.leaderCommitIndexTs
	case s.leaderCommitIndexTs == nil:
		return s.leaderQuorumTs
	case *s.leaderQuorumTs > *s.leaderCommitIndexTs:
		return s.leaderQuorumTs
	}
	return s.leaderCommitIndexTs
}

func (s *server) updateHeartbeatReplyTs(peer string, leaderMTimeMs int64) {
	now := nowMs()
	ts := leaderMTimeMs
	if ts == 0 {
		ts = now
	}
	s.heartbeatReplyTs[peer] = ts
	s.updateQuorumTs(now)
}

func (s *server) updateQuorumTs(now int64) {
	m := make(map[string]int64, len(s.heartbeatReplyTs)+1)
	for k, v := range s.heartbeatReplyTs {
		m[k] = v
	}
	m[s.self.Node] = now
	if q, ok := memberQuorum(m, s.config()); ok {
		s.leaderQuorumTs = &q
		if s.handoverLease == leasePendingReconfirmation {
			s.handoverLease = leaseUnaffected
		}
	}
}

func (s *server) tryLeaseRead(readIndex Index) (bool, string) {
	lease := s.t.LeaderReadLease.Milliseconds()
	switch {
	case lease <= 0:
		return false, "disabled"
	case s.handover != nil, s.handoverLease == leaseInProgress:
		return false, "handover"
	case s.handoverLease == leasePendingReconfirmation:
		return false, "pending_reconfirmation"
	case s.commitIndex < s.firstCurrentTermLogIndex:
		return false, "not_current_term"
	case s.leaderQuorumTs == nil:
		return false, "no_quorum_ts"
	case s.lastApplied < readIndex:
		return false, "not_applied"
	case nowMs()-*s.leaderQuorumTs > lease:
		return false, "stale"
	}
	return true, ""
}

// ---------------------------------------------------------------------------
// Commits and reads
// ---------------------------------------------------------------------------

func (s *server) onCommit(ev event) {
	switch {
	case s.state == Leader && s.handover != nil:
		s.count("commit.rejected.handover")
		s.q.commitDone(ev.reply, Result{Err: &RedirectError{Peer: s.handover.peer}}, ev.prio)
	case s.state == Leader:
		s.count("commit." + ev.prio.String())
		s.addPending(ev)
		s.leaderBatchOrHeartbeat()
	case s.state == Candidate && s.t.CandidateBuffer:
		s.addPending(ev)
	default:
		s.q.commitDone(ev.reply, Result{Err: ErrNotLeader}, ev.prio)
	}
}

func (s *server) onRead(ev event) {
	switch {
	case s.state == Leader && s.handover != nil:
		s.count("read.rejected.handover")
		s.q.readDone(ev.reply, Result{Err: &RedirectError{Peer: s.handover.peer}})
	case s.state == Leader:
		readIndex := max(s.commitIndex, s.firstCurrentTermLogIndex)
		if ev.minIndex >= 0 {
			readIndex = max(readIndex, ev.minIndex)
		}
		if s.config().isSingleMember(s.self) && !s.hasPendingCommits() && readIndex <= s.lastApplied {
			s.store.applyRead(ev.command, ev.reply)
			return
		}
		if hit, reason := s.tryLeaseRead(readIndex); hit {
			s.count("leader.read.lease.hit")
			s.store.applyRead(ev.command, ev.reply)
			return
		} else {
			s.count("leader.read.lease.miss." + reason)
		}
		s.q.submitRead(readIndex, ev.command, ev.reply)
		s.pendingReads++
		s.leaderBatchOrHeartbeat()
	case s.state == Candidate && s.t.CandidateBuffer:
		readIndex := s.log.last() + 1
		if ev.minIndex >= 0 {
			readIndex = max(readIndex, ev.minIndex)
		}
		s.q.submitRead(readIndex, ev.command, ev.reply)
		s.pendingReads++
	default:
		s.q.readDone(ev.reply, Result{Err: ErrNotLeader})
	}
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

func (s *server) onCall(ev event) {
	reply := func(v any, err error) { ev.resp <- callResult{val: v, err: err} }
	switch c := ev.call.(type) {
	case cmdStatus:
		reply(s.status(), nil)
	case cmdConfig:
		reply(s.config(), nil)
	case cmdTriggerElection:
		s.cmdTriggerElection(c, reply)
	case cmdPromote:
		s.cmdPromote(c, reply)
	case cmdResign:
		if s.state != Leader {
			reply(nil, ErrNotLeader)
			return
		}
		s.logf(slog.LevelInfo, "resigns")
		s.next(s.followerOrWitness())
		reply(nil, nil)
	case cmdAdjustConfig:
		s.cmdAdjustConfig(c, reply)
	case cmdHandover:
		s.cmdHandover(c, reply)
	case cmdHandoverCandidates:
		if s.state != Leader {
			reply(nil, ErrNotLeader)
			return
		}
		reply(s.handoverCandidates(), nil)
	case cmdIsPeerReady:
		switch {
		case s.state != Leader:
			reply(nil, ErrNotLeader)
		case !s.config().IsParticipant(c.peer):
			reply(nil, ErrNotParticipant)
		case !s.eligibleForHandover(c.peer.Node):
			reply(nil, ErrNotReady)
		default:
			reply(nil, nil)
		}
	case cmdEnable:
		if s.state != Disabled {
			reply(nil, ErrAlreadyEnabled)
			return
		}
		s.logf(slog.LevelInfo, "re-enabling by moving to stalled")
		s.disableReason = ""
		s.storeDurable()
		s.next(Stalled)
		reply(nil, nil)
	case cmdDisable:
		s.logf(slog.LevelInfo, "disabling due to "+c.reason)
		if c.reason == "" {
			c.reason = "No reason specified."
		}
		s.disableReason = c.reason
		if s.state == Disabled {
			s.storeDurable()
		}
		s.next(Disabled)
		reply(nil, nil)
	case cmdBootstrap:
		s.cmdBootstrap(c, reply)
	case cmdSnapshotAvailable:
		s.cmdSnapshotAvailable(ev, c, reply)
	default:
		reply(nil, fmt.Errorf("waraft: unknown command %T", c))
	}
}

func (s *server) cmdTriggerElection(c cmdTriggerElection, reply func(any, error)) {
	if s.state == Stalled || s.state == Witness || s.state == Disabled {
		reply(nil, ErrInvalidState)
		return
	}
	term := c.term.resolve(s.currentTerm)
	if term < s.currentTerm {
		reply(nil, ErrRejected)
		return
	}
	if !s.opts.leaderEligible() {
		reply(nil, ErrIneligible)
		return
	}
	if !s.electionAllowed(nowMs(), NormalElection) {
		reply(nil, ErrRejected)
		return
	}
	s.advanceTerm(term, "")
	if s.state == Candidate {
		s.repeat()
	} else {
		s.next(Candidate)
	}
	reply(nil, nil)
}

func (s *server) cmdPromote(c cmdPromote, reply func(any, error)) {
	if s.state == Stalled || s.state == Witness || s.state == Disabled {
		reply(nil, ErrInvalidState)
		return
	}
	term := c.term.resolve(s.currentTerm)
	live := s.latestLivenessTs()
	switch {
	case term < s.currentTerm:
		reply(nil, ErrInvalidTerm)
		return
	case term == s.currentTerm && s.leader != nil:
		reply(nil, ErrInvalidTerm)
		return
	case !s.opts.leaderEligible():
		reply(nil, ErrIneligible)
		return
	case !s.config().HasMembership():
		reply(nil, ErrInvalidConfig)
		return
	case c.force, live == nil, nowMs()-*live >= s.t.PromotionGrace.Milliseconds():
	default:
		reply(nil, ErrRejected)
		return
	}
	s.logf(slog.LevelInfo, fmt.Sprintf("is promoting to leader of term %d", term))
	if term > s.currentTerm {
		s.advanceTerm(term, s.self.Node)
	}
	if s.state == Leader {
		s.repeat()
	} else {
		s.next(Leader)
	}
	reply(nil, nil)
}

func (s *server) cmdAdjustConfig(c cmdAdjustConfig, reply func(any, error)) {
	fail := func(err error) {
		if c.from != nil {
			s.q.commitDone(c.from, Result{Err: err}, High)
		}
		reply(nil, err)
	}
	if s.state != Leader {
		fail(ErrNotLeader)
		return
	}
	if err := s.leaderConfigChangeAllowed(c.index); err != nil {
		fail(err)
		return
	}
	ready := s.eligibleForHandover(c.action.Peer.Node)
	cfg, err := s.config().applyAction(c.action, s.self, ready)
	if err != nil {
		fail(err)
		return
	}
	entry := s.makeLogEntry(Op{Key: s.newKey(), Command: ConfigCommand{Config: cfg}})
	switch err := s.log.append([]LogEntry{entry}, false, High); {
	case err == ErrAppendSkipped:
		fail(ErrCommitStalled)
		return
	case err != nil:
		fail(err)
		return
	}
	idx := s.log.last()
	if c.from != nil {
		s.queued[idx] = queuedCommit{reply: c.from, prio: High}
	}
	s.logf(slog.LevelInfo, fmt.Sprintf("changing configuration to %v at %d", cfg, idx))
	s.leaderCommitAndReplicate()
	reply(LogPos{Index: idx, Term: s.currentTerm}, nil)
	if s.state == Leader {
		s.heartbeatTimeout()
	}
}

func (s *server) leaderConfigChangeAllowed(index Index) error {
	cfgIndex := s.configIndex()
	switch {
	case s.commitIndex < s.firstCurrentTermLogIndex:
		return ErrNoQuorum
	case cfgIndex > s.lastApplied:
		return ErrConfigNotReady
	case index >= 0 && index != cfgIndex:
		return ErrConfigIndex
	}
	return nil
}

func (s *server) cmdHandover(c cmdHandover, reply func(any, error)) {
	if s.state != Leader {
		reply(nil, ErrNotLeader)
		return
	}
	if c.peer == "" {
		p, err := s.handoverCandidate(c.force)
		if err != nil {
			reply(nil, err)
			return
		}
		c.peer = p
	}
	if c.peer == s.self.Node {
		reply(c.peer, nil)
		return
	}
	if s.handover != nil {
		reply(nil, ErrDuplicateHandover)
		return
	}
	var target Identity
	found := false
	for _, m := range s.config().Membership {
		if m.Node == c.peer {
			target, found = m, true
		}
	}
	if !found {
		reply(nil, ErrInvalidPeer)
		return
	}
	match := s.matchIndices[c.peer]
	first, last := s.log.first(), s.log.last()
	sendIndex := max(match+1, first+1)
	maxEntries := s.t.HandoverMaxEntries
	if c.force {
		maxEntries = max(last-sendIndex+1, 1)
	}
	if !c.force && last-sendIndex > s.t.HandoverMaxEntries {
		s.count("leader.handover.peer_lagging")
		reply(nil, ErrPeerLagging)
		return
	}
	prev := sendIndex - 1
	prevTerm := s.log.mustTerm(prev)
	entries := s.log.entries(sendIndex, int(maxEntries), s.t.HandoverMaxBytes)
	if prev+Index(len(entries)) != last {
		s.count("leader.handover.oversize")
		reply(nil, ErrOversize)
		return
	}
	ref := s.newRef()
	s.handover = &handoverState{peer: c.peer, ref: ref, timeout: nowMs() + s.t.HandoverTimeout.Milliseconds()}
	s.handoverLease = leaseInProgress
	if err := s.sendRPC(target, Handover{Ref: ref, PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: entries,
		LeaseEnabled: s.t.LeaderReadLease > 0}); err != nil {
		s.handover = nil
		s.handoverLease = leaseUnaffected
		reply(nil, fmt.Errorf("waraft: handover send failed: %w", err))
		return
	}
	s.count("leader.handover")
	s.logf(slog.LevelInfo, "starting handover to "+c.peer)
	reply(c.peer, nil)
}

func (s *server) handoverCutoffs() (Index, Index) {
	last := s.log.last()
	match := last - s.t.HandoverMaxEntries
	apply := match
	if s.t.HandoverMaxUnappliedEntries > 0 {
		apply = last - s.t.HandoverMaxUnappliedEntries
	}
	return match, apply
}

func (s *server) eligibleForHandover(node string) bool {
	mc, ac := s.handoverCutoffs()
	m, ok1 := s.matchIndices[node]
	a, ok2 := s.lastAppliedIndices[node]
	return ok1 && ok2 && m >= mc && a >= ac
}

func (s *server) handoverCandidates() []string {
	var out []string
	for _, m := range s.config().FullMembers() {
		if m.Node != s.self.Node && s.eligibleForHandover(m.Node) {
			out = append(out, m.Node)
		}
	}
	return out
}

func (s *server) handoverCandidate(force bool) (string, error) {
	if !force {
		c := s.handoverCandidates()
		if len(c) == 0 {
			return "", ErrNoValidPeer
		}
		return c[s.rng.Intn(len(c))], nil
	}
	best, bestMatch, bestApplied := "", Index(-1), Index(-1)
	for _, m := range s.config().FullMembers() {
		match, ok := s.matchIndices[m.Node]
		if m.Node == s.self.Node || !ok {
			continue
		}
		applied := s.lastAppliedIndices[m.Node]
		if match > bestMatch || (match == bestMatch && applied > bestApplied) {
			best, bestMatch, bestApplied = m.Node, match, applied
		}
	}
	if best == "" {
		return "", ErrNoValidPeer
	}
	return best, nil
}

// ---------------------------------------------------------------------------
// Bootstrap and snapshots
// ---------------------------------------------------------------------------

func (s *server) cmdBootstrap(c cmdBootstrap, reply func(any, error)) {
	if s.state != Stalled {
		reply(nil, ErrAlreadyBootstrap)
		return
	}
	if s.lastApplied != 0 {
		reply(nil, ErrRejected)
		return
	}
	dir := filepath.Join(s.opts.Dir, fmt.Sprintf("snapshot.%d.%d.bootstrap.tmp", c.pos.Index, c.pos.Term))
	defer os.RemoveAll(dir)
	if err := s.store.makeEmptySnapshot(dir, c.pos, c.cfg, c.data); err != nil {
		reply(nil, err)
		return
	}
	if err := s.openSnapshot(dir, c.pos); err != nil {
		reply(nil, err)
		return
	}
	term := max(1, c.pos.Term)
	if term > s.currentTerm {
		if s.config().isSingleMember(s.self) {
			s.advanceTerm(term, s.self.Node)
			s.next(Leader)
			reply(nil, nil)
			return
		}
		s.advanceTerm(term, "")
	}
	s.next(s.followerOrWitness())
	reply(nil, nil)
}

func (s *server) cmdSnapshotAvailable(ev event, c cmdSnapshotAvailable, reply func(any, error)) {
	switch s.state {
	case Leader, Disabled:
		reply(nil, ErrRejected)
	case Follower, Candidate, Witness:
		if c.pos.Index > s.lastApplied {
			s.logf(slog.LevelInfo, fmt.Sprintf("at %d is notified of newer snapshot at %v", s.lastApplied, c.pos))
			s.next(Stalled)
			s.postpone(ev)
		} else {
			reply(nil, ErrRejected)
		}
	case Stalled:
		if !(c.pos.Index > s.lastApplied || s.lastApplied == 0) {
			reply(nil, ErrRejected)
			return
		}
		s.logf(slog.LevelInfo, fmt.Sprintf("applying snapshot at %v", c.pos))
		if err := s.openSnapshot(c.dir, c.pos); err != nil {
			s.logf(slog.LevelWarn, "failed to load snapshot", "err", err)
			reply(nil, err)
			return
		}
		if c.pos.Term > s.currentTerm {
			s.advanceTerm(c.pos.Term, "")
		}
		s.next(s.followerOrWitness())
		reply(nil, nil)
	}
}

func (s *server) openSnapshot(dir string, pos LogPos) error {
	if err := s.store.openSnapshot(dir, pos); err != nil {
		return err
	}
	return s.resetLog(pos)
}

func (s *server) resetLog(pos LogPos) error {
	if err := s.log.reset(pos); err != nil {
		return err
	}
	for i, qc := range s.queued {
		s.q.commitDone(qc.reply, Result{Err: ErrCancelled}, qc.prio)
		delete(s.queued, i)
	}
	s.lastApplied, s.commitIndex = pos.Index, pos.Index
	return s.loadConfig()
}

func (s *server) leaderMaybeRequestSnapshot(peer string, followerLast, followerApplied Index) {
	if s.catchup == nil {
		return
	}
	first := s.log.first()
	should := followerLast == 0 || first > followerLast ||
		followerLast-followerApplied > s.t.SnapshotCatchupAfter
	if !should {
		return
	}
	for _, p := range s.config().ParticipantList() {
		if p.Node == peer {
			s.catchup.request(p, s.config().IsWitness(p))
		}
	}
}

// ---------------------------------------------------------------------------
// Configuration helpers
// ---------------------------------------------------------------------------

func (s *server) loadConfig() error {
	pos, cfg, ok, err := s.store.config()
	if err != nil {
		return fmt.Errorf("waraft: could not load config: %w", err)
	}
	if ok {
		s.cachedConfig = &struct {
			index Index
			cfg   Config
		}{pos.Index, cfg}
	} else {
		s.cachedConfig = nil
	}
	return nil
}

// config returns the effective configuration: the newest of the latest
// configuration in the log and the last applied configuration.
func (s *server) config() Config {
	li, lc, ok := s.log.config()
	if s.cachedConfig != nil {
		if ok && li > s.cachedConfig.index {
			return lc
		}
		return s.cachedConfig.cfg
	}
	if ok {
		return lc
	}
	return Config{Version: ConfigVersion}
}

func (s *server) configIndex() Index {
	li, _, ok := s.log.config()
	var ci Index
	if s.cachedConfig != nil {
		ci = s.cachedConfig.index
	}
	if ok {
		return max(li, ci)
	}
	return ci
}

func (s *server) isSelfMember() bool  { return s.config().IsMember(s.self) }
func (s *server) isSelfWitness() bool { return s.config().IsWitness(s.self) }

func (s *server) followerOrWitness() State {
	if s.isSelfWitness() {
		return Witness
	}
	return Follower
}

func (s *server) fatal(reason string) {
	s.logf(slog.LevelError, "fatal: "+reason)
	s.disableReason = reason
	s.next(Disabled)
}

// ---------------------------------------------------------------------------
// Status
// ---------------------------------------------------------------------------

// Status is a snapshot of a server's state.
type Status struct {
	State          State
	ID             PartitionID
	Self           Identity
	CurrentTerm    Term
	VotedFor       string
	CommitIndex    Index
	LastApplied    Index
	Leader         *Identity
	PendingHigh    int
	PendingLow     int
	PendingReads   int
	Queued         int
	NextIndices    map[string]Index
	MatchIndices   map[string]Index
	LogFirst       Index
	LogLast        Index
	InflightApply  int64
	DisableReason  string
	Config         Config
	ConfigIndex    Index
	Witness        bool
	Votes          map[string]bool
	HandoverTarget string
}

func (s *server) status() Status {
	st := Status{
		State: s.state, ID: s.id, Self: s.self, CurrentTerm: s.currentTerm, VotedFor: s.votedFor,
		CommitIndex: s.commitIndex, LastApplied: s.lastApplied,
		PendingHigh: len(s.pendingHigh), PendingLow: len(s.pendingLow), PendingReads: s.pendingReads,
		Queued: len(s.queued), NextIndices: copyMap(s.nextIndices), MatchIndices: copyMap(s.matchIndices),
		LogFirst: s.log.first(), LogLast: s.log.last(), InflightApply: s.q.applyQueueSize(),
		DisableReason: s.disableReason, Config: s.config().Clone(), ConfigIndex: s.configIndex(),
		Witness: s.isSelfWitness(), Votes: copyMap(s.votes),
	}
	if s.leader != nil {
		l := *s.leader
		st.Leader = &l
	}
	if s.handover != nil {
		st.HandoverTarget = s.handover.peer
	}
	return st
}

func copyMap[K comparable, V any](m map[K]V) map[K]V {
	out := make(map[K]V, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (s *server) updateTermInfo() {
	leader, cand := "", ""
	if s.leader != nil {
		leader = s.leader.Node
	}
	if s.state == Candidate {
		cand = s.self.Node
	}
	s.info.setTerm(s.currentTerm, leader, cand)
}

// updateStatus recomputes the liveness flags published through PartitionInfo.
func (s *server) updateStatus() {
	now := nowMs()
	switch s.state {
	case Stalled, Disabled:
		s.info.setStatus(s.state, false, true, true)
	case Leader:
		live := s.leaderQuorumTs != nil && now-*s.leaderQuorumTs <= s.t.LeaderStaleInterval.Milliseconds()
		s.info.setStatus(Leader, live, !live, !live)
	default:
		grace := s.t.LivenessGracePeriod.Milliseconds()
		live := s.leaderCommitIndexTs != nil && *s.leaderCommitIndexTs+grace >= now
		fresh := s.latestLivenessTs()
		unknown := fresh == nil || *fresh+grace < now
		lagging := unknown || s.leaderCommitIndex == nil || *s.leaderCommitIndex >= s.lastApplied+s.t.StaleGraceEntries
		s.info.setStatus(s.state, live, lagging, lagging || s.state == Witness)
	}
}

// info is lock-free partition status for fast external queries.
type info struct {
	mu        sync.RWMutex
	state     State
	live      bool
	lagging   bool
	stale     bool
	term      atomic.Int64
	leader    string
	candidate string
}

func (i *info) setStatus(st State, live, lagging, stale bool) {
	i.mu.Lock()
	i.state, i.live, i.lagging, i.stale = st, live, lagging, stale
	i.mu.Unlock()
}

func (i *info) setTerm(t Term, leader, cand string) {
	i.mu.Lock()
	i.term.Store(t)
	i.leader, i.candidate = leader, cand
	i.mu.Unlock()
}

// PartitionInfo is the cheaply-readable status of a partition.
type PartitionInfo struct {
	State     State
	Live      bool // recently heard from (or is) a live leader
	Lagging   bool // too far behind the leader's commit index
	Stale     bool // should not serve stale reads
	Term      Term
	Leader    string
	Candidate string
}

func (i *info) get() PartitionInfo {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return PartitionInfo{State: i.state, Live: i.live, Lagging: i.lagging, Stale: i.stale,
		Term: i.term.Load(), Leader: i.leader, Candidate: i.candidate}
}
