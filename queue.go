package waraft

import (
	"sort"
	"sync"
	"sync/atomic"
)

// replyFn delivers a result to a waiting client. It must not block.
type replyFn func(Result)

// pendingRead is a strongly-consistent read waiting for storage to reach
// readIndex.
type pendingRead struct {
	index   Index
	seq     uint64
	command any
	reply   replyFn
}

// queues holds the shared admission counters and the pending-read queue of a
// partition. Counters are atomics so the acceptor can check admission without
// talking to the server.
type queues struct {
	t *Tuning

	commitsHigh atomic.Int64
	commitsLow  atomic.Int64
	applyCount  atomic.Int64
	applyBytes  atomic.Int64
	readCount   atomic.Int64

	mu    sync.Mutex
	seq   uint64
	reads []pendingRead // kept sorted by (index, seq)
}

func newQueues(t *Tuning) *queues { return &queues{t: t} }

func (q *queues) commitQueueSize(p Priority) int64 {
	if p == Low {
		return q.commitsLow.Load()
	}
	return q.commitsHigh.Load()
}

func (q *queues) commitQueueFull(p Priority) bool {
	if p == Low {
		return q.commitsLow.Load() >= int64(q.t.MaxPendingLowPriorityCommits)
	}
	return q.commitsHigh.Load() >= int64(q.t.MaxPendingHighPriorityCommits)
}

func (q *queues) applyQueueSize() int64 { return q.applyCount.Load() }

func (q *queues) applyQueueFull() bool {
	return q.applyCount.Load() >= int64(q.t.MaxPendingApplies) ||
		q.applyBytes.Load() >= q.t.MaxPendingApplyBytes
}

// commitStarted reserves admission for a commit.
func (q *queues) commitStarted(p Priority) error {
	c := &q.commitsHigh
	if p == Low {
		c = &q.commitsLow
	}
	if q.commitQueueFull(p) {
		return ErrCommitQueueFull
	}
	if q.applyQueueFull() {
		return ErrApplyQueueFull
	}
	c.Add(1)
	return nil
}

func (q *queues) commitDone(reply replyFn, r Result, p Priority) {
	if p == Low {
		q.commitsLow.Add(-1)
	} else {
		q.commitsHigh.Add(-1)
	}
	if reply != nil {
		reply(r)
	}
}

// reserveRead admits a read.
func (q *queues) reserveRead() error {
	if q.readCount.Load() >= int64(q.t.MaxPendingReads) {
		return ErrReadQueueFull
	}
	if q.applyQueueFull() {
		return ErrApplyQueueFull
	}
	q.readCount.Add(1)
	return nil
}

func (q *queues) submitRead(index Index, command any, reply replyFn) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.seq++
	r := pendingRead{index: index, seq: q.seq, command: command, reply: reply}
	k := sort.Search(len(q.reads), func(i int) bool { return q.reads[i].index > index })
	q.reads = append(q.reads, pendingRead{})
	copy(q.reads[k+1:], q.reads[k:])
	q.reads[k] = r
}

// takeReads removes and returns every pending read with index <= max.
func (q *queues) takeReads(max Index) []pendingRead {
	q.mu.Lock()
	defer q.mu.Unlock()
	k := sort.Search(len(q.reads), func(i int) bool { return q.reads[i].index > max })
	if k == 0 {
		return nil
	}
	out := append([]pendingRead(nil), q.reads[:k]...)
	q.reads = q.reads[k:]
	return out
}

func (q *queues) readDone(reply replyFn, r Result) {
	q.readCount.Add(-1)
	if reply != nil {
		reply(r)
	}
}

// failAllReads cancels every queued read.
func (q *queues) failAllReads(err error) {
	for _, r := range q.takeReads(1<<62 - 1) {
		q.readDone(r.reply, Result{Err: err})
	}
}

func (q *queues) reserveApply(size int) {
	q.applyCount.Add(1)
	q.applyBytes.Add(int64(size))
}

func (q *queues) fulfillApply(size int) {
	q.applyCount.Add(-1)
	q.applyBytes.Add(-int64(size))
}
