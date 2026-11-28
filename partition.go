package waraft

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Partition is one replica of one partition of a table: the server, its log,
// its storage applier, the queues and the acceptor API, wired together.
// It plays the role of WARaft's per-partition supervisor.
type Partition struct {
	opts    Options
	lg      *slog.Logger
	log     *raftLog
	q       *queues
	store   *storage
	srv     *server
	catchup *snapshotCatchup
	info    *info

	stopOnce sync.Once
}

// StartPartition opens storage and the log and starts the replica.
func StartPartition(o Options) (*Partition, error) {
	if o.Log == nil {
		o.Log = NewMemoryLog()
	}
	if o.Storage == nil {
		o.Storage = NewMemoryKV()
	}
	if o.Distribution == nil {
		return nil, errors.New("waraft: Options.Distribution is required")
	}
	if o.Self.IsZero() {
		return nil, errors.New("waraft: Options.Self is required")
	}
	if o.Dir == "" {
		return nil, errors.New("waraft: Options.Dir is required")
	}
	if o.Metrics == nil {
		o.Metrics = noopMetrics{}
	}
	o.Tuning = o.Tuning.withDefaults()
	lg := o.Logger
	if lg == nil {
		lg = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	lg = lg.With("partition", o.ID.String(), "self", o.Self.String())

	p := &Partition{opts: o, lg: lg, info: &info{}}
	p.q = newQueues(&p.opts.Tuning)
	p.store = newStorage(&p.opts, p.q, lg)
	pos, err := p.store.open()
	if err != nil {
		return nil, err
	}
	if err := o.Log.Open(); err != nil {
		return nil, err
	}
	p.log = newRaftLog(o.Log, &p.opts.Tuning)
	// Make sure the log covers the storage position.
	if t, ok := p.log.term(pos.Index); !ok || t != pos.Term {
		if err := p.log.reset(pos); err != nil {
			return nil, err
		}
	}
	p.store.start()
	p.srv = newServer(&p.opts, p.log, p.store, p.q, p.info, lg)
	if o.Transport != nil {
		p.catchup = newSnapshotCatchup(&p.opts, p.store, lg)
		p.srv.catchup = p.catchup
	}
	p.store.notify = func() { p.srv.box.put(event{kind: evNotifyComplete}) }
	if err := p.srv.init(pos); err != nil {
		p.store.stop()
		return nil, err
	}
	p.srv.start()
	return p, nil
}

// Stop shuts the replica down. Outstanding requests fail with ErrStopped.
func (p *Partition) Stop() {
	p.stopOnce.Do(func() {
		if p.catchup != nil {
			p.catchup.stop()
		}
		p.srv.stop()
		p.store.stop()
		_ = p.opts.Log.Close()
	})
}

// ID returns the partition identifier.
func (p *Partition) ID() PartitionID { return p.opts.ID }

// Self returns this replica's identity.
func (p *Partition) Self() Identity { return p.opts.Self }

// Storage returns the storage provider (for inspection in tests/examples).
func (p *Partition) Storage() StorageProvider { return p.opts.Storage }

// Deliver hands an incoming RPC to the server. Distribution implementations
// call this on the receiving side.
func (p *Partition) Deliver(rpc RPC) { p.srv.box.put(event{kind: evRPC, rpc: rpc}) }

// Info returns the published status without a round-trip to the server.
func (p *Partition) Info() PartitionInfo { return p.info.get() }

// ---------------------------------------------------------------------------
// Acceptor API: commits and reads
// ---------------------------------------------------------------------------

func waitResult(ctx context.Context, ch <-chan Result) (any, error) {
	select {
	case r := <-ch:
		return r.Value, r.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func chanReply() (replyFn, <-chan Result) {
	ch := make(chan Result, 1)
	return func(r Result) { ch <- r }, ch
}

// Commit replicates command and returns the result of applying it on this
// (leader) replica. Commits on non-leaders fail with ErrNotLeader.
func (p *Partition) Commit(ctx context.Context, command any) (any, error) {
	return p.CommitOp(ctx, Op{Key: newOpKey(), Command: command}, High)
}

// CommitLow is Commit at low priority.
func (p *Partition) CommitLow(ctx context.Context, command any) (any, error) {
	return p.CommitOp(ctx, Op{Key: newOpKey(), Command: command}, Low)
}

// CommitOp commits a keyed operation at the given priority.
func (p *Partition) CommitOp(ctx context.Context, op Op, prio Priority) (any, error) {
	reply, ch := chanReply()
	if err := p.CommitAsync(op, prio, reply); err != nil {
		return nil, err
	}
	return waitResult(ctx, ch)
}

// CommitAsync submits a commit; reply is invoked exactly once (it must not
// block). Admission errors are returned synchronously.
func (p *Partition) CommitAsync(op Op, prio Priority, reply func(Result)) error {
	if err := p.q.commitStarted(prio); err != nil {
		p.opts.Metrics.Count(p.opts.ID.Table, "acceptor.commit.rejected")
		return err
	}
	p.srv.send(event{kind: evCommit, op: op, prio: prio, reply: reply})
	return nil
}

// Read performs a strongly-consistent (linearizable) read on the leader.
func (p *Partition) Read(ctx context.Context, command any) (any, error) {
	return p.ReadAfter(ctx, command, -1)
}

// ReadAfter is Read, additionally waiting until the log index minIndex has
// been applied (minIndex < 0 means no constraint).
func (p *Partition) ReadAfter(ctx context.Context, command any, minIndex Index) (any, error) {
	if err := p.q.reserveRead(); err != nil {
		return nil, err
	}
	reply, ch := chanReply()
	p.srv.send(event{kind: evRead, command: command, minIndex: minIndex, reply: reply})
	return waitResult(ctx, ch)
}

// StaleRead reads the local state without any consistency guarantee.
func (p *Partition) StaleRead(ctx context.Context, command any) (any, error) {
	if err := p.q.reserveRead(); err != nil {
		return nil, err
	}
	reply, ch := chanReply()
	p.store.applyRead(command, reply)
	return waitResult(ctx, ch)
}

// AdjustConfig applies a single membership change and waits until it is
// committed and applied. index, if >= 0, must equal the current configuration
// index (optimistic concurrency).
func (p *Partition) AdjustConfig(ctx context.Context, action ConfigAction, index Index) (LogPos, error) {
	if err := p.q.commitStarted(High); err != nil {
		return LogPos{}, err
	}
	reply, ch := chanReply()
	if _, err := p.srv.callWith(cmdAdjustConfig{action: action, index: index, from: reply}, 0); err != nil {
		// The server already completed the commit with the error.
		return LogPos{}, err
	}
	v, err := waitResult(ctx, ch)
	if err != nil {
		return LogPos{}, err
	}
	pos, _ := v.(LogPos)
	return pos, nil
}

// ---------------------------------------------------------------------------
// Operator API
// ---------------------------------------------------------------------------

const callTimeout = 10 * time.Second

// Status returns a detailed snapshot of the server state.
func (p *Partition) Status() (Status, error) {
	v, err := p.srv.callWith(cmdStatus{}, callTimeout)
	if err != nil {
		return Status{}, err
	}
	return v.(Status), nil
}

// CurrentConfig returns the effective cluster configuration.
func (p *Partition) CurrentConfig() (Config, error) {
	v, err := p.srv.callWith(cmdConfig{}, callTimeout)
	if err != nil {
		return Config{}, err
	}
	return v.(Config), nil
}

// Bootstrap initialises a brand-new (stalled) replica with a configuration
// at pos. A single-member configuration makes this replica leader at once.
func (p *Partition) Bootstrap(pos LogPos, cfg Config, data any) error {
	_, err := p.srv.callWith(cmdBootstrap{pos: pos, cfg: cfg, data: data}, callTimeout)
	return err
}

// TriggerElection asks this replica to campaign in the given term.
func (p *Partition) TriggerElection(term TermSpec) error {
	_, err := p.srv.callWith(cmdTriggerElection{term: term}, callTimeout)
	return err
}

// Promote makes this replica leader of the given term without an election.
// Unless force is set, it is refused while a leader was recently heard from.
func (p *Partition) Promote(term TermSpec, force bool) error {
	_, err := p.srv.callWith(cmdPromote{term: term, force: force}, callTimeout)
	return err
}

// Resign makes a leader step down to follower.
func (p *Partition) Resign() error {
	_, err := p.srv.callWith(cmdResign{}, callTimeout)
	return err
}

// Handover transfers leadership to peerNode ("" picks a caught-up peer).
// It returns the chosen peer node.
func (p *Partition) Handover(peerNode string, force bool) (string, error) {
	v, err := p.srv.callWith(cmdHandover{peer: peerNode, force: force}, callTimeout)
	if err != nil {
		return "", err
	}
	return v.(string), nil
}

// HandoverCandidates lists peer nodes that are caught up enough for handover.
func (p *Partition) HandoverCandidates() ([]string, error) {
	v, err := p.srv.callWith(cmdHandoverCandidates{}, callTimeout)
	if err != nil {
		return nil, err
	}
	return v.([]string), nil
}

// IsPeerReady reports (nil error) whether a participant is caught up.
func (p *Partition) IsPeerReady(peer Identity) error {
	_, err := p.srv.callWith(cmdIsPeerReady{peer: peer}, callTimeout)
	return err
}

// Disable stops this replica from participating until Enable is called.
func (p *Partition) Disable(reason string) error {
	_, err := p.srv.callWith(cmdDisable{reason: reason}, callTimeout)
	return err
}

// Enable moves a disabled replica to stalled; it then needs a snapshot from
// the leader before rejoining.
func (p *Partition) Enable() error {
	_, err := p.srv.callWith(cmdEnable{}, callTimeout)
	return err
}

// SnapshotAvailable installs the snapshot at dir (at pos) if it is newer
// than local state. Snapshot transports call this on the receiving side.
func (p *Partition) SnapshotAvailable(dir string, pos LogPos) error {
	_, err := p.srv.callWith(cmdSnapshotAvailable{dir: dir, pos: pos}, 5*callTimeout)
	return err
}

// TransportDir returns a scratch directory for incoming snapshots.
func (p *Partition) TransportDir() (string, error) {
	d := filepath.Join(p.opts.Dir, "transport")
	if err := os.MkdirAll(d, 0o755); err != nil {
		return "", err
	}
	return os.MkdirTemp(d, "incoming.")
}
