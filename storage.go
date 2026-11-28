package waraft

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
)

// StorageProvider is the replicated state machine.
//
// Every method is called from a single goroutine (the partition's storage
// applier), so implementations need no internal locking unless they are
// also accessed from elsewhere.
type StorageProvider interface {
	// Open opens (or creates) the storage state in dir and returns the
	// position of the last applied command (0:0 when empty).
	Open(dir string) (LogPos, error)
	Close() error

	// Position is the position of the most recently applied command.
	Position() LogPos

	// Config returns the configuration stored by ApplyConfig.
	Config() (LogPos, Config, bool)

	// Apply applies a write command at pos and returns the result handed to
	// the committing client. label is nil unless a Labeler is configured.
	Apply(command any, pos LogPos, label any) any
	// ApplyConfig stores a new cluster configuration at pos.
	ApplyConfig(cfg Config, pos LogPos) error

	// Read serves a read command against the current state.
	Read(command any, pos LogPos) any

	// CreateSnapshot writes a snapshot of the current state into dir.
	CreateSnapshot(dir string) error
	// OpenSnapshot replaces the current state with the snapshot in dir,
	// which must be at expected.
	OpenSnapshot(dir string, expected LogPos) error
	// MakeEmptySnapshot writes a snapshot that contains only pos, the given
	// configuration and application-defined bootstrap data.
	MakeEmptySnapshot(dir string, pos LogPos, cfg Config, data any) error
}

// LabelStorage is implemented by storage providers that persist the label of
// the last applied labeled command.
type LabelStorage interface {
	Label() (any, error)
}

// WitnessSnapshotter is implemented by storage providers that can produce a
// metadata-only snapshot for witnesses.
type WitnessSnapshotter interface {
	CreateWitnessSnapshot(dir string) error
}

type applyRecord struct {
	index   Index
	entry   LogEntry
	size    int
	reply   replyFn
	prio    Priority
	witness bool
}

type storageRequest struct {
	apply *applyRecord
	read  *struct {
		command any
		reply   replyFn
	}
	cancelReads error
	call        func() // executed in order on the storage goroutine
}

// storage is the applier actor: it applies committed entries in order,
// answers commits and reads, and notifies the server when it has drained.
type storage struct {
	opts    *Options
	p       StorageProvider
	q       *queues
	log     *slog.Logger
	box     *mailbox[storageRequest]
	done    chan struct{}
	stopped chan struct{}
	notify  func() // tells the server the apply queue drained
}

func newStorage(o *Options, q *queues, lg *slog.Logger) *storage {
	return &storage{
		opts:    o,
		p:       o.Storage,
		q:       q,
		log:     lg,
		box:     newMailbox[storageRequest](),
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
}

func (s *storage) open() (LogPos, error) {
	if err := os.MkdirAll(s.opts.Dir, 0o755); err != nil {
		return LogPos{}, err
	}
	return s.p.Open(filepath.Join(s.opts.Dir, "storage"))
}

func (s *storage) start() { go s.loop() }

func (s *storage) stop() {
	close(s.done)
	<-s.stopped
	for _, r := range s.box.close() {
		s.handle(r) // drain so that waiting clients are answered
	}
	_ = s.p.Close()
}

func (s *storage) loop() {
	defer close(s.stopped)
	for {
		reqs, ok := s.box.take(s.done)
		if !ok {
			return
		}
		for _, r := range reqs {
			s.handle(r)
		}
	}
}

func (s *storage) handle(r storageRequest) {
	switch {
	case r.apply != nil:
		s.q.fulfillApply(r.apply.size)
		s.handleApply(r.apply)
	case r.read != nil:
		s.q.readDone(r.read.reply, Result{Value: s.p.Read(r.read.command, s.p.Position())})
	case r.cancelReads != nil:
		s.q.failAllReads(r.cancelReads)
	case r.call != nil:
		r.call()
	}
}

func (s *storage) handleApply(a *applyRecord) {
	pos := s.p.Position()
	switch {
	case a.index == pos.Index:
		s.serveReads()
		return
	case a.index != pos.Index+1:
		s.log.Error("storage received out-of-order apply", "position", pos, "index", a.index)
		if a.reply != nil {
			s.q.commitDone(a.reply, Result{Err: ErrOutOfOrderApply}, a.prio)
		}
		return
	}
	at := LogPos{Index: a.index, Term: a.entry.Term}
	var res Result
	op := a.entry.Op
	switch cmd := op.Command.(type) {
	case ConfigCommand:
		if err := s.p.ApplyConfig(cmd.Config, at); err != nil {
			res = Result{Err: err}
		} else {
			res = Result{Value: at}
		}
	case Noop:
		res = Result{Value: s.p.Apply(cmd, at, op.Label)}
	default:
		if a.witness {
			// Witnesses keep only metadata: application commands arrive
			// stubbed out and only advance the stored position.
			s.p.Apply(NoopOmitted{}, at, op.Label)
			res = Result{}
		} else {
			res = Result{Value: s.p.Apply(cmd, at, op.Label)}
		}
	}
	if a.reply != nil {
		s.q.commitDone(a.reply, res, a.prio)
	}
	s.serveReads()
	if s.q.applyQueueSize() == 0 && s.opts.Tuning.StorageNotifyComplete && s.notify != nil {
		s.notify()
	}
}

func (s *storage) serveReads() {
	pos := s.p.Position()
	for _, r := range s.q.takeReads(pos.Index) {
		s.q.readDone(r.reply, Result{Value: s.p.Read(r.command, pos)})
	}
}

// --- asynchronous API used by the server ---------------------------------

func (s *storage) apply(a *applyRecord) {
	if !s.box.put(storageRequest{apply: a}) {
		s.q.fulfillApply(a.size)
		if a.reply != nil {
			s.q.commitDone(a.reply, Result{Err: ErrStopped}, a.prio)
		}
	}
}

func (s *storage) applyRead(command any, reply replyFn) {
	r := storageRequest{read: &struct {
		command any
		reply   replyFn
	}{command, reply}}
	if !s.box.put(r) {
		s.q.readDone(reply, Result{Err: ErrStopped})
	}
}

func (s *storage) cancelReads(err error) { s.box.put(storageRequest{cancelReads: err}) }

// call runs f on the storage goroutine after every previously queued
// request, and waits for it to finish.
func (s *storage) call(f func()) error {
	done := make(chan struct{})
	if !s.box.put(storageRequest{call: func() { f(); close(done) }}) {
		return ErrStopped
	}
	select {
	case <-done:
		return nil
	case <-s.stopped:
		select {
		case <-done:
			return nil
		default:
			return ErrStopped
		}
	}
}

func (s *storage) config() (LogPos, Config, bool, error) {
	var pos LogPos
	var cfg Config
	var ok bool
	err := s.call(func() { pos, cfg, ok = s.p.Config() })
	return pos, cfg, ok, err
}

func (s *storage) position() (LogPos, error) {
	var pos LogPos
	err := s.call(func() { pos = s.p.Position() })
	return pos, err
}

func (s *storage) label() (any, error) {
	var l any
	var err error
	cerr := s.call(func() {
		if ls, ok := s.p.(LabelStorage); ok {
			l, err = ls.Label()
		}
	})
	if cerr != nil {
		return nil, cerr
	}
	return l, err
}

func (s *storage) openSnapshot(dir string, pos LogPos) error {
	var err error
	if cerr := s.call(func() {
		err = s.p.OpenSnapshot(dir, pos)
		if err == nil && s.p.Position() != pos {
			err = fmt.Errorf("%w: storage at %v, expected %v", ErrSnapshotMismatch, s.p.Position(), pos)
		}
	}); cerr != nil {
		return cerr
	}
	return err
}

func (s *storage) createSnapshot(dir string, witness bool) (LogPos, error) {
	var pos LogPos
	var err error
	if cerr := s.call(func() {
		pos = s.p.Position()
		if witness {
			if ws, ok := s.p.(WitnessSnapshotter); ok {
				err = ws.CreateWitnessSnapshot(dir)
				return
			}
		}
		err = s.p.CreateSnapshot(dir)
	}); cerr != nil {
		return LogPos{}, cerr
	}
	return pos, err
}

func (s *storage) makeEmptySnapshot(dir string, pos LogPos, cfg Config, data any) error {
	var err error
	if cerr := s.call(func() { err = s.p.MakeEmptySnapshot(dir, pos, cfg, data) }); cerr != nil {
		return cerr
	}
	return err
}
