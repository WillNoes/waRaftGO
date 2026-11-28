package waraft

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// snapshotCatchup sends storage snapshots to followers that are too far
// behind (or whose required entries were trimmed from the leader's log).
// Transfers run in the background with a concurrency limit and per-peer
// back-off, so the server never blocks on them.
type snapshotCatchup struct {
	opts  *Options
	store *storage
	lg    *slog.Logger

	mu       sync.Mutex
	active   map[string]bool
	backoff  map[string]time.Time
	inflight int
	wg       sync.WaitGroup
	closed   bool
}

func newSnapshotCatchup(o *Options, st *storage, lg *slog.Logger) *snapshotCatchup {
	return &snapshotCatchup{opts: o, store: st, lg: lg, active: map[string]bool{}, backoff: map[string]time.Time{}}
}

func (c *snapshotCatchup) request(peer Identity, witness bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.active[peer.Node] || time.Now().Before(c.backoff[peer.Node]) ||
		c.inflight >= c.opts.Tuning.SnapshotCatchupConcurrency {
		return
	}
	c.active[peer.Node] = true
	c.inflight++
	c.wg.Add(1)
	go c.run(peer, witness)
}

func (c *snapshotCatchup) run(peer Identity, witness bool) {
	defer c.wg.Done()
	err := c.transfer(peer, witness)
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.active, peer.Node)
	c.inflight--
	c.backoff[peer.Node] = time.Now().Add(c.opts.Tuning.SnapshotCatchupBackoff)
	if err != nil {
		c.lg.Warn("snapshot catch-up failed", "peer", peer, "err", err)
	}
}

func (c *snapshotCatchup) transfer(peer Identity, witness bool) error {
	root := filepath.Join(c.opts.Dir, "catchup")
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("snapshot.%s.", peer.Node))
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	pos, err := c.store.createSnapshot(dir, witness)
	if err != nil {
		return err
	}
	c.lg.Info("sending snapshot", "peer", peer, "position", pos, "witness", witness)
	return c.opts.Transport.SendSnapshot(peer, c.opts.ID, dir, pos)
}

func (c *snapshotCatchup) stop() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.wg.Wait()
}
