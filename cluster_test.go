package waraft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

var testID = PartitionID{Application: "test_app", Table: "test", Partition: 1}

func testTuning() Tuning {
	return Tuning{
		ElectionTimeoutMin:     150 * time.Millisecond,
		ElectionTimeoutMax:     300 * time.Millisecond,
		HeartbeatInterval:      20 * time.Millisecond,
		HandoverTimeout:        500 * time.Millisecond,
		SnapshotCatchupBackoff: 50 * time.Millisecond,
		LivenessGracePeriod:    2 * time.Second,
	}
}

type cluster struct {
	t     *testing.T
	net   *LocalNetwork
	dirs  map[string]string
	parts map[string]*Partition
	mu    sync.Mutex
	tune  func(*Options)
	base  string
}

func node(i int) string       { return fmt.Sprintf("n%d", i) }
func ident(n string) Identity { return Identity{Name: "raft_server_test_1", Node: n} }
func idents(ns ...string) []Identity {
	var out []Identity
	for _, n := range ns {
		out = append(out, ident(n))
	}
	return out
}

func newCluster(t *testing.T, tune func(*Options)) *cluster {
	c := &cluster{t: t, net: NewLocalNetwork(), dirs: map[string]string{}, parts: map[string]*Partition{}, tune: tune}
	// Create the base directory before registering stopAll: cleanups run in
	// reverse order, so replicas stop before their directories are removed.
	c.base = t.TempDir()
	t.Cleanup(c.stopAll)
	return c
}

func (c *cluster) start(n string) *Partition {
	c.t.Helper()
	c.mu.Lock()
	dir, ok := c.dirs[n]
	if !ok {
		dir = filepath.Join(c.base, n)
		c.dirs[n] = dir
	}
	c.mu.Unlock()
	o := Options{
		ID:           testID,
		Self:         ident(n),
		Dir:          dir,
		Tuning:       testTuning(),
		Distribution: c.net,
		Transport:    c.net.Transport(n),
	}
	if os.Getenv("WARAFT_DEBUG") != "" {
		o.Logger = slog.Default()
	}
	if c.tune != nil {
		c.tune(&o)
	}
	p, err := StartPartition(o)
	if err != nil {
		c.t.Fatalf("start %s: %v", n, err)
	}
	c.net.Register(p)
	c.mu.Lock()
	c.parts[n] = p
	c.mu.Unlock()
	return p
}

func (c *cluster) stop(n string) {
	c.mu.Lock()
	p := c.parts[n]
	delete(c.parts, n)
	c.mu.Unlock()
	if p != nil {
		c.net.Unregister(p)
		p.Stop()
	}
}

func (c *cluster) stopAll() {
	c.mu.Lock()
	var ns []string
	for n := range c.parts {
		ns = append(ns, n)
	}
	c.mu.Unlock()
	for _, n := range ns {
		c.stop(n)
	}
}

func (c *cluster) get(n string) *Partition {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.parts[n]
}

// bootstrap starts every node and bootstraps each with the same config.
func (c *cluster) bootstrap(nodes []string, witnesses ...string) {
	c.t.Helper()
	cfg := MakeConfig(idents(nodes...), idents(witnesses...)...)
	for _, n := range append(append([]string{}, nodes...), witnesses...) {
		p := c.start(n)
		if err := p.Bootstrap(LogPos{Index: 1, Term: 1}, cfg, nil); err != nil {
			c.t.Fatalf("bootstrap %s: %v", n, err)
		}
	}
}

func eventually(t *testing.T, timeout time.Duration, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// leader waits for exactly one live leader among the running nodes.
func (c *cluster) leader(timeout time.Duration) *Partition {
	c.t.Helper()
	var leader *Partition
	eventually(c.t, timeout, "a single leader", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		leader = nil
		var leaders []*Partition
		maxTerm := Term(-1)
		for _, p := range c.parts {
			inf := p.Info()
			if inf.State == Leader {
				leaders = append(leaders, p)
			}
			maxTerm = max(maxTerm, inf.Term)
		}
		for _, p := range leaders {
			if p.Info().Term == maxTerm {
				if leader != nil {
					return false
				}
				leader = p
			}
		}
		return leader != nil
	})
	return leader
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return c
}

func kv(p *Partition) map[string]string { return p.Storage().(*MemoryKV).Snapshot() }

func (c *cluster) waitConverged(nodes []string, key, want string) {
	c.t.Helper()
	eventually(c.t, 5*time.Second, fmt.Sprintf("%v to have %s=%s", nodes, key, want), func() bool {
		for _, n := range nodes {
			p := c.get(n)
			if p == nil || kv(p)[key] != want {
				return false
			}
		}
		return true
	})
}

// commitRetry commits through whichever node is currently leader.
func (c *cluster) commitRetry(cmd any) any {
	c.t.Helper()
	var res any
	eventually(c.t, 10*time.Second, fmt.Sprintf("commit %v", cmd), func() bool {
		l := c.leader(5 * time.Second)
		cx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		v, err := l.Commit(cx, cmd)
		if err != nil {
			return false
		}
		res = v
		return true
	})
	return res
}

// ---------------------------------------------------------------------------

func TestSingleNodeQuickStart(t *testing.T) {
	c := newCluster(t, nil)
	p := c.start("n1")
	if p.Info().State != Stalled {
		t.Fatalf("new partition should be stalled, got %v", p.Info().State)
	}
	if err := p.Bootstrap(LogPos{Index: 1, Term: 1}, MakeConfig(idents("n1")), nil); err != nil {
		t.Fatal(err)
	}
	if st := p.Info().State; st != Leader {
		t.Fatalf("single member should lead after bootstrap, got %v", st)
	}
	if _, err := p.Commit(ctx(t), Put{Key: "key", Value: "1000"}); err != nil {
		t.Fatal(err)
	}
	v, err := p.Read(ctx(t), Get{Key: "key"})
	if err != nil {
		t.Fatal(err)
	}
	if s := v.(*string); s == nil || *s != "1000" {
		t.Fatalf("read got %v", v)
	}
	if err := p.Bootstrap(LogPos{Index: 1, Term: 1}, MakeConfig(idents("n1")), nil); !errors.Is(err, ErrAlreadyBootstrap) {
		t.Fatalf("second bootstrap: %v", err)
	}
}

func TestThreeNodeElectionAndReplication(t *testing.T) {
	c := newCluster(t, nil)
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	for i := 0; i < 50; i++ {
		if _, err := l.Commit(ctx(t), Put{Key: fmt.Sprintf("k%d", i), Value: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	c.waitConverged(nodes, "k49", "49")
	v, err := l.Read(ctx(t), Get{Key: "k7"})
	if err != nil || *v.(*string) != "7" {
		t.Fatalf("read: %v %v", v, err)
	}
	// Non-leaders reject commits and strong reads.
	for _, n := range nodes {
		p := c.get(n)
		if p == l {
			continue
		}
		if _, err := p.Commit(ctx(t), Put{Key: "x", Value: "y"}); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("follower commit: %v", err)
		}
		if _, err := p.Read(ctx(t), Get{Key: "x"}); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("follower read: %v", err)
		}
	}
}

func TestConcurrentCommits(t *testing.T) {
	c := newCluster(t, nil)
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	var wg sync.WaitGroup
	errs := make(chan error, 200)
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			prio := l.Commit
			if i%3 == 0 {
				prio = l.CommitLow
			}
			if _, err := prio(ctx(t), Put{Key: fmt.Sprintf("c%d", i), Value: "v"}); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, "all replicas to hold 200 keys", func() bool {
		for _, n := range nodes {
			if len(kv(c.get(n))) != 200 {
				return false
			}
		}
		return true
	})
}

func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, nil)
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	if _, err := l.Commit(ctx(t), Put{Key: "a", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	oldTerm := l.Info().Term
	old := l.Self().Node
	c.net.Isolate(old)
	var nl *Partition
	eventually(t, 5*time.Second, "new leader", func() bool {
		for _, n := range nodes {
			p := c.get(n)
			if n != old && p.Info().State == Leader && p.Info().Term > oldTerm {
				nl = p
				return true
			}
		}
		return false
	})
	if _, err := nl.Commit(ctx(t), Put{Key: "a", Value: "2"}); err != nil {
		t.Fatal(err)
	}
	// The isolated leader cannot commit.
	cx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := l.Commit(cx, Put{Key: "a", Value: "stale"}); err == nil {
		t.Fatal("isolated leader committed a write")
	}
	c.net.Heal()
	c.waitConverged(nodes, "a", "2")
	if l.Info().State == Leader {
		eventually(t, 3*time.Second, "old leader to step down", func() bool { return l.Info().State != Leader })
	}
}

func TestLogConflictTruncation(t *testing.T) {
	c := newCluster(t, func(o *Options) { o.Tuning.DisableCommitBatching = true })
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	if _, err := l.Commit(ctx(t), Put{Key: "base", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	c.waitConverged(nodes, "base", "1")
	old := l.Self().Node
	c.net.Isolate(old)
	// The isolated leader appends entries that can never commit.
	for i := 0; i < 5; i++ {
		_ = l.CommitAsync(Op{Key: newOpKey(), Command: Put{Key: "lost", Value: fmt.Sprint(i)}}, High, func(Result) {})
	}
	time.Sleep(100 * time.Millisecond)
	c.commitRetryExcluding(old, Put{Key: "won", Value: "yes"})
	c.net.Heal()
	c.waitConverged(nodes, "won", "yes")
	for _, n := range nodes {
		if _, ok := kv(c.get(n))["lost"]; ok {
			t.Fatalf("%s applied an uncommitted entry", n)
		}
	}
}

func (c *cluster) commitRetryExcluding(excl string, cmd any) {
	c.t.Helper()
	eventually(c.t, 10*time.Second, "commit on majority side", func() bool {
		for n, p := range c.snapshotParts() {
			if n == excl || p.Info().State != Leader {
				continue
			}
			cx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, err := p.Commit(cx, cmd)
			cancel()
			return err == nil
		}
		return false
	})
}

func (c *cluster) snapshotParts() map[string]*Partition {
	c.mu.Lock()
	defer c.mu.Unlock()
	return copyMap(c.parts)
}

func TestRestartRecoversDurableTerm(t *testing.T) {
	c := newCluster(t, nil)
	c.start("n1")
	p := c.get("n1")
	if err := p.Bootstrap(LogPos{Index: 1, Term: 1}, MakeConfig(idents("n1")), nil); err != nil {
		t.Fatal(err)
	}
	if err := p.Promote(NextTermOffset(5), true); err != nil {
		t.Fatal(err)
	}
	term := p.Info().Term
	c.stop("n1")
	ds, err := loadDurableState(c.dirs["n1"])
	if err != nil || ds.CurrentTerm != term {
		t.Fatalf("durable state %+v %v, want term %d", ds, err, term)
	}
}

func TestMembershipChangeAddNodeViaSnapshot(t *testing.T) {
	c := newCluster(t, nil)
	p1 := c.start("n1")
	if err := p1.Bootstrap(LogPos{Index: 1, Term: 1}, MakeConfig(idents("n1")), nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if _, err := p1.Commit(ctx(t), Put{Key: fmt.Sprintf("k%d", i), Value: "v"}); err != nil {
			t.Fatal(err)
		}
	}
	// New nodes start stalled and are brought up to date by snapshot.
	for _, n := range []string{"n2", "n3"} {
		p := c.start(n)
		if p.Info().State != Stalled {
			t.Fatalf("%s: %v", n, p.Info().State)
		}
		if _, err := p1.AdjustConfig(ctx(t), ConfigAction{Kind: ActionAddParticipant, Peer: ident(n)}, -1); err != nil {
			t.Fatalf("add participant %s: %v", n, err)
		}
		eventually(t, 5*time.Second, n+" catches up", func() bool {
			return p1.IsPeerReady(ident(n)) == nil
		})
		if _, err := p1.AdjustConfig(ctx(t), ConfigAction{Kind: ActionPromoteParticipantIfReady, Peer: ident(n)}, -1); err != nil {
			t.Fatalf("promote %s: %v", n, err)
		}
	}
	cfg, _ := p1.CurrentConfig()
	if len(cfg.Membership) != 3 {
		t.Fatalf("config: %v", cfg)
	}
	if _, err := p1.Commit(ctx(t), Put{Key: "after", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	c.waitConverged([]string{"n1", "n2", "n3"}, "k0", "v")
	c.waitConverged([]string{"n1", "n2", "n3"}, "after", "1")

	// Removing a member.
	if _, err := p1.AdjustConfig(ctx(t), ConfigAction{Kind: ActionRemove, Peer: ident("n3")}, -1); err != nil {
		t.Fatal(err)
	}
	cfg, _ = p1.CurrentConfig()
	if cfg.IsParticipant(ident("n3")) {
		t.Fatalf("n3 still in %v", cfg)
	}
	if _, err := p1.AdjustConfig(ctx(t), ConfigAction{Kind: ActionRemove, Peer: ident("n1")}, -1); !errors.Is(err, ErrCannotRemoveSelf) {
		t.Fatalf("remove self: %v", err)
	}
}

func TestConfigIndexGuard(t *testing.T) {
	c := newCluster(t, nil)
	p1 := c.start("n1")
	_ = p1.Bootstrap(LogPos{Index: 1, Term: 1}, MakeConfig(idents("n1")), nil)
	c.start("n2")
	st, _ := p1.Status()
	if _, err := p1.AdjustConfig(ctx(t), ConfigAction{Kind: ActionAddParticipant, Peer: ident("n2")}, st.ConfigIndex+100); !errors.Is(err, ErrConfigIndex) {
		t.Fatalf("expected index mismatch, got %v", err)
	}
	if _, err := p1.AdjustConfig(ctx(t), ConfigAction{Kind: ActionAddParticipant, Peer: ident("n2")}, st.ConfigIndex); err != nil {
		t.Fatal(err)
	}
}

func TestHandover(t *testing.T) {
	for _, lease := range []time.Duration{0, 200 * time.Millisecond} {
		t.Run(fmt.Sprintf("lease=%v", lease), func(t *testing.T) {
			c := newCluster(t, func(o *Options) { o.Tuning.LeaderReadLease = lease })
			nodes := []string{"n1", "n2", "n3"}
			c.bootstrap(nodes)
			l := c.leader(5 * time.Second)
			if _, err := l.Commit(ctx(t), Put{Key: "h", Value: "1"}); err != nil {
				t.Fatal(err)
			}
			var target string
			eventually(t, 3*time.Second, "handover candidates", func() bool {
				cs, err := l.HandoverCandidates()
				if err == nil && len(cs) == 2 {
					target = cs[0]
					return true
				}
				return false
			})
			got, err := l.Handover(target, false)
			if err != nil || got != target {
				t.Fatalf("handover: %v %v", got, err)
			}
			eventually(t, 3*time.Second, "target becomes leader", func() bool {
				return c.get(target).Info().State == Leader
			})
			if _, err := c.get(target).Commit(ctx(t), Put{Key: "h", Value: "2"}); err != nil {
				t.Fatal(err)
			}
			c.waitConverged(nodes, "h", "2")
		})
	}
}

func TestPreVoteDisruptiveNodeDoesNotBumpTerm(t *testing.T) {
	c := newCluster(t, func(o *Options) { o.Tuning.PreVote = true })
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	var follower string
	for _, n := range nodes {
		if n != l.Self().Node {
			follower = n
		}
	}
	term := l.Info().Term
	// Partition one follower away from everyone; with pre-vote it cannot
	// advance its term, so healing does not disrupt the leader.
	c.net.Isolate(follower)
	time.Sleep(1500 * time.Millisecond)
	if ft := c.get(follower).Info().Term; ft != term {
		t.Fatalf("isolated follower advanced term %d -> %d despite pre-vote", term, ft)
	}
	c.net.Heal()
	time.Sleep(300 * time.Millisecond)
	if l.Info().State != Leader || l.Info().Term != term {
		t.Fatalf("leader disrupted: %+v", l.Info())
	}
}

func TestLeaseReads(t *testing.T) {
	c := newCluster(t, func(o *Options) { o.Tuning.LeaderReadLease = 500 * time.Millisecond })
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	if _, err := l.Commit(ctx(t), Put{Key: "r", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		v, err := l.Read(ctx(t), Get{Key: "r"})
		if err != nil || *v.(*string) != "1" {
			t.Fatalf("lease read: %v %v", v, err)
		}
	}
}

func TestReadAfterIndex(t *testing.T) {
	c := newCluster(t, nil)
	c.bootstrap([]string{"n1", "n2", "n3"})
	l := c.leader(5 * time.Second)
	v, err := l.Commit(ctx(t), Put{Key: "x", Value: "1"})
	if err != nil {
		t.Fatal(err)
	}
	_ = v
	st, _ := l.Status()
	got, err := l.ReadAfter(ctx(t), Get{Key: "x"}, st.CommitIndex)
	if err != nil || *got.(*string) != "1" {
		t.Fatalf("read after: %v %v", got, err)
	}
}

func TestWitness(t *testing.T) {
	c := newCluster(t, nil)
	c.bootstrap([]string{"n1", "n2"}, "w1")
	l := c.leader(5 * time.Second)
	if l.Self().Node == "w1" {
		t.Fatal("witness became leader")
	}
	eventually(t, 2*time.Second, "witness state", func() bool { return c.get("w1").Info().State == Witness })
	if _, err := l.Commit(ctx(t), Put{Key: "w", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	c.waitConverged([]string{"n1", "n2"}, "w", "1")
	if _, ok := kv(c.get("w1"))["w"]; ok {
		t.Fatal("witness stored application data")
	}
	if err := c.get("w1").Promote(NextTerm(), true); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("witness promote: %v", err)
	}
	// Losing the witness does not affect availability.
	c.net.Isolate("w1")
	if _, err := l.Commit(ctx(t), Put{Key: "w", Value: "2"}); err != nil {
		t.Fatalf("commit without witness: %v", err)
	}
	c.net.Heal()
	// The witness tracks the log (stubbed) and advances its applied position.
	if _, err := l.Commit(ctx(t), Put{Key: "w", Value: "3"}); err != nil {
		t.Fatal(err)
	}
	lst, _ := l.Status()
	eventually(t, 3*time.Second, "witness to apply stubbed entries", func() bool {
		wst, _ := c.get("w1").Status()
		return wst.LastApplied >= lst.CommitIndex
	})
	if _, ok := kv(c.get("w1"))["w"]; ok {
		t.Fatal("witness stored application data")
	}
}

func TestDisableEnable(t *testing.T) {
	c := newCluster(t, nil)
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	var f *Partition
	for _, n := range nodes {
		if c.get(n) != l {
			f = c.get(n)
		}
	}
	if err := f.Disable("maintenance"); err != nil {
		t.Fatal(err)
	}
	if f.Info().State != Disabled {
		t.Fatal("not disabled")
	}
	if _, err := l.Commit(ctx(t), Put{Key: "d", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	// The disable reason is durable.
	ds, _ := loadDurableState(c.dirs[f.Self().Node])
	if ds.DisableReason != "maintenance" {
		t.Fatalf("durable reason %q", ds.DisableReason)
	}
	if err := f.Enable(); err != nil {
		t.Fatal(err)
	}
	if err := f.Enable(); !errors.Is(err, ErrAlreadyEnabled) {
		t.Fatalf("second enable: %v", err)
	}
	c.waitConverged(nodes, "d", "1")
}

func TestStalledNodeRecoversViaSnapshotAfterLogTrim(t *testing.T) {
	c := newCluster(t, func(o *Options) {
		o.Tuning.LogRotationInterval = 10
		o.Tuning.LogRotationKeep = 1
		o.Tuning.MaxRetainedEntries = 20
	})
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	var lagger string
	for _, n := range nodes {
		if n != l.Self().Node {
			lagger = n
		}
	}
	c.stop(lagger)
	for i := 0; i < 100; i++ {
		if _, err := l.Commit(ctx(t), Put{Key: fmt.Sprintf("t%d", i), Value: "v"}); err != nil {
			t.Fatal(err)
		}
	}
	st, _ := l.Status()
	if st.LogFirst <= 2 {
		t.Fatalf("leader log was not trimmed: first=%d", st.LogFirst)
	}
	// The restarted replica lost its in-memory state, starts stalled and
	// must be caught up by snapshot since the log no longer has its entries.
	c.start(lagger)
	c.waitConverged(nodes, "t99", "v")
	eventually(t, 5*time.Second, "lagger becomes follower", func() bool {
		return c.get(lagger).Info().State == Follower
	})
}

func TestCommitQueueBackpressure(t *testing.T) {
	c := newCluster(t, func(o *Options) {
		o.Tuning.MaxPendingHighPriorityCommits = 1
		o.Tuning.MaxPendingLowPriorityCommits = 1
	})
	c.bootstrap([]string{"n1", "n2", "n3"})
	l := c.leader(5 * time.Second)
	c.net.SetDelay(100 * time.Millisecond)
	block := make(chan Result, 1)
	if err := l.CommitAsync(Op{Key: "a", Command: Put{Key: "a", Value: "1"}}, High, func(r Result) { block <- r }); err != nil {
		t.Fatal(err)
	}
	if err := l.CommitAsync(Op{Key: "b", Command: Put{Key: "b", Value: "1"}}, High, func(Result) {}); !errors.Is(err, ErrCommitQueueFull) {
		t.Fatalf("expected queue full, got %v", err)
	}
	// The low priority queue has its own quota.
	if err := l.CommitAsync(Op{Key: "c", Command: Put{Key: "c", Value: "1"}}, Low, func(Result) {}); err != nil {
		t.Fatal(err)
	}
	if r := <-block; r.Err != nil {
		t.Fatal(r.Err)
	}
}

func TestResignAndTriggerElection(t *testing.T) {
	c := newCluster(t, nil)
	nodes := []string{"n1", "n2", "n3"}
	c.bootstrap(nodes)
	l := c.leader(5 * time.Second)
	if err := l.Resign(); err != nil {
		t.Fatal(err)
	}
	if err := l.Resign(); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("resign twice: %v", err)
	}
	nl := c.leader(5 * time.Second)
	if _, err := nl.Commit(ctx(t), Put{Key: "z", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	// A follower that recently heard from the leader refuses a normal election.
	for _, n := range nodes {
		if p := c.get(n); p != nl && p.Info().State == Follower {
			if err := p.TriggerElection(NextTerm()); !errors.Is(err, ErrRejected) {
				t.Fatalf("trigger election with live leader: %v", err)
			}
			// But can be forcibly promoted.
			if err := p.Promote(NextTerm(), true); err != nil {
				t.Fatal(err)
			}
			if c.leader(5*time.Second) != p {
				t.Fatal("promoted node is not leader")
			}
			break
		}
	}
	c.commitRetry(Put{Key: "z", Value: "2"})
	c.waitConverged(nodes, "z", "2")
}

func TestLabels(t *testing.T) {
	c := newCluster(t, func(o *Options) { o.Label = SequenceLabeler{} })
	c.bootstrap([]string{"n1", "n2", "n3"})
	l := c.leader(5 * time.Second)
	for i := 0; i < 5; i++ {
		if _, err := l.Commit(ctx(t), Put{Key: "l", Value: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	lbl, _ := l.Storage().(*MemoryKV).Label()
	if lbl.(int64) != 5 {
		t.Fatalf("label = %v, want 5", lbl)
	}
	// A new leader continues the label chain from the log.
	_ = l.Resign()
	nl := c.leader(5 * time.Second)
	c.commitRetry(Put{Key: "l", Value: "x"})
	eventually(t, 2*time.Second, "label 6", func() bool {
		v, _ := c.leader(time.Second).Storage().(*MemoryKV).Label()
		return v.(int64) == 6
	})
	_ = nl
}

func TestRandomFaultsSafety(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	c := newCluster(t, nil)
	nodes := []string{"n1", "n2", "n3", "n4", "n5"}
	c.bootstrap(nodes)
	c.net.SetDropRate(0.1)
	committed := map[string]string{}
	for i := 0; i < 60; i++ {
		if i%15 == 7 {
			c.net.Isolate(nodes[i%5])
		}
		if i%15 == 12 {
			c.net.Heal()
			c.net.SetDropRate(0.1)
		}
		k, v := fmt.Sprintf("f%d", i%10), fmt.Sprint(i)
		c.commitRetry(Put{Key: k, Value: v})
		committed[k] = v
	}
	c.net.Heal()
	for k, v := range committed {
		c.waitConverged(nodes, k, v)
	}
}

func TestQuorumMath(t *testing.T) {
	q, ok := computeQuorum([]int64{5, 3, 9}, 3)
	if !ok || q != 5 {
		t.Fatalf("got %d %v", q, ok)
	}
	if _, ok := computeQuorum([]int64{5}, 3); ok {
		t.Fatal("quorum with 1 of 3")
	}
	q, ok = computeQuorum([]int64{1, 2, 3, 4}, 5)
	if !ok || q != 2 {
		t.Fatalf("got %d %v", q, ok)
	}
	cfg := MakeConfig(idents("a", "b", "c"))
	if o, f := memberMajority(map[string]bool{"a": true, "b": true}, cfg); !f || !o {
		t.Fatal("majority yes")
	}
	if _, f := memberMajority(map[string]bool{"a": true, "b": false}, cfg); f {
		t.Fatal("no majority")
	}
}
