package waraft

import (
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

var opKeySeq atomic.Uint64

func newOpKey() string { return fmt.Sprintf("op-%d-%d", time.Now().UnixNano(), opKeySeq.Add(1)) }

// LocalNetwork is an in-process Distribution and SnapshotTransport. It routes
// RPCs between partitions registered in the same process and can simulate
// network faults (partitions, message loss, delay). It is the analogue of
// running several Erlang nodes in one test.
type LocalNetwork struct {
	mu       sync.RWMutex
	parts    map[string]*Partition // key: node|partitionID
	cut      map[[2]string]bool    // directed links that drop messages
	isolated map[string]bool
	dropRate float64
	delay    time.Duration
	rng      *rand.Rand
}

// NewLocalNetwork creates an empty network.
func NewLocalNetwork() *LocalNetwork {
	return &LocalNetwork{
		parts:    map[string]*Partition{},
		cut:      map[[2]string]bool{},
		isolated: map[string]bool{},
		rng:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func netKey(node string, id PartitionID) string { return node + "|" + id.String() }

// Register makes a partition reachable at its Self node.
func (n *LocalNetwork) Register(p *Partition) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.parts[netKey(p.Self().Node, p.ID())] = p
}

// Unregister removes a partition (e.g. after Stop).
func (n *LocalNetwork) Unregister(p *Partition) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.parts[netKey(p.Self().Node, p.ID())] == p {
		delete(n.parts, netKey(p.Self().Node, p.ID()))
	}
}

// Isolate drops all traffic to and from node.
func (n *LocalNetwork) Isolate(node string) {
	n.mu.Lock()
	n.isolated[node] = true
	n.mu.Unlock()
}

// Cut drops messages from a to b (one direction).
func (n *LocalNetwork) Cut(a, b string) {
	n.mu.Lock()
	n.cut[[2]string{a, b}] = true
	n.mu.Unlock()
}

// Heal removes all faults.
func (n *LocalNetwork) Heal() {
	n.mu.Lock()
	n.cut = map[[2]string]bool{}
	n.isolated = map[string]bool{}
	n.dropRate = 0
	n.delay = 0
	n.mu.Unlock()
}

// SetDropRate drops a random fraction of messages.
func (n *LocalNetwork) SetDropRate(r float64) {
	n.mu.Lock()
	n.dropRate = r
	n.mu.Unlock()
}

// SetDelay delays every message.
func (n *LocalNetwork) SetDelay(d time.Duration) {
	n.mu.Lock()
	n.delay = d
	n.mu.Unlock()
}

func (n *LocalNetwork) route(from, to string, id PartitionID) (*Partition, time.Duration, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.isolated[from] || n.isolated[to] || n.cut[[2]string{from, to}] {
		return nil, 0, nil // silently dropped
	}
	if n.dropRate > 0 && n.rng.Float64() < n.dropRate {
		return nil, 0, nil
	}
	p, ok := n.parts[netKey(to, id)]
	if !ok {
		return nil, 0, ErrUnreachable
	}
	return p, n.delay, nil
}

// Cast implements Distribution.
func (n *LocalNetwork) Cast(to Identity, id PartitionID, rpc RPC) error {
	p, delay, err := n.route(rpc.From.Node, to.Node, id)
	if err != nil || p == nil {
		return err
	}
	if delay > 0 {
		time.AfterFunc(delay, func() { p.Deliver(rpc) })
		return nil
	}
	p.Deliver(rpc)
	return nil
}

// Transport returns a SnapshotTransport bound to the sending node.
func (n *LocalNetwork) Transport(from string) SnapshotTransport { return localTransport{n, from} }

type localTransport struct {
	n    *LocalNetwork
	from string
}

func (t localTransport) SendSnapshot(to Identity, id PartitionID, dir string, pos LogPos) error {
	p, _, err := t.n.route(t.from, to.Node, id)
	if err != nil {
		return err
	}
	if p == nil {
		return ErrUnreachable
	}
	dst, err := p.TransportDir()
	if err != nil {
		return err
	}
	defer os.RemoveAll(dst)
	if err := copyDir(dir, dst); err != nil {
		return err
	}
	return p.SnapshotAvailable(dst, pos)
}

func copyDir(src, dst string) error {
	return filepath.Walk(src, func(path string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if fi.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.Create(target)
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			out.Close()
			return err
		}
		return out.Close()
	})
}
