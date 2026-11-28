package waraft

import (
	"bufio"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// NetNode is a TCP Distribution and SnapshotTransport for running replicas
// in separate processes. Each process runs one NetNode that hosts any number
// of partitions; peers are addressed by node name through a static address
// book. Messages are gob-encoded, so application command types must be
// registered with gob.Register.
type NetNode struct {
	name  string
	addrs map[string]string
	lg    *slog.Logger
	ln    net.Listener

	mu    sync.RWMutex
	parts map[PartitionID]*Partition
	peers map[string]*netPeer

	done chan struct{}
	wg   sync.WaitGroup
}

type netEnvelope struct {
	Kind  int // 1 rpc, 2 snapshot begin, 3 snapshot file chunk, 4 snapshot end, 5 snapshot ack
	ID    PartitionID
	RPC   RPC
	Pos   LogPos
	Path  string
	Data  []byte
	Error string
}

const (
	envRPC = iota + 1
	envSnapBegin
	envSnapChunk
	envSnapEnd
	envSnapAck
)

const netQueueSize = 4096

// NewNetNode starts listening on addrs[name].
func NewNetNode(name string, addrs map[string]string, lg *slog.Logger) (*NetNode, error) {
	if lg == nil {
		lg = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	ln, err := net.Listen("tcp", addrs[name])
	if err != nil {
		return nil, err
	}
	n := &NetNode{name: name, addrs: addrs, lg: lg, ln: ln, parts: map[PartitionID]*Partition{},
		peers: map[string]*netPeer{}, done: make(chan struct{})}
	n.wg.Add(1)
	go n.accept()
	return n, nil
}

// Addr returns the listening address.
func (n *NetNode) Addr() string { return n.ln.Addr().String() }

// Register makes a partition reachable through this node.
func (n *NetNode) Register(p *Partition) {
	n.mu.Lock()
	n.parts[p.ID()] = p
	n.mu.Unlock()
}

// Close stops the node.
func (n *NetNode) Close() error {
	close(n.done)
	err := n.ln.Close()
	n.mu.Lock()
	for _, p := range n.peers {
		p.close()
	}
	n.mu.Unlock()
	n.wg.Wait()
	return err
}

func (n *NetNode) partition(id PartitionID) *Partition {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.parts[id]
}

func (n *NetNode) accept() {
	defer n.wg.Done()
	for {
		c, err := n.ln.Accept()
		if err != nil {
			return
		}
		n.wg.Add(1)
		go n.serve(c)
	}
}

func (n *NetNode) serve(c net.Conn) {
	defer n.wg.Done()
	defer c.Close()
	go func() { <-n.done; c.Close() }()
	dec := gob.NewDecoder(bufio.NewReader(c))
	enc := gob.NewEncoder(c)
	var snapDir string
	var snapID PartitionID
	var snapPos LogPos
	defer func() {
		if snapDir != "" {
			os.RemoveAll(snapDir)
		}
	}()
	for {
		var env netEnvelope
		if err := dec.Decode(&env); err != nil {
			return
		}
		switch env.Kind {
		case envRPC:
			if p := n.partition(env.ID); p != nil {
				p.Deliver(env.RPC)
			}
		case envSnapBegin:
			p := n.partition(env.ID)
			if p == nil {
				_ = enc.Encode(netEnvelope{Kind: envSnapAck, Error: "unknown partition"})
				return
			}
			dir, err := p.TransportDir()
			if err != nil {
				_ = enc.Encode(netEnvelope{Kind: envSnapAck, Error: err.Error()})
				return
			}
			snapDir, snapID, snapPos = dir, env.ID, env.Pos
		case envSnapChunk:
			if snapDir == "" || strings.Contains(env.Path, "..") || filepath.IsAbs(env.Path) {
				return
			}
			target := filepath.Join(snapDir, env.Path)
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				return
			}
			_, err = f.Write(env.Data)
			f.Close()
			if err != nil {
				return
			}
		case envSnapEnd:
			var msg string
			if p := n.partition(snapID); p == nil {
				msg = "unknown partition"
			} else if err := p.SnapshotAvailable(snapDir, snapPos); err != nil {
				msg = err.Error()
			}
			_ = enc.Encode(netEnvelope{Kind: envSnapAck, Error: msg})
			return
		}
	}
}

// Cast implements Distribution. It never blocks: if the peer's send queue
// is full the message is dropped, which Raft tolerates.
func (n *NetNode) Cast(to Identity, id PartitionID, rpc RPC) error {
	p, err := n.peer(to.Node)
	if err != nil {
		return err
	}
	select {
	case p.queue <- netEnvelope{Kind: envRPC, ID: id, RPC: rpc}:
		return nil
	default:
		return errors.New("waraft: send queue full")
	}
}

func (n *NetNode) peer(node string) (*netPeer, error) {
	n.mu.RLock()
	p := n.peers[node]
	n.mu.RUnlock()
	if p != nil {
		return p, nil
	}
	addr, ok := n.addrs[node]
	if !ok {
		return nil, ErrUnreachable
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if p = n.peers[node]; p == nil {
		p = &netPeer{addr: addr, queue: make(chan netEnvelope, netQueueSize), done: make(chan struct{}), lg: n.lg}
		n.peers[node] = p
		go p.run()
	}
	return p, nil
}

// SendSnapshot implements SnapshotTransport over a dedicated connection.
func (n *NetNode) SendSnapshot(to Identity, id PartitionID, dir string, pos LogPos) error {
	addr, ok := n.addrs[to.Node]
	if !ok {
		return ErrUnreachable
	}
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	w := bufio.NewWriter(c)
	enc := gob.NewEncoder(w)
	if err := enc.Encode(netEnvelope{Kind: envSnapBegin, ID: id, Pos: pos}); err != nil {
		return err
	}
	const chunk = 1 << 20
	err = filepath.Walk(dir, func(path string, fi os.FileInfo, err error) error {
		if err != nil || fi.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		buf := make([]byte, chunk)
		sent := false
		for {
			k, rerr := f.Read(buf)
			if k > 0 || !sent {
				if err := enc.Encode(netEnvelope{Kind: envSnapChunk, Path: filepath.ToSlash(rel), Data: buf[:k]}); err != nil {
					return err
				}
				sent = true
			}
			if rerr == io.EOF {
				return nil
			}
			if rerr != nil {
				return rerr
			}
		}
	})
	if err != nil {
		return err
	}
	if err := enc.Encode(netEnvelope{Kind: envSnapEnd}); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	var ack netEnvelope
	if err := gob.NewDecoder(c).Decode(&ack); err != nil {
		return err
	}
	if ack.Error != "" {
		return fmt.Errorf("waraft: remote snapshot install failed: %s", ack.Error)
	}
	return nil
}

type netPeer struct {
	addr  string
	queue chan netEnvelope
	done  chan struct{}
	once  sync.Once
	lg    *slog.Logger
}

func (p *netPeer) close() { p.once.Do(func() { close(p.done) }) }

// run keeps a connection to the peer open and streams queued messages.
func (p *netPeer) run() {
	backoff := 50 * time.Millisecond
	for {
		select {
		case <-p.done:
			return
		default:
		}
		c, err := net.DialTimeout("tcp", p.addr, 2*time.Second)
		if err != nil {
			// Drain stale messages while disconnected.
			select {
			case <-p.done:
				return
			case <-time.After(backoff):
			}
			for len(p.queue) > 0 {
				<-p.queue
			}
			backoff = min(backoff*2, 2*time.Second)
			continue
		}
		backoff = 50 * time.Millisecond
		w := bufio.NewWriter(c)
		enc := gob.NewEncoder(w)
		ok := true
		for ok {
			select {
			case <-p.done:
				c.Close()
				return
			case env := <-p.queue:
				if err := enc.Encode(env); err != nil {
					ok = false
					break
				}
				// Batch whatever else is queued before flushing.
				for more := true; more && ok; {
					select {
					case env := <-p.queue:
						ok = enc.Encode(env) == nil
					default:
						more = false
					}
				}
				if ok && w.Flush() != nil {
					ok = false
				}
			}
		}
		c.Close()
	}
}
