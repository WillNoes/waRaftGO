package waraft

import (
	"encoding/gob"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Commands understood by MemoryKV.
type (
	// Put stores Value under Key and returns the previous value (or nil).
	Put struct{ Key, Value string }
	// Delete removes Key and returns the previous value (or nil).
	Delete struct{ Key string }
	// Get reads Key. It may be committed or used as a read command.
	Get struct{ Key string }
	// CompareAndSwap stores New under Key if its current value is Old
	// (Old == nil means absent) and returns whether it swapped.
	CompareAndSwap struct {
		Key      string
		Old, New *string
	}
)

func init() {
	// Register built-in and example command types for network distribution.
	gob.Register(Noop{})
	gob.Register(NoopOmitted{})
	gob.Register(ConfigCommand{})
	gob.Register(Put{})
	gob.Register(Delete{})
	gob.Register(Get{})
	gob.Register(CompareAndSwap{})
}

// MemoryKV is a non-durable key-value StorageProvider, the equivalent of
// WARaft's ETS storage. Snapshots are written as JSON files so that they can
// be transferred between replicas.
type MemoryKV struct {
	mu     sync.RWMutex
	data   map[string]string
	pos    LogPos
	cfg    *Config
	cfgPos LogPos
	label  any
}

// NewMemoryKV creates an empty key-value store.
func NewMemoryKV() *MemoryKV { return &MemoryKV{data: map[string]string{}} }

type kvSnapshot struct {
	Position  LogPos
	ConfigPos LogPos
	Config    *Config
	Data      map[string]string
}

const kvSnapshotFile = "kv.json"

func (m *MemoryKV) Open(string) (LogPos, error) { return m.Position(), nil }
func (m *MemoryKV) Close() error                { return nil }

func (m *MemoryKV) Position() LogPos {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.pos
}

func (m *MemoryKV) Config() (LogPos, Config, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.cfg == nil {
		return LogPos{}, Config{}, false
	}
	return m.cfgPos, m.cfg.Clone(), true
}

func (m *MemoryKV) Label() (any, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.label, nil
}

func strp(s string, ok bool) *string {
	if !ok {
		return nil
	}
	return &s
}

func (m *MemoryKV) Apply(command any, pos LogPos, label any) any {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pos = pos
	if label != nil {
		m.label = label
	}
	switch c := command.(type) {
	case Put:
		old, ok := m.data[c.Key]
		m.data[c.Key] = c.Value
		return strp(old, ok)
	case Delete:
		old, ok := m.data[c.Key]
		delete(m.data, c.Key)
		return strp(old, ok)
	case Get:
		v, ok := m.data[c.Key]
		return strp(v, ok)
	case CompareAndSwap:
		cur, ok := m.data[c.Key]
		match := (c.Old == nil && !ok) || (c.Old != nil && ok && *c.Old == cur)
		if !match {
			return false
		}
		if c.New == nil {
			delete(m.data, c.Key)
		} else {
			m.data[c.Key] = *c.New
		}
		return true
	case Noop, NoopOmitted, nil:
		return nil
	default:
		return fmt.Errorf("waraft: MemoryKV: unknown command %T", command)
	}
}

func (m *MemoryKV) ApplyConfig(cfg Config, pos LogPos) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := cfg.Clone()
	m.cfg, m.cfgPos, m.pos = &c, pos, pos
	return nil
}

func (m *MemoryKV) Read(command any, _ LogPos) any {
	m.mu.RLock()
	defer m.mu.RUnlock()
	switch c := command.(type) {
	case Get:
		v, ok := m.data[c.Key]
		return strp(v, ok)
	default:
		return fmt.Errorf("waraft: MemoryKV: unknown read command %T", command)
	}
}

// Snapshot returns a copy of the stored data (for tests and examples).
func (m *MemoryKV) Snapshot() map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]string, len(m.data))
	for k, v := range m.data {
		out[k] = v
	}
	return out
}

func writeSnapshot(dir string, s kvSnapshot) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, kvSnapshotFile), b, 0o644)
}

func (m *MemoryKV) CreateSnapshot(dir string) error {
	m.mu.RLock()
	s := kvSnapshot{Position: m.pos, ConfigPos: m.cfgPos, Config: m.cfg, Data: m.data}
	err := writeSnapshot(dir, s)
	m.mu.RUnlock()
	return err
}

func (m *MemoryKV) CreateWitnessSnapshot(dir string) error {
	m.mu.RLock()
	s := kvSnapshot{Position: m.pos, ConfigPos: m.cfgPos, Config: m.cfg}
	err := writeSnapshot(dir, s)
	m.mu.RUnlock()
	return err
}

func (m *MemoryKV) OpenSnapshot(dir string, expected LogPos) error {
	b, err := os.ReadFile(filepath.Join(dir, kvSnapshotFile))
	if err != nil {
		return err
	}
	var s kvSnapshot
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	if s.Position != expected {
		return fmt.Errorf("%w: snapshot at %v, expected %v", ErrSnapshotMismatch, s.Position, expected)
	}
	if s.Data == nil {
		s.Data = map[string]string{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data, m.pos, m.cfg, m.cfgPos = s.Data, s.Position, s.Config, s.ConfigPos
	return nil
}

func (m *MemoryKV) MakeEmptySnapshot(dir string, pos LogPos, cfg Config, data any) error {
	c := cfg.Clone()
	s := kvSnapshot{Position: pos, ConfigPos: pos, Config: &c}
	if seed, ok := data.(map[string]string); ok {
		s.Data = seed
	}
	return writeSnapshot(dir, s)
}
