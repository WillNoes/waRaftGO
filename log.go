package waraft

import (
	"errors"
	"fmt"
	"sync"
)

// ErrAppendSkipped is returned by a LogProvider from a relaxed append that it
// declined to perform (for example because it is not ready to sync).
var ErrAppendSkipped = errors.New("waraft: append skipped")

// LogProvider is the storage backend for a replicated log.
//
// A log always contains at least one entry: the entry at FirstIndex is either
// a real entry or a placeholder (nil Op) that records the term of the last
// trimmed or snapshotted position. A freshly created log holds a placeholder
// at 0:0.
type LogProvider interface {
	// Open prepares the log. It is called once before any other method.
	Open() error
	// Close releases resources.
	Close() error

	FirstIndex() Index
	LastIndex() Index

	// Get returns the entry at index.
	Get(index Index) (LogEntry, bool)
	// Term returns the term of the entry at index.
	Term(index Index) (Term, bool)

	// Append appends entries after LastIndex. When strict is false the
	// provider may return ErrAppendSkipped to refuse the append.
	Append(entries []LogEntry, strict bool, priority Priority) error
	// Truncate removes every entry with index >= index.
	Truncate(index Index) error
	// Trim removes every entry with index < index.
	Trim(index Index) error
	// Reset replaces the log with a single placeholder at pos.
	Reset(pos LogPos) error

	// Config returns the latest configuration entry stored in the log.
	Config() (Index, Config, bool)
}

// raftLog wraps a LogProvider with the bookkeeping the server needs.
// It is owned by the server goroutine but is safe for concurrent reads
// (snapshot catch-up and status inspect it).
type raftLog struct {
	mu sync.RWMutex
	p  LogProvider
	t  *Tuning
	// trimBound reports the highest index the log may be trimmed to without
	// losing entries that storage has not made durable. Nil means unbounded.
	trimBound func() Index
}

func newRaftLog(p LogProvider, t *Tuning) *raftLog { return &raftLog{p: p, t: t} }

func (l *raftLog) first() Index {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.p.FirstIndex()
}

func (l *raftLog) last() Index {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.p.LastIndex()
}

func (l *raftLog) term(i Index) (Term, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.p.Term(i)
}

func (l *raftLog) mustTerm(i Index) Term {
	t, ok := l.term(i)
	if !ok {
		panic(fmt.Sprintf("waraft: log missing term at %d (log %d..%d)", i, l.first(), l.last()))
	}
	return t
}

func (l *raftLog) get(i Index) (LogEntry, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.p.Get(i)
}

func (l *raftLog) config() (Index, Config, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.p.Config()
}

func entrySize(e LogEntry) int {
	// A rough size estimate; providers with real encodings may do better.
	n := 16
	if e.Op != nil {
		n += len(e.Op.Key) + 32
		switch c := e.Op.Command.(type) {
		case []byte:
			n += len(c)
		case string:
			n += len(c)
		}
	}
	return n
}

// entries returns up to maxCount entries starting at start, limited by
// maxBytes (at least one entry is returned when available).
func (l *raftLog) entries(start Index, maxCount int, maxBytes int) []LogEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var out []LogEntry
	size := 0
	last := l.p.LastIndex()
	for i := start; i <= last && len(out) < maxCount; i++ {
		e, ok := l.p.Get(i)
		if !ok {
			break
		}
		s := entrySize(e)
		if len(out) > 0 && size+s > maxBytes {
			break
		}
		size += s
		out = append(out, e)
	}
	return out
}

func (l *raftLog) append(entries []LogEntry, strict bool, prio Priority) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.p.Append(entries, strict, prio)
}

func (l *raftLog) truncate(i Index) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.p.Truncate(i)
}

func (l *raftLog) reset(pos LogPos) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.p.Reset(pos)
}

func (l *raftLog) trim(i Index) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.trimBound != nil {
		if b := l.trimBound(); i > b {
			i = b
		}
	}
	if i > l.p.FirstIndex() && i <= l.p.LastIndex() {
		_ = l.p.Trim(i)
	}
}

// rotate trims the log when enough entries before index have accumulated.
func (l *raftLog) rotate(index Index) {
	interval, keep := l.t.LogRotationInterval, l.t.LogRotationKeep
	if index-keep-l.first() >= interval {
		l.trim(index - keep)
	}
}

// heartbeatCheck is the result of comparing an incoming AppendEntries with
// the local log.
type heartbeatCheck int

const (
	hbOK heartbeatCheck = iota
	hbConflict
	hbOutOfRange
)

// checkHeartbeat compares entries (whose first element describes the entry
// at start, i.e. prevLog) with the local log. It returns the entries that
// still need to be appended, and for conflicts the first conflicting index.
func (l *raftLog) checkHeartbeat(start Index, entries []LogEntry) (heartbeatCheck, Index, []LogEntry) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	first, last := l.p.FirstIndex(), l.p.LastIndex()
	if start < 0 || start < first || start > last {
		return hbOutOfRange, 0, nil
	}
	for k, e := range entries {
		i := start + Index(k)
		if i > last {
			return hbOK, 0, entries[k:]
		}
		t, ok := l.p.Term(i)
		if !ok {
			return hbOutOfRange, 0, nil
		}
		if t != e.Term {
			return hbConflict, i, entries[k:]
		}
	}
	return hbOK, 0, nil
}

// --- in-memory provider ------------------------------------------------------

// MemoryLog is a non-durable LogProvider, equivalent to WARaft's ETS log.
// It is intended for tests and examples.
type MemoryLog struct {
	first   Index
	entries []LogEntry // entries[i] is the entry at first+i
	configs []Index    // indices of configuration entries, ascending
}

// NewMemoryLog creates an empty in-memory log.
func NewMemoryLog() *MemoryLog { return &MemoryLog{entries: []LogEntry{{Term: 0}}} }

func (m *MemoryLog) Open() error       { return nil }
func (m *MemoryLog) Close() error      { return nil }
func (m *MemoryLog) FirstIndex() Index { return m.first }
func (m *MemoryLog) LastIndex() Index  { return m.first + Index(len(m.entries)) - 1 }

func (m *MemoryLog) Get(i Index) (LogEntry, bool) {
	if i < m.first || i > m.LastIndex() {
		return LogEntry{}, false
	}
	return m.entries[i-m.first], true
}

func (m *MemoryLog) Term(i Index) (Term, bool) {
	e, ok := m.Get(i)
	return e.Term, ok
}

func isConfigEntry(e LogEntry) bool {
	if e.Op == nil {
		return false
	}
	_, ok := e.Op.Command.(ConfigCommand)
	return ok
}

func (m *MemoryLog) Append(entries []LogEntry, _ bool, _ Priority) error {
	for _, e := range entries {
		m.entries = append(m.entries, e)
		if isConfigEntry(e) {
			m.configs = append(m.configs, m.LastIndex())
		}
	}
	return nil
}

func (m *MemoryLog) Truncate(i Index) error {
	if i <= m.first {
		return fmt.Errorf("waraft: cannot truncate at or before first index %d", m.first)
	}
	if i <= m.LastIndex() {
		m.entries = m.entries[:i-m.first]
	}
	for len(m.configs) > 0 && m.configs[len(m.configs)-1] >= i {
		m.configs = m.configs[:len(m.configs)-1]
	}
	return nil
}

func (m *MemoryLog) Trim(i Index) error {
	if i <= m.first {
		return nil
	}
	if i > m.LastIndex() {
		i = m.LastIndex()
	}
	m.entries = append([]LogEntry(nil), m.entries[i-m.first:]...)
	m.first = i
	for len(m.configs) > 0 && m.configs[0] < i {
		m.configs = m.configs[1:]
	}
	return nil
}

func (m *MemoryLog) Reset(pos LogPos) error {
	m.first = pos.Index
	m.entries = []LogEntry{{Term: pos.Term}}
	m.configs = nil
	return nil
}

func (m *MemoryLog) Config() (Index, Config, bool) {
	if len(m.configs) == 0 {
		return 0, Config{}, false
	}
	i := m.configs[len(m.configs)-1]
	e, _ := m.Get(i)
	return i, e.Op.Command.(ConfigCommand).Config, true
}
