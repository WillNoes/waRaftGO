package waraft

// Labeler assigns labels to log entries. Labels are chained: each new
// labeled entry's label is computed from the previous one (for example a
// monotonically increasing sequence number or a hash chain).
type Labeler interface {
	NewLabel(last any, command any) any
}

// Metrics receives counters and gauges. All methods must be cheap and safe
// for concurrent use.
type Metrics interface {
	Count(table, metric string)
	CountV(table, metric string, v int64)
	Gather(table, metric string, v int64)
}

type noopMetrics struct{}

func (noopMetrics) Count(string, string)         {}
func (noopMetrics) CountV(string, string, int64) {}
func (noopMetrics) Gather(string, string, int64) {}

// SequenceLabeler labels each command with an increasing integer.
type SequenceLabeler struct{}

func (SequenceLabeler) NewLabel(last any, _ any) any {
	n, _ := last.(int64)
	return n + 1
}
