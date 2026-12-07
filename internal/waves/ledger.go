package waves

import (
	"fmt"
	"sort"
	"sync"
)

// Record binds a computed Wave Report to the wall-clock-ish recomputation
// instant supplied by the caller. The report itself is deterministic and
// generation-pinned.
type Record struct {
	Report Report `json:"report"`
	At     int64  `json:"at"`
}

// Ledger keeps an append-only history of wave reports per logical key (for
// example a plan id or a drill run id). Recomputing identical pinned inputs
// returns the latest record without appending; new evidence/fact generations
// produce a new digest and a new record while every earlier record remains
// available for replay and comparison.
type Ledger struct {
	mu      sync.RWMutex
	records map[string][]Record
}

// NewLedger creates an empty wave report ledger.
func NewLedger() *Ledger {
	return &Ledger{records: map[string][]Record{}}
}

// Recompute stores r when its digest differs from the latest record for key.
// It returns the stored record (the new one, or the previous identical one)
// and changed=true only when a new record was appended.
func (l *Ledger) Recompute(key string, r *Report, at int64) (Record, bool, error) {
	if r == nil {
		return Record{}, false, fmt.Errorf("wave report is required")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	hist := l.records[key]
	if len(hist) > 0 && hist[len(hist)-1].Report.Digest == r.Digest {
		return hist[len(hist)-1], false, nil
	}
	rec := Record{Report: *r, At: at}
	l.records[key] = append(hist, rec)
	return rec, true, nil
}

// History returns a copy of the records for key in append order.
func (l *Ledger) History(key string) []Record {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]Record(nil), l.records[key]...)
}

// Latest returns the most recent record for key.
func (l *Ledger) Latest(key string) (Record, bool) {
	h := l.History(key)
	if len(h) == 0 {
		return Record{}, false
	}
	return h[len(h)-1], true
}

// Keys returns all ledger keys sorted.
func (l *Ledger) Keys() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]string, 0, len(l.records))
	for k := range l.records {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
