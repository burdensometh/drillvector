package replay

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"drillvector/internal/attribution"
	"drillvector/internal/model"
)

type Record struct {
	Receipt model.ReplayReceipt `json:"receipt"`
	Result  model.Attribution   `json:"result"`
	Options attribution.Options `json:"options"`
}
type Ledger struct {
	mu      sync.RWMutex
	records map[string][]Record
}

func NewLedger() *Ledger                       { return &Ledger{records: map[string][]Record{}} }
func key(planID string, revision int64) string { return fmt.Sprintf("%s/%d", planID, revision) }

func (l *Ledger) Recompute(engine *attribution.Engine, plan model.Plan, snapshot model.EvidenceSnapshot, opts attribution.Options, createdAt int64) (Record, error) {
	if engine == nil {
		return Record{}, errors.New("engine is required")
	}
	result, err := engine.Analyze(plan, snapshot, opts)
	if err != nil {
		return Record{}, err
	}
	k := key(plan.ID, plan.Revision)
	l.mu.Lock()
	defer l.mu.Unlock()
	var previous string
	if old := l.records[k]; len(old) > 0 {
		previous = old[len(old)-1].Result.Digest
		if previous == result.Digest {
			return old[len(old)-1], nil
		}
	}
	receipt := model.ReplayReceipt{ID: fmt.Sprintf("replay-%s-%d-%d", plan.ID, plan.Revision, snapshot.Generation), PlanID: plan.ID, PlanRevision: plan.Revision, TopologyRevision: plan.TopologyRevision, EvidenceGeneration: snapshot.Generation, AttributionDigest: result.Digest, PreviousDigest: previous, Changed: previous != "" && previous != result.Digest, CreatedAt: createdAt}
	rec := Record{receipt, result, opts}
	l.records[k] = append(l.records[k], rec)
	return rec, nil
}

func (l *Ledger) History(planID string, revision int64) []Record {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]Record(nil), l.records[key(planID, revision)]...)
}
func (l *Ledger) Latest(planID string, revision int64) (Record, bool) {
	h := l.History(planID, revision)
	if len(h) == 0 {
		return Record{}, false
	}
	return h[len(h)-1], true
}
func (l *Ledger) Plans() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]string, 0, len(l.records))
	for k := range l.records {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func Diff(a, b model.Attribution) map[string]float64 {
	return map[string]float64{"estimate": b.Interval.Estimate - a.Interval.Estimate, "lower": b.Interval.Lower - a.Interval.Lower, "upper": b.Interval.Upper - a.Interval.Upper, "evidence_generation": float64(b.EvidenceGeneration - a.EvidenceGeneration)}
}
