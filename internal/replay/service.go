package replay

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"

	"drillvector/internal/attribution"
	"drillvector/internal/model"
)

// Record is one persisted analysis revision: the receipt that binds the
// attribution content digest to the full analysis options.
type Record struct {
	Receipt model.ReplayReceipt `json:"receipt"`
	Result  model.Attribution   `json:"result"`
	Options attribution.Options `json:"options"`
	// Reused is true when the record was returned from the identity cache
	// instead of being recomputed and appended. It is not part of the receipt.
	Reused bool `json:"reused,omitempty"`
}

type Ledger struct {
	mu sync.RWMutex
	// records keyed by planID/revision holds the full append history used by
	// archives and plan-scoped history.
	records map[string][]Record
	// byIdentity maps the complete AnalysisIdentity digest to the first
	// receipt issued for that exact analysis input. It is the receipt-reuse
	// index: identical inputs reuse the receipt; any identity change mints a
	// new revision.
	byIdentity map[string]Record
	// scopeOrder maps a comparable scope digest (plan/topology/evidence gen)
	// to the ordered identity digests of its revisions.
	scopeOrder map[string][]string
}

func NewLedger() *Ledger {
	return &Ledger{
		records:    map[string][]Record{},
		byIdentity: map[string]Record{},
		scopeOrder: map[string][]string{},
	}
}

func key(planID string, revision int64) string { return fmt.Sprintf("%s/%d", planID, revision) }

// Recompute runs the engine and records the result under its full analysis
// identity. Re-running the exact same (plan, topology, evidence generation,
// method version, parameters, seed, exclusion rules) returns the original
// receipt with Reused=true. Changing any identity component produces a new
// comparable revision in the same scope series.
func (l *Ledger) Recompute(engine *attribution.Engine, plan model.Plan, snapshot model.EvidenceSnapshot, opts attribution.Options, createdAt int64) (Record, error) {
	if engine == nil {
		return Record{}, errors.New("engine is required")
	}
	result, err := engine.Analyze(plan, snapshot, opts)
	if err != nil {
		return Record{}, err
	}
	identityDigest := result.IdentityDigest
	if identityDigest == "" {
		identityDigest, err = result.Identity.Digest()
		if err != nil {
			return Record{}, err
		}
	}
	scopeDigest, err := result.Identity.ScopeDigest()
	if err != nil {
		return Record{}, err
	}
	planKey := key(plan.ID, plan.Revision)

	l.mu.Lock()
	defer l.mu.Unlock()

	// Exact identity match => reuse the existing receipt. The analysis was
	// recomputed above for verification, but the canonical receipt is the
	// first one issued for these inputs.
	if cached, ok := l.byIdentity[identityDigest]; ok {
		cached.Reused = true
		return cached, nil
	}

	var previous string
	if order := l.scopeOrder[scopeDigest]; len(order) > 0 {
		if last, ok := l.byIdentity[order[len(order)-1]]; ok {
			previous = last.Result.Digest
		}
	}
	if previous == "" {
		if old := l.records[planKey]; len(old) > 0 {
			previous = old[len(old)-1].Result.Digest
		}
	}
	revision := len(l.scopeOrder[scopeDigest]) + 1
	receipt := model.ReplayReceipt{
		ID:                 receiptID(plan.ID, plan.Revision, snapshot.Generation, identityDigest),
		PlanID:             plan.ID,
		PlanRevision:       plan.Revision,
		TopologyRevision:   plan.TopologyRevision,
		EvidenceGeneration: snapshot.Generation,
		IdentityDigest:     identityDigest,
		ScopeDigest:        scopeDigest,
		Revision:           revision,
		AttributionDigest:  result.Digest,
		PreviousDigest:     previous,
		Changed:            previous != "" && previous != result.Digest,
		CreatedAt:          createdAt,
	}
	rec := Record{Receipt: receipt, Result: result, Options: opts}
	l.records[planKey] = append(l.records[planKey], rec)
	l.byIdentity[identityDigest] = rec
	l.scopeOrder[scopeDigest] = append(l.scopeOrder[scopeDigest], identityDigest)
	return rec, nil
}

func receiptID(planID string, revision int64, generation int64, identityDigest string) string {
	short := identityDigest
	if len(short) > 16 {
		short = short[:16]
	}
	return "replay-" + planID + "-" + strconv.FormatInt(revision, 10) + "-" + strconv.FormatInt(generation, 10) + "-" + short
}

// ByIdentity returns the receipt recorded for an exact analysis identity.
func (l *Ledger) ByIdentity(identityDigest string) (Record, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	rec, ok := l.byIdentity[identityDigest]
	return rec, ok
}

// ScopeHistory returns the revisions of one comparable scope in issuance order.
func (l *Ledger) ScopeHistory(scopeDigest string) []Record {
	l.mu.RLock()
	defer l.mu.RUnlock()
	order := l.scopeOrder[scopeDigest]
	out := make([]Record, 0, len(order))
	for _, id := range order {
		if rec, ok := l.byIdentity[id]; ok {
			out = append(out, rec)
		}
	}
	return out
}

// History returns all records for a plan revision in append order.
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

// LatestByIdentity is a convenience for idempotent request handling.
func (l *Ledger) LatestByIdentity(identityDigest string) (Record, bool) {
	return l.ByIdentity(identityDigest)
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

// Diff is the legacy numeric delta helper.
func Diff(a, b model.Attribution) map[string]float64 {
	return map[string]float64{"estimate": b.Interval.Estimate - a.Interval.Estimate, "lower": b.Interval.Lower - a.Interval.Lower, "upper": b.Interval.Upper - a.Interval.Upper, "evidence_generation": float64(b.EvidenceGeneration - a.EvidenceGeneration)}
}
